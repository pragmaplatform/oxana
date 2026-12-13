//! An empty LMOVE has already released its pool connection. Track an LLEN on
//! a separate RESP3 connection so any producer can wake just that queue.
//! Notifications are hints only. This connection never claims a job.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use deadpool_redis::redis::{self, AsyncCommands, PushInfo, PushKind, Value};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::{Instant, sleep_until, timeout_at};

type Signals = Arc<Mutex<HashMap<String, Arc<Notify>>>>;

#[derive(Default)]
pub(crate) struct IdleQueues {
    state: AsyncMutex<State>,
}

#[derive(Default)]
struct State {
    session: Option<Arc<Session>>,
    retry_at: Option<Instant>,
}

struct Session {
    connection: redis::aio::MultiplexedConnection,
    signals: Signals,
}

impl Drop for Session {
    fn drop(&mut self) {
        // Locally retiring a socket need not produce a Disconnection push.
        // The last in-flight LLEN has registered its notification by now.
        for signal in self.signals.lock().expect("idle signals poisoned").values() {
            signal.notify_waiters();
        }
    }
}

impl Session {
    async fn connect(client: &redis::Client) -> redis::RedisResult<Self> {
        let signals = Signals::default();
        let wake = Arc::clone(&signals);
        let config = redis::AsyncConnectionConfig::new().set_push_sender(move |push: PushInfo| {
            let queues = wake.lock().expect("idle signals poisoned");
            match (push.kind, push.data.first()) {
                (PushKind::Invalidate, Some(Value::Array(keys))) => {
                    for key in keys {
                        if let Value::BulkString(bytes) = key
                            && let Ok(key) = std::str::from_utf8(bytes)
                            && let Some(signal) = queues.get(key)
                        {
                            signal.notify_waiters();
                        }
                    }
                }
                // A flush invalidates all keys. A lost connection loses all watches.
                (PushKind::Invalidate | PushKind::Disconnection, _) => {
                    for signal in queues.values() {
                        signal.notify_waiters();
                    }
                }
                _ => {}
            }
            Ok::<_, ()>(())
        });
        let mut connection = client
            .get_multiplexed_async_connection_with_config(&config)
            .await?;
        redis::cmd("CLIENT")
            .arg("TRACKING")
            .arg("ON")
            .query_async::<()>(&mut connection)
            .await?;
        Ok(Self {
            connection,
            signals,
        })
    }
}

impl IdleQueues {
    #[cfg(test)]
    pub(crate) async fn watched_queues(&self) -> usize {
        self.state
            .lock()
            .await
            .session
            .as_ref()
            .map_or(0, |s| s.signals.lock().unwrap().len())
    }

    async fn session(&self, client: &redis::Client) -> Option<Arc<Session>> {
        let mut state = self.state.lock().await;
        if state.retry_at.is_some_and(|at| at > Instant::now()) {
            return None;
        }
        if let Some(session) = &state.session {
            return Some(Arc::clone(session));
        }
        // Set the backoff before awaiting so a slow or unsupported handshake
        // cannot trigger a new connection attempt per queue on every poll.
        state.retry_at = Some(Instant::now() + Duration::from_secs(30));
        match Session::connect(client).await {
            Ok(session) => {
                state.session = Some(Arc::new(session));
                state.retry_at = None;
                state.session.clone()
            }
            Err(error) => {
                tracing::warn!(%error, "Redis tracking unavailable, polling idle queues");
                None
            }
        }
    }

    pub(crate) async fn wait(&self, client: &redis::Client, key: String, interval: Duration) {
        loop {
            let deadline = Instant::now() + interval;
            let session = match timeout_at(deadline, self.session(client)).await {
                Ok(Some(session)) => session,
                Ok(None) => {
                    sleep_until(deadline).await;
                    return;
                }
                Err(_) => {
                    tracing::debug!("Redis tracking setup exceeded the idle interval, polling");
                    return;
                }
            };
            let signal = {
                let mut signals = session.signals.lock().expect("idle signals poisoned");
                Arc::clone(signals.entry(key.clone()).or_default())
            };
            // Register before reading. An enqueue before LLEN is visible in the
            // length, and one after LLEN wakes even a not-yet-polled Notified.
            let changed = signal.notified();
            let result =
                timeout_at(deadline, session.connection.clone().llen::<_, usize>(&key)).await;
            match result {
                Ok(Ok(0)) => {
                    // Hold only the signal while idle. If a different queue retires
                    // the socket, the next recheck picks up the replacement.
                    drop(session);
                    if timeout_at(deadline, changed).await.is_ok() {
                        return;
                    }
                }
                // A short recheck interval can expire on a healthy socket.
                // Retry the normal claim without disconnecting other queues.
                Ok(Ok(_)) | Err(_) => return,
                Ok(Err(error)) if !error.is_io_error() && !error.is_unrecoverable_error() => {
                    // A key-specific error should not disconnect other queues.
                    tracing::debug!(%error, "Cannot track queue, falling back to polling");
                    drop(session);
                    sleep_until(deadline).await;
                    return;
                }
                Ok(Err(error)) => {
                    let mut state = self.state.lock().await;
                    if state
                        .session
                        .as_ref()
                        .is_some_and(|s| Arc::ptr_eq(s, &session))
                    {
                        tracing::warn!(%error, "Lost Redis tracking, polling idle queues");
                        state.session = None;
                        state.retry_at = Some(Instant::now() + Duration::from_secs(1));
                    }
                    drop(state);
                    drop(session);
                    sleep_until(deadline).await;
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Storage, test_helper::random_string};
    use testresult::TestResult;
    use tokio::time::timeout;

    #[tokio::test]
    async fn job_arriving_before_tracking_is_seen_without_a_push() -> TestResult {
        dotenvy::from_filename(".env.test").ok();
        let storage = Storage::from_env()?;
        let key = random_string();
        let mut redis = storage.internal.connection().await?;
        let _: usize = redis.lpush(&key, "job").await?;
        let idle = IdleQueues::default();
        timeout(
            Duration::from_secs(2),
            idle.wait(
                storage.tracking_client.as_ref().unwrap(),
                key.clone(),
                Duration::from_secs(30),
            ),
        )
        .await?;
        // A wake cannot take ownership, even if shutdown races the enqueue.
        assert_eq!(redis.rpop::<_, String>(&key, None).await?, "job");
        Ok(())
    }

    #[tokio::test]
    async fn a_bad_key_does_not_replace_the_shared_listener() -> TestResult {
        dotenvy::from_filename(".env.test").ok();
        let storage = Storage::from_env()?;
        let client = storage.tracking_client.as_ref().unwrap();
        let mut redis = storage.internal.connection().await?;
        let key = random_string();
        let _: () = redis.set_ex(&key, "not a list", 30).await?;
        let idle = IdleQueues::default();
        let session = idle.session(client).await.unwrap();
        idle.wait(client, key, Duration::from_millis(100)).await;
        assert!(Arc::ptr_eq(&session, &idle.session(client).await.unwrap()));
        Ok(())
    }

    #[tokio::test]
    async fn retiring_a_socket_locally_wakes_all_parked_queues() -> TestResult {
        dotenvy::from_filename(".env.test").ok();
        let storage = Storage::from_env()?;
        let client = storage.tracking_client.as_ref().unwrap();
        let idle = IdleQueues::default();
        let retire = async {
            while idle.watched_queues().await != 2 {
                tokio::task::yield_now().await;
            }
            idle.state.lock().await.session = None;
        };
        let interval = Duration::from_secs(30);
        timeout(Duration::from_secs(2), async {
            tokio::join!(
                retire,
                idle.wait(client, random_string(), interval),
                idle.wait(client, random_string(), interval)
            )
        })
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn disconnected_listener_is_retired_and_replaced() -> TestResult {
        dotenvy::from_filename(".env.test").ok();
        let storage = Storage::from_env()?;
        let client = storage.tracking_client.as_ref().unwrap();
        let idle = IdleQueues::default();
        let session = idle.session(client).await.unwrap();
        let disconnect = async {
            // Only the runtime and this test may retain the session once
            // the queue is asleep. A retired socket must not stay pinned.
            while idle.watched_queues().await == 0 || Arc::strong_count(&session) > 2 {
                tokio::task::yield_now().await;
            }
            redis::cmd("QUIT")
                .query_async::<()>(&mut session.connection.clone())
                .await
        };
        timeout(Duration::from_secs(2), async {
            let (result, ()) = tokio::join!(
                disconnect,
                idle.wait(client, random_string(), Duration::from_secs(30))
            );
            result
        })
        .await??;
        idle.wait(client, random_string(), Duration::from_millis(100))
            .await;
        assert!(idle.state.lock().await.session.is_none());
        idle.state.lock().await.retry_at = None;
        let new_session = idle.session(client).await.unwrap();
        assert!(!Arc::ptr_eq(&session, &new_session));
        Ok(())
    }

    #[tokio::test]
    async fn failed_tracking_setup_backs_off_and_returns_to_polling() -> TestResult {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let client = redis::Client::open(format!(
            "redis://{}/?protocol=resp3",
            listener.local_addr()?
        ))?;
        let idle = IdleQueues::default();
        let interval = Duration::from_millis(100);
        let start = Instant::now();
        let accept = tokio::spawn(async move {
            drop(listener.accept().await.unwrap());
        });
        idle.wait(&client, random_string(), interval).await;
        timeout(Duration::from_secs(2), accept).await??;
        assert!(start.elapsed() >= interval);
        let retry = idle.state.lock().await.retry_at;
        assert!(retry.is_some());
        idle.wait(&client, random_string(), interval).await;
        assert_eq!(idle.state.lock().await.retry_at, retry);
        Ok(())
    }
}
