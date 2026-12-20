use crate::{OxanaError, storage_internal::StorageInternal};
use deadpool_redis::redis;
use uuid::Uuid;

pub struct Throttler {
    redis_pool: deadpool_redis::Pool,
    key: String,
    limit: u64,
    window_ms: i64,
}

#[derive(Debug)]
pub struct ThrottlerState {
    pub requests: u64,
    pub is_allowed: bool,
    pub throttled_for: Option<i64>,
}

impl Throttler {
    pub fn new(redis_pool: deadpool_redis::Pool, key: &str, limit: u64, window_ms: i64) -> Self {
        Throttler {
            redis_pool,
            key: Self::build_key(key),
            limit,
            window_ms,
        }
    }

    pub async fn consume(&self, cost: Option<u64>) -> Result<ThrottlerState, OxanaError> {
        self.reserve(cost, None).await
    }

    pub async fn reserve(
        &self,
        cost: Option<u64>,
        claim: Option<(&StorageInternal, &str, &str, i64)>,
    ) -> Result<ThrottlerState, OxanaError> {
        static CONSUME: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("consume_throttle.lua")));
        let mut redis = self.redis_pool.get().await?;
        // Oversized jobs reserve an entire empty window so they can still run.
        let cost = cost.unwrap_or(1).min(self.limit);
        let mut request = CONSUME.prepare_invoke();
        request
            .key(&self.key)
            .arg(self.window_ms)
            .arg(self.limit)
            .arg(cost);
        if let Some((storage, queue, id, created_at)) = claim {
            request
                .key(storage.throttle_return_keys(queue))
                .arg(id)
                .arg(created_at);
        } else {
            request.arg("").arg(0);
        }
        for _ in 0..cost {
            request.arg(Uuid::new_v4().to_string());
        }
        let (is_allowed, requests, wait): (bool, u64, Option<i64>) =
            request.invoke_async(&mut *redis).await?;
        Ok(ThrottlerState {
            requests,
            is_allowed,
            throttled_for: wait,
        })
    }

    pub async fn state(&self) -> Result<ThrottlerState, OxanaError> {
        self.consume(Some(0)).await
    }

    fn build_key(key: &str) -> String {
        format!("oxana:throttler:{key}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_helper::*;
    use testresult::TestResult;

    #[tokio::test]
    async fn throttle_expiry_preserves_milliseconds() -> TestResult {
        use deadpool_redis::redis::AsyncCommands;

        let pool = redis_pool().await?;
        let mut redis = pool.get().await?;
        for window_ms in [500, 1500] {
            let throttler = Throttler::new(pool.clone(), &random_string(), 1, window_ms);
            let before: (i64, i64) = redis::cmd("TIME").query_async(&mut redis).await?;
            assert!(throttler.consume(None).await?.is_allowed);
            let ttl: i64 = redis.pttl(&throttler.key).await?;
            let after: (i64, i64) = redis::cmd("TIME").query_async(&mut redis).await?;
            let elapsed_ms = after.0 * 1000 + after.1 / 1000 - (before.0 * 1000 + before.1 / 1000);

            assert!(
                (window_ms - elapsed_ms..=window_ms).contains(&ttl),
                "expected {window_ms} ms expiry, got {ttl} ms after at most {elapsed_ms} ms"
            );
            assert!(!throttler.consume(None).await?.is_allowed);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_consume() -> TestResult {
        let pool = redis_pool().await?;
        let key = random_string();
        let rate_limiter = Throttler::new(pool, &key, 2, 60000);
        assert!(rate_limiter.consume(None).await?.is_allowed);
        assert!(rate_limiter.consume(None).await?.is_allowed);
        let state = rate_limiter.consume(None).await?;
        assert!(!state.is_allowed);
        assert!(state.throttled_for.is_some());
        assert!((1..=60000).contains(&state.throttled_for.unwrap_or(0)));
        let state = rate_limiter.consume(None).await?;
        assert!(!state.is_allowed);
        assert!(state.throttled_for.is_some());
        assert!((1..=60000).contains(&state.throttled_for.unwrap_or(0)));

        Ok(())
    }

    #[tokio::test]
    async fn concurrent_consumers_reserve_the_entire_cost() -> TestResult {
        let pool = redis_pool().await?;
        let key = random_string();
        let a = Throttler::new(pool.clone(), &key, 4, 60000);
        let b = Throttler::new(pool, &key, 4, 60000);
        let (first, second) = tokio::try_join!(a.consume(Some(3)), b.consume(Some(3)))?;
        assert_ne!(first.is_allowed, second.is_allowed);
        assert_eq!(a.state().await?.requests, 3);
        assert!(a.consume(Some(1)).await?.is_allowed);
        assert_eq!(a.state().await?.requests, 4);
        Ok(())
    }

    #[tokio::test]
    async fn throttle_wait_is_the_remaining_window() -> TestResult {
        use deadpool_redis::redis::AsyncCommands;
        let pool = redis_pool().await?;
        let mut redis = pool.get().await?;
        let throttler = Throttler::new(pool, &random_string(), 2, 60000);
        let now = chrono::Utc::now().timestamp_micros();
        let _: () = redis
            .zadd_multiple(
                &throttler.key,
                &[(now - 30_000_000, "a"), (now - 10_000_000, "b")],
            )
            .await?;
        assert!((1..=30000).contains(&throttler.state().await?.throttled_for.unwrap()));
        let wait = throttler.consume(Some(2)).await?.throttled_for.unwrap();
        assert!((40000..=50000).contains(&wait));
        Ok(())
    }

    #[tokio::test]
    async fn oversized_job_requires_an_empty_window() -> TestResult {
        let throttler = Throttler::new(redis_pool().await?, &random_string(), 2, 60000);
        assert_eq!(throttler.consume(Some(3)).await?.requests, 2);
        assert!(!throttler.consume(Some(3)).await?.is_allowed);
        Ok(())
    }

    #[tokio::test]
    async fn test_consume_with_cost() -> TestResult {
        let pool = redis_pool().await?;
        let key = random_string();
        let rate_limiter = Throttler::new(pool, &key, 4, 60000);
        assert!(rate_limiter.consume(Some(2)).await?.is_allowed);
        assert!(rate_limiter.consume(Some(2)).await?.is_allowed);
        let state = rate_limiter.consume(Some(1)).await?;
        assert!(!state.is_allowed);

        Ok(())
    }
}
