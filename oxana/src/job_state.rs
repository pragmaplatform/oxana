use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::{JobId, OxanaError, Storage};

#[derive(Clone)]
pub struct JobState {
    pub(crate) cancellation: Arc<CancellationToken>,
    store: StateStore,
    value: Option<serde_json::Value>,
}

#[derive(Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "Keep the existing inline Storage on the production path"
)]
enum StateStore {
    Redis { storage: Storage, job_id: JobId },
    Local(Arc<tokio::sync::Mutex<Option<serde_json::Value>>>),
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct JobProgress {
    pub cursor: i64,
    pub total: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

pub struct JobProgressIterator<'a, I>
where
    I: Iterator,
{
    iter: std::iter::Skip<std::iter::Enumerate<I>>,
    state: &'a JobState,
    current_index: Option<usize>,
    total: usize,
}

impl<'a, I> JobProgressIterator<'a, I>
where
    I: Iterator,
{
    pub async fn new(state: impl Into<&'a JobState>, iter: I) -> Result<Self, OxanaError> {
        let state = state.into();
        let cursor = state
            .progress()
            .await?
            .map(|progress| usize::try_from(progress.cursor.max(0)))
            .transpose()?
            .unwrap_or(0);
        let (min_remaining, max_remaining) = iter.size_hint();
        let total = max_remaining.unwrap_or(min_remaining);

        Ok(Self {
            iter: iter.enumerate().skip(cursor),
            state,
            current_index: None,
            total,
        })
    }

    pub async fn next(&mut self) -> Result<Option<I::Item>, OxanaError> {
        self.mark_current_completed().await?;

        if let Some((index, value)) = self.iter.next() {
            self.current_index = Some(index);
            return Ok(Some(value));
        }

        Ok(None)
    }

    async fn mark_current_completed(&mut self) -> Result<(), OxanaError> {
        if let Some(index) = self.current_index.take() {
            let cursor = index + 1;
            self.state
                .update_progress((i64::try_from(cursor)?, i64::try_from(self.total)?))
                .await?;
        }

        Ok(())
    }
}

impl From<i64> for JobProgress {
    fn from(cursor: i64) -> Self {
        Self {
            cursor,
            total: 0,
            note: None,
        }
    }
}

impl From<(i64, i64)> for JobProgress {
    fn from((cursor, total): (i64, i64)) -> Self {
        Self {
            cursor,
            total,
            note: None,
        }
    }
}

impl From<(i64, i64, String)> for JobProgress {
    fn from((cursor, total, note): (i64, i64, String)) -> Self {
        Self {
            cursor,
            total,
            note: Some(note),
        }
    }
}

impl From<(i64, i64, Option<String>)> for JobProgress {
    fn from((cursor, total, note): (i64, i64, Option<String>)) -> Self {
        Self {
            cursor,
            total,
            note,
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum JobProgressRepr {
    Struct {
        cursor: i64,
        #[serde(default)]
        total: i64,
        #[serde(default)]
        note: Option<String>,
    },
    Tuple3WithNote(i64, i64, Option<String>),
    Tuple2(i64, i64),
    Cursor(i64),
}

impl<'de> serde::Deserialize<'de> for JobProgress {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(match JobProgressRepr::deserialize(deserializer)? {
            JobProgressRepr::Struct {
                cursor,
                total,
                note,
            }
            | JobProgressRepr::Tuple3WithNote(cursor, total, note) => Self {
                cursor,
                total,
                note,
            },
            JobProgressRepr::Tuple2(cursor, total) => Self {
                cursor,
                total,
                note: None,
            },
            JobProgressRepr::Cursor(cursor) => Self::from(cursor),
        })
    }
}

impl JobState {
    pub(crate) fn new(storage: Storage, job_id: JobId, meta: &crate::JobMeta) -> Self {
        Self {
            cancellation: storage
                .internal
                .cancellation_token(&job_id, meta.created_at),
            store: StateStore::Redis { storage, job_id },
            value: meta.state.clone(),
        }
    }

    /// Creates isolated state for a unit test. Updates are visible to clones
    /// via [`Self::load`] and [`Self::progress`] without connecting to Redis.
    pub fn for_test(meta: &crate::JobMeta) -> Self {
        Self {
            cancellation: Arc::new(CancellationToken::new()),
            store: StateStore::Local(Arc::new(tokio::sync::Mutex::new(meta.state.clone()))),
            value: meta.state.clone(),
        }
    }

    pub async fn update(&self, state: impl Serialize) -> Result<(), OxanaError> {
        let value = serde_json::to_value(state).map_err(OxanaError::JobStateJsonError)?;
        match &self.store {
            StateStore::Redis { storage, job_id } => {
                storage.internal.update_state(job_id, value).await
            }
            StateStore::Local(current) => {
                *current.lock().await = Some(value);
                Ok(())
            }
        }
    }

    pub async fn update_progress(
        &self,
        progress: impl Into<JobProgress>,
    ) -> Result<(), OxanaError> {
        self.update(progress.into()).await
    }

    /// Reads the latest progress from Redis.
    pub async fn progress(&self) -> Result<Option<JobProgress>, OxanaError> {
        self.load().await
    }

    /// Reads the current state from Redis, including updates from this attempt.
    /// Returns `None` if the job is missing or has no saved state.
    pub async fn load<S: DeserializeOwned>(&self) -> Result<Option<S>, OxanaError> {
        let current = match &self.store {
            StateStore::Redis { storage, job_id } => storage
                .get_job(job_id)
                .await?
                .and_then(|job| job.meta.state),
            StateStore::Local(current) => current.lock().await.clone(),
        };
        current
            .map(serde_json::from_value)
            .transpose()
            .map_err(OxanaError::JobStateJsonError)
    }

    pub async fn iter_with_progress<I>(
        &self,
        iter: I,
    ) -> Result<JobProgressIterator<'_, I>, OxanaError>
    where
        I: Iterator,
    {
        JobProgressIterator::new(self, iter).await
    }

    /// Reads the snapshot taken at the start of this attempt without contacting Redis.
    /// Updates leave this snapshot unchanged. Use [`Self::load`] for the latest value.
    pub fn get<S: DeserializeOwned>(&self) -> Result<Option<S>, OxanaError> {
        self.value
            .as_ref()
            .map(S::deserialize)
            .transpose()
            .map_err(OxanaError::JobStateJsonError)
    }
}

#[cfg(test)]
mod tests {
    use super::JobProgress;
    use serde_json::json;

    #[test]
    fn job_progress_converts_from_supported_values() {
        assert_eq!(
            JobProgress::from(7),
            JobProgress {
                cursor: 7,
                total: 0,
                note: None,
            }
        );
        assert_eq!(
            JobProgress::from((7, 10)),
            JobProgress {
                cursor: 7,
                total: 10,
                note: None,
            }
        );
        assert_eq!(
            JobProgress::from((7, 10, "chunk imported".to_string())).note,
            Some("chunk imported".to_string())
        );
        assert_eq!(
            JobProgress::from((7, 10, Some("chunk imported".to_string()))).note,
            Some("chunk imported".to_string())
        );
    }

    #[test]
    fn job_progress_deserializes_from_supported_shapes() {
        let expected = JobProgress {
            cursor: 7,
            total: 10,
            note: None,
        };

        assert_eq!(
            serde_json::from_value::<JobProgress>(json!(7)).unwrap(),
            JobProgress::from(7)
        );
        assert_eq!(
            serde_json::from_value::<JobProgress>(json!([7, 10])).unwrap(),
            expected
        );
        assert_eq!(
            serde_json::from_value::<JobProgress>(json!([7, 10, "chunk imported"])).unwrap(),
            JobProgress {
                note: Some("chunk imported".to_string()),
                ..expected.clone()
            }
        );
        assert_eq!(
            serde_json::from_value::<JobProgress>(serde_json::to_value(expected.clone()).unwrap())
                .unwrap(),
            expected
        );
    }
}
