#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OxanaError {
    #[error("Shutdown timeout reached; remaining tasks were cancelled")]
    ShutdownTimeout,
    #[error("Job timed out after {0:?}")]
    JobTimeout(std::time::Duration),
    #[error("Generic error: {0}")]
    GenericError(String),
    #[error("Job must be scheduled before its latest-start deadline")]
    InvalidDeadline,
    #[error("Job not found")]
    JobNotFound,
    #[error("Json error: {0}")]
    JsonError(#[from] serde_json::Error),
    #[error("Semaphore error: {0}")]
    SemaphoreError(#[from] tokio::sync::AcquireError),
    #[error("Job factory error: {0}")]
    JobFactoryError(String),
    #[error("Worker error: {0}")]
    TokioJoinError(#[from] tokio::task::JoinError),
    #[error("Try from int error: {0}")]
    TryFromIntError(#[from] std::num::TryFromIntError),
    #[error("Std IO error: {0}")]
    StdIoError(#[from] std::io::Error),
    #[error("Redis error: {0}")]
    Redis(#[source] crate::BoxError),
    #[error("Pool error: {0}")]
    Pool(#[source] crate::BoxError),
    #[error("Config error: {0}")]
    ConfigError(String),
    #[error("Job state json error: {0}")]
    JobStateJsonError(serde_json::Error),
}

impl From<deadpool_redis::redis::RedisError> for OxanaError {
    fn from(error: deadpool_redis::redis::RedisError) -> Self {
        Self::Redis(Box::new(error))
    }
}

impl From<deadpool_redis::PoolError> for OxanaError {
    fn from(error: deadpool_redis::PoolError) -> Self {
        Self::Pool(Box::new(error))
    }
}

impl From<deadpool_redis::CreatePoolError> for OxanaError {
    fn from(error: deadpool_redis::CreatePoolError) -> Self {
        Self::Pool(Box::new(error))
    }
}

impl From<deadpool_redis::ConfigError> for OxanaError {
    fn from(error: deadpool_redis::ConfigError) -> Self {
        Self::Pool(Box::new(error))
    }
}

impl From<deadpool_redis::BuildError> for OxanaError {
    fn from(error: deadpool_redis::BuildError) -> Self {
        Self::Pool(Box::new(error))
    }
}
