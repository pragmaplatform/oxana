#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OxanaError {
    #[error("Shutdown timeout reached; remaining tasks were cancelled")]
    ShutdownTimeout,
    #[error("Job timed out after {0:?}")]
    JobTimeout(std::time::Duration),
    #[error("Generic error: {0}")]
    GenericError(String),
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
    #[error("Deadpool Redis error: {0}")]
    DeadpoolRedisError(#[from] deadpool_redis::redis::RedisError),
    #[error("Deadpool Redis pool error: {0}")]
    DeadpoolRedisPoolError(#[from] deadpool_redis::PoolError),
    #[error("Deadpool Redis create pool error: {0}")]
    DeadpoolRedisCreatePoolError(#[from] deadpool_redis::CreatePoolError),
    #[error("Deadpool Redis config error: {0}")]
    DeadpoolRedisConfigError(#[from] deadpool_redis::ConfigError),
    #[error("Deadpool Redis build error: {0}")]
    DeadpoolRedisBuildError(#[from] deadpool_redis::BuildError),
    #[error("Config error: {0}")]
    ConfigError(String),
    #[error("Job state json error: {0}")]
    JobStateJsonError(serde_json::Error),
}
