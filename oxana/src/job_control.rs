use std::sync::Arc;
use std::time::Duration;

use crate::{BoxError, OxanaError};

/// Ordered outcomes for a single call to [`Worker::process_batch`](crate::Worker::process_batch).
///
/// Return `Err(BatchResults::new([Ok(()), Err(Terminal("invalid".into()).into())]).into())`
/// from a batch handler returning `Result<(), BoxError>`. A custom error may also
/// expose this marker through [`source`](std::error::Error::source).
///
/// Supply one result per input in the same order. Success acknowledges that job.
/// Oxana acknowledges successes together, then handles errors in input order
/// using each job's retry policy or [`Terminal`]/[`Snooze`] control.
/// A length mismatch fails the whole batch before acknowledging any item.
/// Single-job workers treat this marker as an ordinary error.
#[derive(Clone, Debug, thiserror::Error)]
#[error("per-job batch results")]
pub struct BatchResults(pub(crate) Arc<[Result<(), BoxError>]>);

impl BatchResults {
    /// Collects results in the order of the handler's input items.
    /// For `anyhow::Result<()>`, enable the `anyhow` feature and use
    /// `BatchResults::from_anyhow` before boxing errors to preserve job controls.
    pub fn new(results: impl IntoIterator<Item = Result<(), BoxError>>) -> Self {
        Self(results.into_iter().collect())
    }

    /// Collects `anyhow` results while preserving [`Terminal`], [`Snooze`] and
    /// downcasts to the original error. Pass the results before converting
    /// errors to [`BoxError`]. This drops the backtrace captured by `anyhow`.
    #[cfg(feature = "anyhow")]
    pub fn from_anyhow(results: impl IntoIterator<Item = anyhow::Result<()>>) -> Self {
        Self::new(
            results
                .into_iter()
                .map(|item| item.map_err(crate::worker::convert_error)),
        )
    }

    // A wrapper only lends us its source. Share the results so item errors
    // retain their concrete types without requiring Clone.
    pub(crate) fn resolve(error: BoxError, expected: usize) -> Result<Option<Self>, BoxError> {
        let mut current = Some(error.as_ref() as &(dyn std::error::Error + 'static));
        while let Some(cause) = current {
            if let Some(results) = cause.downcast_ref::<Self>() {
                if results.0.len() != expected {
                    return Err(OxanaError::GenericError(format!(
                        "BatchResults contained {} results for {expected} jobs",
                        results.0.len()
                    ))
                    .into());
                }
                return Ok(Some(results.clone()));
            }
            current = cause.source();
        }
        Err(error)
    }
}

/// Worker error that ends a job immediately, regardless of `max_retries`.
///
/// The job is moved straight to the dead queue on this run, with the error
/// recorded on the job so the reason shows in the dashboard. Use it for
/// failures that retrying cannot fix (invalid input, a permanent refusal).
///
/// Return it directly (`Err(Terminal("reason".into()).into())` with
/// [`BoxError`](crate::BoxError)) or wrap it as the
/// [`source`](std::error::Error::source) of your own error type: Oxana looks
/// for it anywhere in the error's source chain.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct Terminal(pub String);

/// Worker error that postpones a job without spending a retry.
///
/// The same job (same id, same retry count, current state) is scheduled to
/// run again after the given duration. Like [`Terminal`], it may be returned
/// directly or found anywhere in the error's source chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("job snoozed for {0:?}")]
pub struct Snooze(pub Duration);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobControl {
    Terminal,
    Snooze(Duration),
}

/// Finds the first [`Terminal`] or [`Snooze`] in the error's source chain.
pub(crate) fn job_control(error: &(dyn std::error::Error + 'static)) -> Option<JobControl> {
    let mut current = Some(error);
    while let Some(error) = current {
        if error.is::<Terminal>() {
            return Some(JobControl::Terminal);
        }
        if let Some(Snooze(delay)) = error.downcast_ref::<Snooze>() {
            return Some(JobControl::Snooze(*delay));
        }
        current = error.source();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("wrapper")]
    struct Wrapper(#[source] Box<dyn std::error::Error + Send + Sync>);

    #[test]
    fn plain_errors_have_no_control() {
        let error = std::io::Error::other("boom");
        assert_eq!(job_control(&error), None);
    }

    #[test]
    fn terminal_is_found_directly_and_in_source_chain() {
        assert_eq!(
            job_control(&Terminal("bad".into())),
            Some(JobControl::Terminal)
        );
        let wrapped = Wrapper(Box::new(Terminal("bad".into())));
        assert_eq!(job_control(&wrapped), Some(JobControl::Terminal));
    }

    #[test]
    fn snooze_carries_its_delay() {
        let wrapped = Wrapper(Box::new(Snooze(Duration::from_secs(30))));
        assert_eq!(
            job_control(&wrapped),
            Some(JobControl::Snooze(Duration::from_secs(30)))
        );
    }

    #[test]
    fn terminal_display_is_the_reason() {
        assert_eq!(
            Terminal("invalid recipient".into()).to_string(),
            "invalid recipient"
        );
    }
}
