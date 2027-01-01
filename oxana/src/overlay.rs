//! Optional settings shared by environment and file-based configuration.
use std::{ffi::OsString, num::NonZeroUsize, time::Duration};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::{OxanaError, runtime::MAX_PREFETCH};

/// An explicit limit or the string `"unlimited"`. An omitted field leaves the
/// builder's existing value unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Limit<T> {
    At(T),
    Unlimited,
}

impl<T> Limit<T> {
    pub(crate) fn into_option(self) -> Option<T> {
        match self {
            Self::At(value) => Some(value),
            Self::Unlimited => None,
        }
    }
}

fn duration(value: &str) -> Result<Duration, &'static str> {
    if value.trim() != "0"
        && let Ok(parsed) = humantime::parse_duration(value)
    {
        return Ok(parsed);
    }
    Err("expected a duration with units such as 500ms or 2m")
}

mod optional_duration {
    use super::*;

    pub fn serialize<S: Serializer>(
        value: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(d) => serializer.collect_str(&humantime::format_duration(*d)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
        Option::<String>::deserialize(d)?
            .as_deref()
            .map(duration)
            .transpose()
            .map_err(D::Error::custom)
    }
}

fn deadline(value: &str) -> Result<Limit<Duration>, &'static str> {
    if value == "unlimited" {
        Ok(Limit::Unlimited)
    } else {
        duration(value).map(Limit::At)
    }
}

impl Serialize for Limit<Duration> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::At(d) => serializer.collect_str(&humantime::format_duration(*d)),
            Self::Unlimited => serializer.serialize_str("unlimited"),
        }
    }
}

impl<'de> Deserialize<'de> for Limit<Duration> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        deadline(&String::deserialize(d)?).map_err(D::Error::custom)
    }
}

impl Serialize for Limit<NonZeroUsize> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::At(n) => n.serialize(serializer),
            Self::Unlimited => serializer.serialize_str("unlimited"),
        }
    }
}

impl<'de> Deserialize<'de> for Limit<NonZeroUsize> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Value {
            Count(NonZeroUsize),
            Keyword(String),
        }
        match Value::deserialize(d)? {
            Value::Count(n) => Ok(Self::At(n)),
            Value::Keyword(s) if s == "unlimited" => Ok(Self::Unlimited),
            Value::Keyword(_) => Err(D::Error::custom("expected a positive integer or unlimited")),
        }
    }
}

/// Partial runtime settings for [`crate::RuntimeBuilder::with_config`].
/// Use comma-separated names in environment variables and arrays in files.
/// Durations use strings with units. Supplying either `only_*` field replaces
/// all earlier inclusions. The same rule applies independently to `except_*`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct RuntimeConfig {
    /// Include queues from these groups. By default all queues are eligible.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_ONLY_GROUPS`.
    pub only_groups: Option<Vec<String>>,
    /// Exclude queues in these groups. Defaults to no group exclusions.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_EXCEPT_GROUPS`.
    pub except_groups: Option<Vec<String>>,
    /// Include these static keys or dynamic prefixes. By default all queues are eligible.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_ONLY_QUEUES`.
    pub only_queues: Option<Vec<String>>,
    /// Exclude these static keys or dynamic prefixes. Defaults to no queue exclusions.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_EXCEPT_QUEUES`.
    pub except_queues: Option<Vec<String>>,
    /// Claims per unthrottled fetch, from 1 to 32. Defaults to 1.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_PREFETCH_LIMIT`.
    pub prefetch_limit: Option<usize>,
    /// Consecutive Redis failures tolerated by background loops. Defaults to 30.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_REDIS_FAILURE_TOLERANCE`.
    pub redis_failure_tolerance: Option<u32>,
    /// Shutdown deadline. Defaults to `180s`. Use `0s` for immediate cancellation or `unlimited` to wait indefinitely.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_SHUTDOWN_TIMEOUT`.
    pub shutdown_timeout: Option<Limit<Duration>>,
    /// Wait after polling an empty unthrottled queue. Defaults to `1s`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_IDLE_POLL_INTERVAL`.
    #[serde(with = "optional_duration")]
    pub idle_poll_interval: Option<Duration>,
    /// Grace before retiring idle dynamic queues. Defaults to `30s`. Use `0s` for the first eligible scan.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_DYNAMIC_QUEUE_IDLE_GRACE`.
    #[serde(with = "optional_duration")]
    pub dynamic_queue_idle_grace: Option<Duration>,
    /// Fallback delay when a throttle has no precise wait time. Defaults to `100ms`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_THROTTLED_QUEUE_FALLBACK_WAIT`.
    #[serde(with = "optional_duration")]
    pub throttled_queue_fallback_wait: Option<Duration>,
    /// Time between checks for due retries. Defaults to `300ms`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_RETRY_POLL_INTERVAL`.
    #[serde(with = "optional_duration")]
    pub retry_poll_interval: Option<Duration>,
    /// Time between checks for due scheduled jobs. Defaults to `300ms`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_SCHEDULE_POLL_INTERVAL`.
    #[serde(with = "optional_duration")]
    pub schedule_poll_interval: Option<Duration>,
    /// Time between process heartbeats. Defaults to `500ms`. Coordinate across workers.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_HEARTBEAT_INTERVAL`.
    #[serde(with = "optional_duration")]
    pub heartbeat_interval: Option<Duration>,
    /// Time before peers can recover a process's jobs. Defaults to `5s`. Keep above every worker's heartbeat interval.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_DEAD_PROCESS_THRESHOLD`.
    #[serde(with = "optional_duration")]
    pub dead_process_threshold: Option<Duration>,
    /// Time between scans for dead workers. Defaults to `2s`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_RESURRECT_SCAN_INTERVAL`.
    #[serde(with = "optional_duration")]
    pub resurrect_scan_interval: Option<Duration>,
    /// Dispatcher delay after a tolerated Redis failure. Defaults to `1s`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_REDIS_ERROR_BACKOFF`.
    #[serde(with = "optional_duration")]
    pub redis_error_backoff: Option<Duration>,
    /// Offset from startup for the first cron occurrence. Defaults to `3s`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_CRON_INITIAL_OFFSET`.
    #[serde(with = "optional_duration")]
    pub cron_initial_offset: Option<Duration>,
    /// How far ahead to schedule cron jobs. Defaults to `30s`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_CRON_LOOKAHEAD`.
    #[serde(with = "optional_duration")]
    pub cron_lookahead: Option<Duration>,
    /// Time between cron scheduling checks. Defaults to `1s`.
    /// [`Self::from_env`] reads `OXANA_RUNTIME_CRON_TICK_INTERVAL`.
    #[serde(with = "optional_duration")]
    pub cron_tick_interval: Option<Duration>,
}

/// Partial storage settings for [`crate::StorageBuilder::with_config`].
/// Supply `REDIS_URL` and optional `REDIS_STATS_URL` separately through
/// [`crate::StorageBuilder::build_from_env`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct StorageConfig {
    /// Redis key namespace. Defaults to `oxanus`. Use the same value for producers and consumers.
    /// [`Self::from_env`] reads `OXANA_STORAGE_NAMESPACE`.
    pub namespace: Option<String>,
    /// Maximum connections per pool created by Oxana. Accepts 1–65,535 and defaults to 50.
    /// [`Self::from_env`] reads `OXANA_STORAGE_MAX_POOL_SIZE`.
    pub max_pool_size: Option<usize>,
    /// Wait, create and recycle timeouts for pools created by Oxana. Each defaults to `300ms`.
    /// [`Self::from_env`] reads `OXANA_STORAGE_POOL_TIMEOUT`.
    #[serde(with = "optional_duration")]
    pub pool_timeout: Option<Duration>,
    /// Redis response timeout for pools created by Oxana. Defaults to `60s`.
    /// [`Self::from_env`] reads `OXANA_STORAGE_REDIS_RESPONSE_TIMEOUT`.
    #[serde(with = "optional_duration")]
    pub redis_response_timeout: Option<Duration>,
    /// Maximum retained dead jobs per namespace. Defaults to 1000. Use a positive integer or `unlimited`.
    /// [`Self::from_env`] reads `OXANA_STORAGE_DEAD_JOB_LIMIT`.
    pub dead_job_limit: Option<Limit<NonZeroUsize>>,
}

fn list(value: &str) -> Vec<String> {
    let mut names = Vec::new();
    for name in value.split(',').map(str::trim) {
        if !names.iter().any(|existing| existing == name) {
            names.push(name.to_owned());
        }
    }
    names
}

fn integer<T: std::str::FromStr>(value: &str) -> Result<T, &'static str> {
    value
        .parse()
        .map_err(|_error| "expected an unsigned integer in range")
}

// Kubernetes may inject links for both "oxana-runtime" and longer names
// such as "oxana-runtime-api". A bare PORT needs a URI to distinguish typos.
fn service_link(key: &str, value: &str) -> bool {
    if matches!(key, "SERVICE_HOST" | "SERVICE_PORT")
        || key.ends_with("_SERVICE_HOST")
        || key.ends_with("_SERVICE_PORT")
        || key.starts_with("SERVICE_PORT_")
        || key.contains("_SERVICE_PORT_")
    {
        return true;
    }
    if (key == "PORT" || key.ends_with("_PORT"))
        && ["tcp://", "udp://", "sctp://"]
            .iter()
            .any(|scheme| value.starts_with(scheme))
    {
        return true;
    }
    let Some(port) = key
        .rsplit_once("_PORT_")
        .map(|(_, tail)| tail)
        .or_else(|| key.strip_prefix("PORT_"))
    else {
        return false;
    };
    let Some((number, protocol)) = port.split_once('_') else {
        return false;
    };
    let (protocol, suffix) = protocol.split_once('_').unwrap_or((protocol, ""));
    number.parse::<u16>().is_ok()
        && matches!(protocol, "TCP" | "UDP" | "SCTP")
        && matches!(suffix, "" | "ADDR" | "PORT" | "PROTO")
}

trait Overlay: Default {
    const SECTION: &'static str;
    fn set(&mut self, field: &str, value: &str) -> Result<(), &'static str>;
    fn check(&self, prefix: &str) -> Result<(), OxanaError>;

    fn read(
        prefix: &str,
        vars: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Result<Self, OxanaError> {
        if prefix.len() < 2 || !prefix.ends_with('_') {
            return Err(OxanaError::ConfigError(
                "expected a non-empty prefix ending in _".into(),
            ));
        }
        let prefix = format!("{prefix}{}_", Self::SECTION);
        let mut config = Self::default();
        for (key, value) in vars {
            if !key.as_encoded_bytes().starts_with(prefix.as_bytes()) {
                continue;
            }
            let key = key.into_string().map_err(|_error| {
                OxanaError::ConfigError(format!("{prefix} variable name is not Unicode"))
            })?;
            let field = &key[prefix.len()..];
            let value = value
                .into_string()
                .map_err(|_error| OxanaError::ConfigError(format!("{key} is not Unicode")))?;
            if service_link(field, &value) {
                continue;
            }
            config
                .set(field, &value)
                .map_err(|reason| OxanaError::ConfigError(format!("{key}: {reason}")))?;
        }
        config.check(&prefix)?;
        Ok(config)
    }
}

fn positive_durations(prefix: &str, fields: &[(&str, Option<Duration>)]) -> Result<(), OxanaError> {
    for (name, value) in fields {
        if *value == Some(Duration::ZERO) {
            return Err(OxanaError::ConfigError(format!(
                "{prefix}{name} must be positive"
            )));
        }
    }
    Ok(())
}

impl Overlay for RuntimeConfig {
    const SECTION: &'static str = "RUNTIME";

    fn set(&mut self, field: &str, value: &str) -> Result<(), &'static str> {
        match field {
            "ONLY_GROUPS" => self.only_groups = Some(list(value)),
            "EXCEPT_GROUPS" => self.except_groups = Some(list(value)),
            "ONLY_QUEUES" => self.only_queues = Some(list(value)),
            "EXCEPT_QUEUES" => self.except_queues = Some(list(value)),
            "PREFETCH_LIMIT" => self.prefetch_limit = Some(integer(value)?),
            "REDIS_FAILURE_TOLERANCE" => self.redis_failure_tolerance = Some(integer(value)?),
            "SHUTDOWN_TIMEOUT" => self.shutdown_timeout = Some(deadline(value)?),
            "IDLE_POLL_INTERVAL" => self.idle_poll_interval = Some(duration(value)?),
            "DYNAMIC_QUEUE_IDLE_GRACE" => self.dynamic_queue_idle_grace = Some(duration(value)?),
            "THROTTLED_QUEUE_FALLBACK_WAIT" => {
                self.throttled_queue_fallback_wait = Some(duration(value)?);
            }
            "RETRY_POLL_INTERVAL" => self.retry_poll_interval = Some(duration(value)?),
            "SCHEDULE_POLL_INTERVAL" => self.schedule_poll_interval = Some(duration(value)?),
            "HEARTBEAT_INTERVAL" => self.heartbeat_interval = Some(duration(value)?),
            "DEAD_PROCESS_THRESHOLD" => self.dead_process_threshold = Some(duration(value)?),
            "RESURRECT_SCAN_INTERVAL" => self.resurrect_scan_interval = Some(duration(value)?),
            "REDIS_ERROR_BACKOFF" => self.redis_error_backoff = Some(duration(value)?),
            "CRON_INITIAL_OFFSET" => self.cron_initial_offset = Some(duration(value)?),
            "CRON_LOOKAHEAD" => self.cron_lookahead = Some(duration(value)?),
            "CRON_TICK_INTERVAL" => self.cron_tick_interval = Some(duration(value)?),
            _ => return Err("unknown runtime setting"),
        }
        Ok(())
    }

    fn check(&self, prefix: &str) -> Result<(), OxanaError> {
        for (name, names) in [
            ("ONLY_GROUPS", &self.only_groups),
            ("EXCEPT_GROUPS", &self.except_groups),
            ("ONLY_QUEUES", &self.only_queues),
            ("EXCEPT_QUEUES", &self.except_queues),
        ] {
            if let Some(names) = names
                && (names.is_empty() || names.iter().any(|s| s.trim().is_empty()))
            {
                return Err(OxanaError::ConfigError(format!(
                    "{prefix}{name} requires a non-empty list without empty entries"
                )));
            }
        }
        if self
            .prefetch_limit
            .is_some_and(|n| !(1..=MAX_PREFETCH).contains(&n))
        {
            return Err(OxanaError::ConfigError(format!(
                "{prefix}PREFETCH_LIMIT must be in 1..={MAX_PREFETCH}"
            )));
        }
        positive_durations(
            prefix,
            &[
                ("IDLE_POLL_INTERVAL", self.idle_poll_interval),
                (
                    "THROTTLED_QUEUE_FALLBACK_WAIT",
                    self.throttled_queue_fallback_wait,
                ),
                ("RETRY_POLL_INTERVAL", self.retry_poll_interval),
                ("SCHEDULE_POLL_INTERVAL", self.schedule_poll_interval),
                ("HEARTBEAT_INTERVAL", self.heartbeat_interval),
                ("DEAD_PROCESS_THRESHOLD", self.dead_process_threshold),
                ("RESURRECT_SCAN_INTERVAL", self.resurrect_scan_interval),
                ("REDIS_ERROR_BACKOFF", self.redis_error_backoff),
                ("CRON_TICK_INTERVAL", self.cron_tick_interval),
            ],
        )
    }
}

impl Overlay for StorageConfig {
    const SECTION: &'static str = "STORAGE";

    fn set(&mut self, field: &str, value: &str) -> Result<(), &'static str> {
        match field {
            "NAMESPACE" => self.namespace = Some(value.to_owned()),
            "MAX_POOL_SIZE" => self.max_pool_size = Some(integer(value)?),
            "POOL_TIMEOUT" => self.pool_timeout = Some(duration(value)?),
            "REDIS_RESPONSE_TIMEOUT" => self.redis_response_timeout = Some(duration(value)?),
            "DEAD_JOB_LIMIT" => {
                self.dead_job_limit = Some(match value {
                    "unlimited" => Limit::Unlimited,
                    _ => Limit::At(
                        value
                            .parse()
                            .map_err(|_error| "expected a positive integer or unlimited")?,
                    ),
                });
            }
            "REDIS_URL" | "REDIS_STATS_URL" => {
                return Err("use REDIS_URL or REDIS_STATS_URL without the storage prefix");
            }
            _ => return Err("unknown storage setting"),
        }
        Ok(())
    }

    fn check(&self, prefix: &str) -> Result<(), OxanaError> {
        if self.namespace.as_ref().is_some_and(|n| n.trim().is_empty()) {
            return Err(OxanaError::ConfigError(format!(
                "{prefix}NAMESPACE must not be empty"
            )));
        }
        // Deadpool preallocates all slots. Bound allocations from external settings.
        if self
            .max_pool_size
            .is_some_and(|size| !(1..=65_535).contains(&size))
        {
            return Err(OxanaError::ConfigError(format!(
                "{prefix}MAX_POOL_SIZE must be in 1..=65535"
            )));
        }
        positive_durations(
            prefix,
            &[
                ("POOL_TIMEOUT", self.pool_timeout),
                ("REDIS_RESPONSE_TIMEOUT", self.redis_response_timeout),
            ],
        )
    }
}

macro_rules! env_config {
    ($config:ty) => {
        impl $config {
            /// Reads this section under the default `OXANA_` prefix.
            pub fn from_env() -> Result<Self, OxanaError> {
                Self::from_env_prefix("OXANA_")
            }

            /// Replaces `OXANA_` with a prefix such as `BILLING_`, retaining
            /// the section (`RUNTIME_` or `STORAGE_`). No fallback is applied.
            pub fn from_env_prefix(prefix: &str) -> Result<Self, OxanaError> {
                Self::read(prefix, std::env::vars_os())
            }

            pub(crate) fn validate(&self) -> Result<(), OxanaError> {
                self.check("")
            }
        }
    };
}

env_config!(RuntimeConfig);
env_config!(StorageConfig);

#[cfg(test)]
mod tests;
