use crate::OxanaError;
use serde::{Deserialize, Serialize};
use std::{
    any::TypeId,
    borrow::Cow,
    hash::{Hash, Hasher},
    time::Duration,
};

/// A marker type for selecting related queues at runtime.
///
/// Derive `oxana::QueueGroup` on a unit struct or implement this trait manually.
/// Membership is local to the process and does not change Redis keys.
pub trait QueueGroup: 'static {
    /// Stable, case-sensitive name for environment and file selectors.
    const NAME: &'static str;
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Group {
    pub id: TypeId,
    pub name: &'static str,
    pub rust_type: &'static str,
}

impl Group {
    pub fn of<G: QueueGroup>() -> Self {
        Self {
            id: TypeId::of::<G>(),
            name: G::NAME,
            rust_type: std::any::type_name::<G>(),
        }
    }
}

pub trait Queue: Send + Sync {
    /// Dynamic keys use `prefix#instance`. Legacy `prefix-instance` keys without
    /// a `#` are also discovered. Exact static registrations take precedence,
    /// followed by the longest matching dynamic prefix.
    ///
    /// Derived dynamic queues return [`OxanaError::JsonError`] if serialization
    /// fails. Manual dynamic queues must implement this method.
    fn key(&self) -> Result<String, OxanaError> {
        match Self::to_config().kind {
            QueueKind::Static { key } => Ok(key),
            QueueKind::Dynamic { prefix, .. } => Err(OxanaError::ConfigError(format!(
                "Dynamic queue {prefix} must implement Queue::key() with an instance-specific suffix"
            ))),
        }
    }

    fn to_config() -> QueueConfig;

    fn config(&self) -> QueueConfig {
        Self::to_config()
    }
}

/// A typed queue or an exact Redis queue name without the storage namespace.
pub trait QueueKey: Send + Sync {
    fn queue_key(&self) -> Result<Cow<'_, str>, OxanaError>;

    /// Typed queues supply their configured concurrency for effective config reads.
    fn queue_concurrency(&self) -> Option<QueueConcurrency> {
        None
    }
}

impl<Q: Queue> QueueKey for Q {
    fn queue_key(&self) -> Result<Cow<'_, str>, OxanaError> {
        self.key().map(Cow::Owned)
    }

    fn queue_concurrency(&self) -> Option<QueueConcurrency> {
        Some(self.config().concurrency)
    }
}

impl QueueKey for &str {
    fn queue_key(&self) -> Result<Cow<'_, str>, OxanaError> {
        Ok(Cow::Borrowed(self))
    }
}

#[derive(Debug, Clone)]
pub struct QueueConfig {
    pub kind: QueueKind,
    pub concurrency: QueueConcurrency,
    pub throttle: Option<QueueThrottle>,
    pub(crate) idle_grace: Duration,
    pub(crate) groups: Vec<Group>,
}

impl PartialEq for QueueConfig {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
    }
}

impl Eq for QueueConfig {}

impl Hash for QueueConfig {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.kind.hash(state);
    }
}

impl QueueConfig {
    pub fn as_dynamic(prefix: impl Into<String>) -> Self {
        Self {
            kind: QueueKind::Dynamic {
                prefix: prefix.into(),
                discovery_interval: Duration::from_millis(500),
            },
            concurrency: QueueConcurrency::Fixed(1),
            throttle: None,
            idle_grace: Duration::from_secs(30),
            groups: Vec::new(),
        }
    }

    pub fn as_static(key: impl Into<String>) -> Self {
        Self {
            kind: QueueKind::Static { key: key.into() },
            idle_grace: Duration::ZERO,
            concurrency: QueueConcurrency::Fixed(1),
            throttle: None,
            groups: Vec::new(),
        }
    }

    /// Adds this queue to a group. Call repeatedly for multiple groups.
    pub fn group<G: QueueGroup>(mut self) -> Self {
        if !self.in_group::<G>() {
            self.groups.push(Group::of::<G>());
        }
        self
    }

    /// Whether this queue belongs to the given group.
    pub fn in_group<G: QueueGroup>(&self) -> bool {
        self.groups.iter().any(|g| g.id == TypeId::of::<G>())
    }

    /// Sets a fixed concurrency limit.
    ///
    /// # Panics
    ///
    /// Panics if the concurrency is zero, since a zero-permit queue would
    /// silently never process jobs.
    pub fn concurrency(mut self, concurrency: usize) -> Self {
        assert!(concurrency > 0, "concurrency must be greater than zero");
        self.concurrency = QueueConcurrency::Fixed(concurrency);
        self
    }

    /// Sets the default concurrency used by the runtime queue configuration.
    ///
    /// Runtime queue config is persisted in Redis, so this value is used when a
    /// queue does not have an existing runtime override yet.
    pub fn dynamic_concurrency(mut self, default_concurrency: usize) -> Self {
        self.concurrency = QueueConcurrency::Dynamic {
            default: default_concurrency,
        };
        self
    }

    pub fn throttle(mut self, throttle: QueueThrottle) -> Self {
        self.throttle = Some(throttle);
        self
    }

    /// Sets the delay between discovery passes for new and returning dynamic
    /// queues (default 500 ms). Pickup also takes time to scan Redis and load
    /// queue settings. Shorter delays increase scan frequency.
    ///
    /// # Panics
    ///
    /// Panics for a static queue or a zero interval.
    pub fn discovery_interval(mut self, interval: Duration) -> Self {
        let interval = require_non_zero_duration("discovery_interval", interval);
        match &mut self.kind {
            QueueKind::Dynamic {
                discovery_interval, ..
            } => {
                *discovery_interval = interval;
            }
            QueueKind::Static { key } => {
                panic!(
                    "discovery_interval can only be set on dynamic queues (static queue `{key}`)"
                );
            }
        }
        self
    }

    /// Keeps a drained dynamic queue polling for at least this long (default 30 seconds).
    ///
    /// The first successful discovery pass with no ready list or outstanding
    /// permits starts the grace period. A ready list or a processed job resets
    /// it. Retirement happens on the first eligible pass after the grace
    /// period. Use [`Duration::ZERO`] to retire on the first eligible pass.
    ///
    /// # Panics
    ///
    /// Panics for a static queue.
    pub fn idle_grace(mut self, grace: Duration) -> Self {
        if let QueueKind::Static { key } = &self.kind {
            panic!("idle_grace can only be set on dynamic queues (static queue `{key}`)");
        }
        self.idle_grace = grace;
        self
    }

    pub fn static_key(&self) -> Option<String> {
        match &self.kind {
            QueueKind::Static { key } => Some(key.clone()),
            QueueKind::Dynamic { .. } => None,
        }
    }

    pub fn key_or_prefix(&self) -> String {
        self.registered_name().to_owned()
    }

    pub(crate) fn registered_name(&self) -> &str {
        match &self.kind {
            QueueKind::Static { key } => key,
            QueueKind::Dynamic { prefix, .. } => prefix,
        }
    }
}

pub(crate) fn require_non_zero_duration(name: &str, duration: Duration) -> Duration {
    assert!(!duration.is_zero(), "{name} must be greater than zero");
    duration
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum QueueConcurrency {
    Fixed(usize),
    Dynamic { default: usize },
}

impl QueueConcurrency {
    pub fn default_concurrency(self) -> usize {
        match self {
            Self::Fixed(concurrency) => concurrency,
            Self::Dynamic { default } => default,
        }
    }

    pub fn is_dynamic(self) -> bool {
        matches!(self, Self::Dynamic { .. })
    }

    pub(crate) fn stored_runtime_default(self) -> QueueRuntimeConfig {
        QueueRuntimeConfig {
            concurrency: self.is_dynamic().then_some(self.default_concurrency()),
            state: QueueState::Active,
        }
    }

    pub(crate) fn effective_runtime_config(
        self,
        runtime_config: QueueRuntimeConfig,
    ) -> QueueRuntimeConfig {
        let concurrency = match self {
            Self::Fixed(concurrency) => concurrency,
            Self::Dynamic { default } => runtime_config.concurrency.unwrap_or(default),
        };

        QueueRuntimeConfig {
            concurrency: Some(concurrency),
            state: runtime_config.state,
        }
    }
}

#[derive(Debug, Clone)]
pub enum QueueKind {
    Static {
        key: String,
    },
    Dynamic {
        prefix: String,
        discovery_interval: Duration,
    },
}

impl PartialEq for QueueKind {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (QueueKind::Static { key: k1 }, QueueKind::Static { key: k2 }) => k1 == k2,
            (QueueKind::Dynamic { prefix: p1, .. }, QueueKind::Dynamic { prefix: p2, .. }) => {
                p1 == p2
            }
            _ => false,
        }
    }
}

impl Eq for QueueKind {}

impl Hash for QueueKind {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            QueueKind::Static { key } => key.hash(state),
            QueueKind::Dynamic { prefix, .. } => prefix.hash(state),
        }
    }
}

// A derived queue such as team-west#1 belongs to team-west.
// Legacy hand-written keys such as team-west have no '#'.
pub(crate) fn is_dynamic_suffix(suffix: &str) -> bool {
    suffix.starts_with('#') || (suffix.starts_with('-') && !suffix.contains('#'))
}

impl QueueKind {
    pub(crate) fn takes_precedence_over(&self, prefix: &str, name: &str) -> bool {
        match self {
            Self::Static { key } => name == key,
            Self::Dynamic { prefix: other, .. } => {
                other.len() > prefix.len()
                    && name.strip_prefix(other).is_some_and(is_dynamic_suffix)
            }
        }
    }

    pub fn is_dynamic(&self) -> bool {
        matches!(self, QueueKind::Dynamic { .. })
    }

    pub fn is_static(&self) -> bool {
        matches!(self, QueueKind::Static { .. })
    }
}

#[derive(Debug, Clone)]
pub struct QueueThrottle {
    /// Oxana rounds the window up to whole milliseconds for Redis.
    pub window: Duration,
    pub limit: u64,
}

impl QueueThrottle {
    // Redis expires throttle reservations in whole milliseconds. Round up
    // so a positive window can never collapse to zero.
    pub(crate) fn window_ms(&self) -> i64 {
        i64::try_from(self.window.as_nanos().div_ceil(1_000_000)).unwrap_or(i64::MAX)
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueState {
    #[default]
    Active,
    Paused,
}

impl QueueState {
    pub fn is_active(self) -> bool {
        matches!(self, Self::Active)
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Active => "Active",
            Self::Paused => "Paused",
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct QueueRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<usize>,
    #[serde(default)]
    pub state: QueueState,
}

impl QueueRuntimeConfig {
    pub fn new(concurrency: usize) -> Self {
        Self {
            concurrency: Some(concurrency),
            state: QueueState::Active,
        }
    }

    pub fn with_defaults(mut self, defaults: Self) -> Self {
        self.concurrency = self.concurrency.or(defaults.concurrency);
        self
    }
}

#[doc(hidden)]
pub fn value_to_queue_key(value: serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "".to_string(),
        serde_json::Value::String(s) => s,
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Array(a) => a
            .into_iter()
            .map(value_to_queue_key)
            .collect::<Vec<String>>()
            .join(":"),
        serde_json::Value::Object(object) => object
            .into_iter()
            .map(|(k, v)| format!("{}={}", k, value_to_queue_key(v)))
            .collect::<Vec<String>>()
            .join(":"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Serialize)]
    struct TestStaticQueue;

    impl Queue for TestStaticQueue {
        fn to_config() -> QueueConfig {
            QueueConfig::as_static("test_static_queue")
        }
    }

    #[derive(Serialize)]
    struct TestDynamicQueue {
        name: String,
        age: u32,
        is_student: bool,
    }

    impl Queue for TestDynamicQueue {
        fn key(&self) -> Result<String, OxanaError> {
            Ok(format!(
                "test_dynamic_queue#{}",
                value_to_queue_key(serde_json::to_value(self)?)
            ))
        }

        fn to_config() -> QueueConfig {
            QueueConfig::as_dynamic("test_dynamic_queue")
        }
    }

    #[test]
    fn throttle_window_rounds_up_to_redis_milliseconds() {
        let window_ms = |window| QueueThrottle { window, limit: 1 }.window_ms();
        assert_eq!(window_ms(Duration::ZERO), 0);
        assert_eq!(window_ms(Duration::from_nanos(1)), 1);
        assert_eq!(window_ms(Duration::from_millis(500)), 500);
        assert_eq!(window_ms(Duration::from_micros(500_001)), 501);
    }

    #[test]
    fn test_queue_key() {
        let static_queue = TestStaticQueue;
        let dynamic_queue = TestDynamicQueue {
            name: "John".to_string(),
            age: 30,
            is_student: true,
        };

        assert_eq!(static_queue.key().unwrap(), "test_static_queue");
        assert_eq!(
            dynamic_queue.key().unwrap(),
            "test_dynamic_queue#name=John:age=30:is_student=true"
        );
    }

    #[test]
    fn default_dynamic_queue_key_returns_config_error() {
        struct ManualDynamicQueue;

        impl Queue for ManualDynamicQueue {
            fn to_config() -> QueueConfig {
                QueueConfig::as_dynamic("manual_dynamic")
            }
        }

        assert!(matches!(
            ManualDynamicQueue.key(),
            Err(OxanaError::ConfigError(_))
        ));
    }

    #[cfg(feature = "macros")]
    #[test]
    fn test_define_queue_with_macro() {
        use crate as oxana; // needed for unit test

        #[derive(oxana::Registry)]
        #[allow(dead_code)]
        struct ComponentRegistry(oxana::ComponentRegistry<()>);

        #[derive(Serialize, oxana::Queue)]
        struct DefaultQueue;

        assert_eq!(DefaultQueue.key().unwrap(), "default_queue");
        assert_eq!(
            DefaultQueue.config().concurrency,
            QueueConcurrency::Fixed(1)
        );

        #[derive(Serialize, oxana::Queue)]
        #[oxana(key = "static_queue")]
        struct QueueWithKey;

        assert_eq!(QueueWithKey.key().unwrap(), "static_queue");
        assert_eq!(
            QueueWithKey.config().concurrency,
            QueueConcurrency::Fixed(1)
        );

        #[derive(Serialize, oxana::Queue)]
        #[oxana(concurrency = 2)]
        struct QueueWithConcurrency;

        assert_eq!(
            QueueWithConcurrency.key().unwrap(),
            "queue_with_concurrency"
        );
        assert_eq!(
            QueueWithConcurrency.config().concurrency,
            QueueConcurrency::Fixed(2)
        );

        #[derive(Serialize, oxana::Queue)]
        #[oxana(concurrency = Fixed(2))]
        struct QueueWithFixedConcurrency;

        assert_eq!(
            QueueWithFixedConcurrency.config().concurrency,
            QueueConcurrency::Fixed(2)
        );

        #[derive(Serialize, oxana::Queue)]
        #[oxana(concurrency = Dynamic(2))]
        struct QueueWithDynamicConcurrency;

        assert_eq!(
            QueueWithDynamicConcurrency.config().concurrency,
            QueueConcurrency::Dynamic { default: 2 }
        );

        #[derive(Serialize, oxana::Queue)]
        #[oxana(concurrency = 2)]
        #[oxana(throttle(window_ms = 3, limit = 4))]
        struct QueueWithThrottle;

        assert_eq!(QueueWithThrottle.key().unwrap(), "queue_with_throttle");
        assert_eq!(
            QueueWithThrottle.config().concurrency,
            QueueConcurrency::Fixed(2)
        );
        assert_eq!(
            QueueWithThrottle.config().throttle.unwrap().window,
            std::time::Duration::from_millis(3)
        );
        assert_eq!(QueueWithThrottle.config().throttle.unwrap().limit, 4);

        #[derive(Serialize, oxana::Queue)]
        #[oxana(key = "static_queue_key")]
        #[oxana(concurrency = 2)]
        struct QueueWithKeyAndConcurrency;

        assert_eq!(
            QueueWithKeyAndConcurrency.key().unwrap(),
            "static_queue_key"
        );
        assert_eq!(
            QueueWithKeyAndConcurrency.config().concurrency,
            QueueConcurrency::Fixed(2)
        );

        #[derive(Serialize, oxana::Queue)]
        #[oxana(key = "static_queue_key", concurrency = 3)]
        struct QueueWithKeyAndConcurrency1 {}

        assert_eq!(
            QueueWithKeyAndConcurrency1 {}.key().unwrap(),
            "static_queue_key"
        );
        assert_eq!(
            QueueWithKeyAndConcurrency1 {}.config().concurrency,
            QueueConcurrency::Fixed(3)
        );

        #[derive(Serialize, oxana::Queue)]
        #[oxana(
            prefix = "dyn_queue",
            concurrency = 2,
            discovery_interval_ms = 250,
            idle_grace_ms = 1250
        )]
        struct DynQueue {
            i: i32,
        }

        assert_eq!(DynQueue { i: 2 }.key().unwrap(), "dyn_queue#i=2");
        assert_eq!(
            DynQueue::to_config().concurrency,
            QueueConcurrency::Fixed(2)
        );
        let QueueKind::Dynamic {
            discovery_interval, ..
        } = DynQueue::to_config().kind
        else {
            panic!("expected dynamic queue");
        };
        assert_eq!(discovery_interval, Duration::from_millis(250));
        assert_eq!(
            DynQueue::to_config().idle_grace,
            Duration::from_millis(1250)
        );

        #[derive(Serialize, oxana::Queue)]
        #[oxana(prefix = "immediate", idle_grace_ms = 0)]
        struct Immediate(u32);

        assert_eq!(Immediate::to_config().idle_grace, Duration::ZERO);

        #[derive(Serialize, oxana::Queue)]
        #[oxana(key = "runtime_queue", concurrency = Dynamic(4))]
        struct RuntimeQueue;

        assert_eq!(RuntimeQueue.key().unwrap(), "runtime_queue");
        assert_eq!(
            RuntimeQueue.config().concurrency,
            QueueConcurrency::Dynamic { default: 4 }
        );
    }

    #[test]
    fn runtime_config_can_store_state_without_concurrency() {
        let config = QueueRuntimeConfig {
            state: QueueState::Paused,
            ..QueueRuntimeConfig::default()
        };

        assert_eq!(
            serde_json::to_string(&config).unwrap(),
            r#"{"state":"paused"}"#
        );
        assert_eq!(config.concurrency.unwrap_or(4), 4);
        assert_eq!(
            config.with_defaults(QueueRuntimeConfig::new(4)),
            QueueRuntimeConfig {
                concurrency: Some(4),
                state: QueueState::Paused,
            }
        );
    }

    #[test]
    #[should_panic(expected = "idle_grace can only be set on dynamic queues")]
    fn static_queue_rejects_idle_grace() {
        let _config = QueueConfig::as_static("static_queue").idle_grace(Duration::ZERO);
    }

    #[test]
    #[should_panic(expected = "discovery_interval must be greater than zero")]
    fn dynamic_queue_discovery_interval_rejects_zero() {
        let _config = QueueConfig::as_dynamic("tenant").discovery_interval(Duration::ZERO);
    }

    #[test]
    #[should_panic(expected = "discovery_interval can only be set on dynamic queues")]
    fn static_queue_discovery_interval_rejects_configuration() {
        let _config =
            QueueConfig::as_static("static_queue").discovery_interval(Duration::from_millis(250));
    }
}
