use super::*;
use serde_json::json;

fn vars<const N: usize>(items: [(&str, &str); N]) -> [(OsString, OsString); N] {
    items.map(|(key, value)| (key.into(), value.into()))
}

#[test]
fn all_runtime_fields_round_trip_between_env_and_serde() {
    let vars = vars([
        ("APP_RUNTIME_ONLY_GROUPS", " io, fast,io "),
        ("APP_RUNTIME_EXCEPT_GROUPS", "slow"),
        ("APP_RUNTIME_ONLY_QUEUES", "inbox"),
        ("APP_RUNTIME_EXCEPT_QUEUES", "digest"),
        ("APP_RUNTIME_PREFETCH_LIMIT", "8"),
        ("APP_RUNTIME_REDIS_FAILURE_TOLERANCE", "0"),
        ("APP_RUNTIME_SHUTDOWN_TIMEOUT", "unlimited"),
        ("APP_RUNTIME_IDLE_POLL_INTERVAL", "1us"),
        ("APP_RUNTIME_DYNAMIC_QUEUE_IDLE_GRACE", "0s"),
        ("APP_RUNTIME_THROTTLED_QUEUE_FALLBACK_WAIT", "1ms"),
        ("APP_RUNTIME_RETRY_POLL_INTERVAL", "2ms"),
        ("APP_RUNTIME_SCHEDULE_POLL_INTERVAL", "3ms"),
        ("APP_RUNTIME_HEARTBEAT_INTERVAL", "500ms"),
        ("APP_RUNTIME_DEAD_PROCESS_THRESHOLD", "5s"),
        ("APP_RUNTIME_RESURRECT_SCAN_INTERVAL", "2s"),
        ("APP_RUNTIME_REDIS_ERROR_BACKOFF", "1s"),
        ("APP_RUNTIME_CRON_INITIAL_OFFSET", "0s"),
        ("APP_RUNTIME_CRON_LOOKAHEAD", "30s"),
        ("APP_RUNTIME_CRON_TICK_INTERVAL", "1s"),
    ]);
    let count = vars.len();
    let config = RuntimeConfig::read("APP_", vars).unwrap();
    let data = serde_json::to_value(&config).unwrap();
    assert_eq!(data.as_object().unwrap().len(), count);
    assert!(data.as_object().unwrap().values().all(|v| !v.is_null()));
    assert_eq!(data.get("only_groups").unwrap(), &json!(["io", "fast"]));
    assert_eq!(data.get("shutdown_timeout").unwrap(), "unlimited");
    assert_eq!(config.idle_poll_interval, Some(Duration::from_micros(1)));
    assert_eq!(config.dynamic_queue_idle_grace, Some(Duration::ZERO));
    assert_eq!(config.cron_initial_offset, Some(Duration::ZERO));
    assert_eq!(
        serde_json::from_value::<RuntimeConfig>(data).unwrap(),
        config
    );
}

#[test]
fn storage_limits_and_timeouts_round_trip() {
    let config = StorageConfig::read(
        "OXANA_",
        vars([
            ("OXANA_STORAGE_NAMESPACE", "billing"),
            ("OXANA_STORAGE_MAX_POOL_SIZE", "40"),
            ("OXANA_STORAGE_POOL_TIMEOUT", "900ms"),
            ("OXANA_STORAGE_REDIS_RESPONSE_TIMEOUT", "2m"),
            ("OXANA_STORAGE_DEAD_JOB_LIMIT", "123"),
        ]),
    )
    .unwrap();
    let data = serde_json::to_value(&config).unwrap();
    assert_eq!(
        data,
        json!({
            "namespace":"billing", "max_pool_size":40, "pool_timeout":"900ms",
            "redis_response_timeout":"2m", "dead_job_limit":123
        })
    );
    assert_eq!(
        serde_json::from_value::<StorageConfig>(data).unwrap(),
        config
    );
    let unlimited = StorageConfig::read(
        "OXANA_",
        vars([("OXANA_STORAGE_DEAD_JOB_LIMIT", "unlimited")]),
    )
    .unwrap();
    assert_eq!(unlimited.dead_job_limit, Some(Limit::Unlimited));
    let data = serde_json::to_value(&unlimited).unwrap();
    assert_eq!(data.get("dead_job_limit").unwrap(), "unlimited");
    assert_eq!(
        serde_json::from_value::<StorageConfig>(data).unwrap(),
        unlimited
    );
    assert_eq!(
        serde_json::from_str::<StorageConfig>("{}").unwrap(),
        StorageConfig::default()
    );
}

#[test]
fn prefixes_are_isolated_and_service_links_are_ignored() {
    let items = vars([
        ("OXANA_RUNTIME_ONLY_GROUPS", "ignored"),
        ("APP_RUNTIME_ONLY_GROUPS", "selected"),
        ("APP_STORAGE_NAMESPACE", "app"),
        ("APP_RUNTIME_SERVICE_HOST", "127.0.0.1"),
        ("APP_RUNTIME_SERVICE_PORT_HTTP", "8000"),
        ("APP_RUNTIME_PORT_8000_TCP_ADDR", "127.0.0.1"),
        ("APP_RUNTIME_API_SERVICE_HOST", "127.0.0.1"),
        ("APP_RUNTIME_API_SERVICE_PORT", "8000"),
        ("APP_RUNTIME_API_SERVICE_PORT_HTTP", "8000"),
        ("APP_RUNTIME_API_PORT", "tcp://127.0.0.1:8000"),
        ("APP_RUNTIME_API_PORT_8000_TCP", "tcp://127.0.0.1:8000"),
        ("APP_RUNTIME_API_PORT_8000_TCP_ADDR", "127.0.0.1"),
        ("APP_RUNTIME_API_PORT_8000_TCP_PORT", "8000"),
        ("APP_RUNTIME_API_PORT_8000_TCP_PROTO", "tcp"),
        ("APP_STORAGE_REDIS_SERVICE_HOST", "127.0.0.1"),
        ("APP_STORAGE_REDIS_PORT", "tcp://127.0.0.1:6379"),
    ]);
    assert_eq!(
        RuntimeConfig::read("APP_", items.clone())
            .unwrap()
            .only_groups
            .unwrap(),
        ["selected"]
    );
    assert_eq!(
        StorageConfig::read("APP_", items)
            .unwrap()
            .namespace
            .as_deref(),
        Some("app")
    );
    for prefix in ["", "_", "APP"] {
        assert!(RuntimeConfig::read(prefix, []).is_err());
    }
}

#[test]
fn reject_malformed_settings_without_echoing_values() {
    for (field, value) in [
        ("ONLY_GROUP", "secret"),
        ("API_PORT", "8000"),
        ("PORT_8000_TCP_UNKNOWN", "secret"),
        ("ONLY_GROUPS", ""),
        ("EXCEPT_GROUPS", "a, ,b"),
        ("ONLY_QUEUES", "a,"),
        ("EXCEPT_QUEUES", " "),
        ("PREFETCH_LIMIT", "0"),
        ("PREFETCH_LIMIT", "33"),
        ("IDLE_POLL_INTERVAL", "0ms"),
        ("REDIS_FAILURE_TOLERANCE", "-1"),
        ("SHUTDOWN_TIMEOUT", "0"),
        ("SCHEDULE_POLL_INTERVAL", "secret"),
        ("CRON_TICK_INTERVAL", "0s"),
    ] {
        let key = format!("OXANA_RUNTIME_{field}");
        let err = RuntimeConfig::read("OXANA_", vars([(&key, value)]))
            .unwrap_err()
            .to_string();
        assert!(err.contains(&key) && !err.contains("secret"), "{err}");
    }
    for (field, value) in [
        ("NAMESPACE", " "),
        ("MAX_POOL_SIZE", "0"),
        ("MAX_POOL_SIZE", "65536"),
        ("MAX_POOL_SIZE", "1000000000000"),
        ("DEAD_JOB_LIMIT", "0"),
        ("POOL_TIMEOUT", "0s"),
        ("REDIS_RESPONSE_TIMEOUT", "0s"),
        ("REDIS_URL", "redis://secret@localhost"),
        ("POOL_TIMEOUT", "secret"),
    ] {
        let key = format!("APP_STORAGE_{field}");
        let err = StorageConfig::read("APP_", vars([(&key, value)]))
            .unwrap_err()
            .to_string();
        assert!(err.contains(&key) && !err.contains("secret"), "{err}");
    }
    for size in [1, 65_535, 65_536, usize::MAX] {
        let config = StorageConfig {
            max_pool_size: Some(size),
            ..Default::default()
        };
        assert_eq!(
            crate::Storage::builder().with_config(config).is_ok(),
            size <= 65_535
        );
    }
    for data in [
        json!({"only_group":["foo"]}),
        json!({"shutdown_timeout":20}),
        json!({"heartbeat_interval":"500"}),
    ] {
        assert!(serde_json::from_value::<RuntimeConfig>(data).is_err());
    }
    assert!(serde_json::from_str::<StorageConfig>(r#"{"dead_job_limit":0}"#).is_err());
}

#[cfg(unix)]
#[test]
fn unicode_errors_are_scoped_and_redacted() {
    use std::os::unix::ffi::OsStringExt;
    let invalid = OsString::from_vec(b"secret\xff".to_vec());
    let mut key = OsString::from("APP_RUNTIME_");
    key.push(&invalid);
    for pair in [
        (key, "ignored".into()),
        ("APP_RUNTIME_ONLY_GROUPS".into(), invalid.clone()),
    ] {
        let error = RuntimeConfig::read("APP_", [pair]).unwrap_err().to_string();
        assert!(!error.contains("secret"));
    }
    assert_eq!(
        RuntimeConfig::read("APP_", [(invalid.clone(), invalid)]).unwrap(),
        RuntimeConfig::default()
    );
}
