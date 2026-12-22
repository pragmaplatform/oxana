use oxana::{RuntimeConfig, Storage, StorageConfig};
use std::process::Command;

#[test]
fn explicit_environment_loading() {
    // Set the environment only for a fresh process, never for parallel tests.
    if std::env::var_os("RUN_OXANA_CONFIG_CHILD").is_none() {
        let result = Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env("RUN_OXANA_CONFIG_CHILD", "1")
            .env("REDIS_URL", "redis://127.0.0.1/")
            .env("OXANA_STORAGE_NAMESPACE", "default_env")
            .env("OXANA_RUNTIME_ONLY_GROUPS", "missing")
            .env("BILLING_STORAGE_NAMESPACE", "billing")
            .env("BILLING_RUNTIME_ONLY_GROUPS", "billing")
            .arg("--exact")
            .arg("explicit_environment_loading")
            .status()
            .unwrap();
        assert!(result.success());
        return;
    }
    let plain = Storage::from_env().unwrap();
    assert_eq!(
        plain.namespace(),
        Storage::builder().build_from_env().unwrap().namespace()
    );
    assert_ne!(plain.namespace(), "default_env");
    let storage = Storage::builder()
        .with_env()
        .unwrap()
        .build_from_env()
        .unwrap();
    assert_eq!(storage.namespace(), "default_env");
    assert_eq!(
        StorageConfig::from_env_prefix("BILLING_")
            .unwrap()
            .namespace
            .as_deref(),
        Some("billing")
    );
    assert_eq!(
        RuntimeConfig::from_env().unwrap().only_groups.unwrap(),
        ["missing"]
    );
    assert_eq!(
        Storage::builder()
            .with_env_prefix("BILLING_")
            .unwrap()
            .build_from_env()
            .unwrap()
            .namespace(),
        "billing"
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let err = runtime
        .block_on(storage.runtime(()).with_env().unwrap().run())
        .err()
        .unwrap();
    assert!(err.to_string().contains("unknown group"));
    let err = runtime
        .block_on(
            storage
                .runtime(())
                .with_env_prefix("BILLING_")
                .unwrap()
                .run(),
        )
        .err()
        .unwrap();
    assert!(err.to_string().contains("unknown group"));
}
