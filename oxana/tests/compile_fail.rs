#[test]
fn macro_validation_errors() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/batch_size_requires_timeout.rs");
    t.compile_fail("tests/ui/batch_size_zero.rs");
    t.compile_fail("tests/ui/batch_timeout_requires_size.rs");
    t.compile_fail("tests/ui/cron_replace_conflict.rs");
    t.compile_fail("tests/ui/deadline_conflict.rs");
    t.compile_fail("tests/ui/invalid_job_name.rs");
    t.compile_fail("tests/ui/invalid_queue_group.rs");
    t.compile_fail("tests/ui/invalid_worker_context.rs");
    t.compile_fail("tests/ui/missing_hooks.rs");
    t.compile_fail("tests/ui/retry_delay_units.rs");
    t.compile_fail("tests/ui/static_queue_discovery_interval.rs");
    t.compile_fail("tests/ui/batch_missing_process_batch.rs");
}
