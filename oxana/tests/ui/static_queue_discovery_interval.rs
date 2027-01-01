use serde::Serialize;

#[derive(Serialize, oxana::Queue)]
#[oxana(key = "static_queue", discovery_interval_ms = 250)]
struct StaticQueue;

#[derive(Serialize, oxana::Queue)]
#[oxana(key = "static_queue", idle_grace_ms = 0)]
struct StaticGrace;

fn main() {}
