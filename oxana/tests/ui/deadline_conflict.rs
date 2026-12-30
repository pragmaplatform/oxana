#[derive(serde::Serialize, oxana::Job)]
#[oxana(expires_after_ms = 300_000, deadline = Self::deadline)]
struct Both;

fn main() {}
