#[derive(oxana::QueueGroup)]
struct WithData(u64);

struct MissingMarker;

#[derive(oxana::Queue)]
#[oxana(registry = None, groups(MissingMarker))]
struct Reports;

fn main() {}
