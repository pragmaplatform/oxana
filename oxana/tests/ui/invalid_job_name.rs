#[derive(serde::Serialize, oxana::Job)]
#[oxana(name = "")]
struct Empty;

#[derive(serde::Serialize, oxana::Job)]
#[oxana(name = " \t")]
struct Whitespace;

#[derive(serde::Serialize, oxana::Job)]
#[oxana(name = 42)]
struct NonString;

#[derive(serde::Serialize, oxana::Job)]
#[oxana(name)]
struct MissingValue;

fn main() {}
