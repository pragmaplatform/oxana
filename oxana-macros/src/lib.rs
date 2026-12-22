mod job;
mod queue;
mod registry;
mod worker;

use job::*;
use queue::*;
use registry::*;
use worker::*;

use proc_macro::TokenStream;
use proc_macro_error2::proc_macro_error;
use syn::{DeriveInput, parse_macro_input};

/// Generates impl for `oxana::Queue`.
///
/// Example usage:
/// ```ignore
/// #[derive(Serialize, oxana::Queue)]
/// #[oxana(key = "my_queue")]
/// #[oxana(concurrency = 2)]
/// #[oxana(throttle(window_ms = 3, limit = 4))]
/// pub struct MyQueue;
/// ```
#[proc_macro_error]
#[proc_macro_derive(Queue, attributes(oxana))]
pub fn derive_queue(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);

    expand_derive_queue(input).into()
}

/// Generates impl for `oxana::Job`.
///
/// Use `#[oxana(name = "send_email")]` to override the Rust type name used
/// for worker lookup and as the prefix for unique job IDs.
///
/// Example usage:
/// ```ignore
/// #[derive(Serialize, oxana::Job)]
/// #[oxana(on_conflict = Replace)]
/// #[oxana(unique_id = "foo_{id}")]
/// #[oxana(resume = false)]
/// #[oxana(throttle_cost = Self::throttle_cost)]
/// struct TestJob {
///     id: i32,
///     cost: u64,
/// }
///
/// impl TestJob {
///     fn throttle_cost(&self) -> Option<u64> {
///         Some(self.cost)
///     }
/// }
/// ```
#[proc_macro_error]
#[proc_macro_derive(Job, attributes(oxana))]
pub fn derive_job(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);

    expand_derive_job(input).into()
}

/// Implements `Worker` and `FromContext` and boxes the handler's future.
///
/// Use a unit struct for a stateless worker or a `ctx: oxana::Context<App>`
/// field with `context = App`. Batch workers implement `process_batch` and
/// specify both `batch_size` and `batch_timeout_ms`.
///
/// ```ignore
/// struct MailWorker { ctx: oxana::Context<App> }
///
/// #[oxana::worker(context = App, max_retries = 3)]
/// impl MailWorker {
///     async fn process(&self, job: MailJob, ctx: &oxana::JobContext) -> Result<(), oxana::BoxError> {
///         self.ctx.send(job).await
///     }
/// }
/// ```
#[proc_macro_error]
#[proc_macro_attribute]
pub fn worker(args: TokenStream, input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as syn::ItemImpl);
    expand_worker(args.into(), input).into()
}

/// Helper to define a component registry.
#[proc_macro_error]
#[proc_macro_derive(Registry, attributes(oxana))]
pub fn derive_registry(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);

    expand_derive_registry(input).into()
}
