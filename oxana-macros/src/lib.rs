mod job;
mod queue;
mod registry;
mod worker;

use darling::FromDeriveInput;
use heck::ToSnakeCase;
use job::*;
use queue::*;
use registry::*;
use worker::*;

use proc_macro::TokenStream;
use proc_macro_error2::proc_macro_error;
use syn::{DeriveInput, ext::IdentExt, parse_macro_input};

// An inherent method wins over trait methods. If it is missing, make the
// fallback to the generated trait method ambiguous instead of recursive.
fn hook(path: &syn::Path, name: &str) -> proc_macro2::TokenStream {
    let method = &path.segments.last().unwrap().ident;
    if method.unraw() != name {
        return quote::quote!(#path);
    }
    quote::quote!(({
        #[allow(dead_code)]
        trait MissingInherentHook { fn #method() {} }
        impl<T> MissingInherentHook for T {}
        #path
    }))
}

/// Marks a unit struct as a queue group for `only_group` and `except_group`.
/// Names default to `snake_case`. Use `#[oxana(name = "io")]` to pin a deployment name.
#[proc_macro_error]
#[proc_macro_derive(QueueGroup, attributes(oxana))]
pub fn derive_queue_group(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    #[derive(FromDeriveInput)]
    #[darling(attributes(oxana))]
    struct GroupArgs {
        name: Option<syn::LitStr>,
    }

    let name = &input.ident;
    let args = match GroupArgs::from_derive_input(&input) {
        Ok(args) => args,
        Err(error) => return error.write_errors().into(),
    };
    let label = args.name.unwrap_or_else(|| {
        syn::LitStr::new(&name.unraw().to_string().to_snake_case(), name.span())
    });
    let value = label.value();
    if value.is_empty() || value.contains(',') || value.trim() != value {
        proc_macro_error2::abort!(
            label,
            "expected a non-empty group name without commas or surrounding whitespace"
        );
    }
    let (generics, ty, bounds) = input.generics.split_for_impl();
    if !matches!(
        input.data,
        syn::Data::Struct(syn::DataStruct {
            fields: syn::Fields::Unit,
            ..
        })
    ) {
        proc_macro_error2::abort!(name, "QueueGroup requires a unit struct");
    }
    quote::quote! {
        #[automatically_derived]
        impl #generics oxana::QueueGroup for #name #ty #bounds {
            const NAME: &'static str = #label;
        }
    }
    .into()
}

/// Generates impl for `oxana::Queue`.
///
/// Add `#[oxana(groups(Notifications, crate::Io))]` to select this queue
/// through either marker type.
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
/// for worker lookup and as the prefix for unique job IDs. Use
/// `#[oxana(aliases("old::Job", "older.name"))]` to consume older names
/// and check those names for unique job conflicts.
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
/// Use a unit or empty braced struct for a stateless worker. With `context = App`,
/// the macro fills a `ctx: oxana::Ctx<App>` field. Set `ctx = state` to rename
/// the field or `from_context = false` to implement `FromContext` yourself.
///
/// The macro infers `Worker::Job` from the handler. For a batch type alias,
/// specify `job = MailJob` explicitly. Register the worker with `.worker::<MailWorker>()`.
/// Handlers return `Result<T, E>` or an alias. The runtime discards `T`.
/// Set a fixed delay with `retry_delay_secs` or `retry_delay_ms`, or supply
/// a function returning `Duration` via `retry_delay = Self::delay`.
/// Batch workers implement `process_batch` and set `batch_size` and
/// `batch_timeout_ms`. Only `process` takes an optional trailing `&oxana::JobContext`.
/// Batch handlers access each job's context through `BatchItem.ctx`.
///
/// ```ignore
/// struct MailWorker { ctx: oxana::Ctx<App> }
///
/// #[oxana::worker(context = App, max_retries = 3)]
/// impl MailWorker {
///     async fn process(&self, job: MailJob) -> Result<(), oxana::BoxError> {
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
