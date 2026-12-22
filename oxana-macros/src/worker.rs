use darling::{Error, FromMeta, ast::NestedMeta};
use proc_macro_error2::abort;
use proc_macro2::TokenStream;
use quote::quote;
use syn::spanned::Spanned;
use syn::visit_mut::{self, VisitMut};
use syn::{Expr, FnArg, Ident, ImplItem, ItemImpl, Meta, Pat, Path, ReturnType, Type, parse_quote};

#[derive(Debug, FromMeta)]
struct OxanaArgs {
    job: Option<Path>,
    context: Option<Path>,
    ctx: Option<Ident>,
    from_context: Option<bool>,
    error: Option<Path>,
    registry: Option<Path>,
    max_retries: Option<MaxRetries>,
    retry_delay: Option<RetryDelay>,
    timeout_ms: Option<u64>,
    timeout: Option<Path>,
    batch_size: Option<usize>,
    batch_timeout_ms: Option<u64>,
    cron: Option<Cron>,
}

#[derive(Debug)]
enum MaxRetries {
    /// #[max_retries = 3]
    Value(u32),
    /// #[max_retries = mymod::func]
    CustomFunc(Path),
}

#[derive(Debug)]
enum RetryDelay {
    /// #[retry_delay = 3]
    Value(u64),
    /// #[retry_delay = mymod::func]
    CustomFunc(Path),
}

#[derive(Debug, FromMeta)]
struct Cron {
    schedule: String,
    queue: Path,
}

macro_rules! impl_from_meta_for_num_or_path {
    ($ty:ty, $int:ty, $name:literal) => {
        impl FromMeta for $ty {
            fn from_meta(meta: &Meta) -> darling::Result<Self> {
                match meta {
                    Meta::NameValue(nv) => match &nv.value {
                        Expr::Lit(syn::ExprLit {
                            lit: syn::Lit::Int(lit),
                            ..
                        }) => {
                            let value = lit.base10_parse::<$int>()?;
                            Ok(Self::Value(value))
                        }
                        Expr::Path(expr_path) => Ok(Self::CustomFunc(expr_path.path.clone())),
                        other => Err(Error::custom(format!(
                            "Unsupported {} value: {other:?}",
                            $name
                        ))),
                    },
                    _ => Err(Error::custom(format!(
                        "{} must be a name-value attribute",
                        $name
                    ))),
                }
            }
        }
    };
}

impl_from_meta_for_num_or_path!(MaxRetries, u32, "max_retries");
impl_from_meta_for_num_or_path!(RetryDelay, u64, "retry_delay");

pub fn expand_worker(attr: TokenStream, mut input: ItemImpl) -> TokenStream {
    let args = NestedMeta::parse_meta_list(attr)
        .map_err(Error::from)
        .and_then(|items| OxanaArgs::from_list(&items))
        .unwrap_or_else(|e| abort!(e.span(), "{}", e));

    let Type::Path(ty) = &*input.self_ty else {
        abort!(input.self_ty, "expected a worker type");
    };
    let Some(struct_ident) = ty.path.get_ident() else {
        abort!(ty, "expected a simple worker name");
    };
    if input.trait_.is_some() || !input.generics.params.is_empty() {
        abort!(input.impl_token, "expected a non-generic inherent impl");
    }

    let batch_config = expand_batch_config(struct_ident, &args);
    let hook = if batch_config.is_some() {
        "process_batch"
    } else {
        "process"
    };
    let mut handler = None;
    for item in &mut input.items {
        if let ImplItem::Fn(method) = item {
            let name = &method.sig.ident;
            if name == hook {
                handler = Some(method);
            } else if name == "process" || name == "process_batch" {
                abort!(name, "expected `{}` for this worker configuration", hook);
            }
        }
    }
    let method = handler.unwrap_or_else(|| abort!(struct_ident, "missing async fn {}", hook));
    let (param, output, takes_ctx) = box_handler(method);
    let type_args = match &args.job {
        Some(path) => quote!(#path),
        None if batch_config.is_some() => {
            let job = type_argument(&param, "Vec", 0)
                .and_then(|item| type_argument(item, "BatchItem", 0))
                .unwrap_or_else(|| {
                    abort!(
                        param,
                        "expected Vec<BatchItem<Job>> or an explicit job = Job"
                    )
                });
            quote!(#job)
        }
        None => quote!(#param),
    };

    if let Some(field) = &args.ctx
        && (args.context.is_none() || args.from_context == Some(false))
    {
        abort!(
            field,
            "ctx requires context and a generated FromContext impl"
        );
    }
    let from_context_impl = match &args.context {
        _ if args.from_context == Some(false) => quote!(),
        Some(context) => {
            let field = args
                .ctx
                .clone()
                .unwrap_or_else(|| Ident::new("ctx", context.span()));
            quote! {
                impl oxana::FromContext<#context> for #struct_ident {
                    fn from_context(ctx: &oxana::Ctx<#context>) -> Self {
                        Self { #field: ctx.clone() }
                    }
                }
            }
        }
        None => quote! {
            impl<T> oxana::FromContext<T> for #struct_ident {
                fn from_context(_: &oxana::Ctx<T>) -> Self { Self {} }
            }
        },
    };

    let worker_impl = expand_worker_impl(
        struct_ident,
        &type_args,
        &output,
        &args,
        batch_config,
        takes_ctx,
    );
    let registry_impl = expand_registry(struct_ident, &type_args, &args);
    let cron_conflict_validation = args.cron.as_ref().map_or_else(TokenStream::new, |_| {
        quote! {
            const _: () = assert!(
                !<#type_args as oxana::Job>::REPLACES_ON_CONFLICT,
                "cron jobs do not support `on_conflict = Replace`; use `Skip`"
            );
        }
    });

    quote! {
        #input
        #cron_conflict_validation
        #worker_impl
        #from_context_impl
        #registry_impl
    }
}

// The error bound lives outside the method, where Rust cannot elide
// lifetimes in borrowed success types like io::Result<&str>.
struct BindOutputLifetime<'a>(&'a syn::Lifetime);

impl VisitMut for BindOutputLifetime<'_> {
    // Function types have their own elision rules.
    fn visit_type_fn_ptr_mut(&mut self, _: &mut syn::TypeFnPtr) {}
    fn visit_parenthesized_generic_arguments_mut(
        &mut self,
        _: &mut syn::ParenthesizedGenericArguments,
    ) {
    }

    fn visit_type_reference_mut(&mut self, ty: &mut syn::TypeReference) {
        ty.lifetime.get_or_insert_with(|| self.0.clone());
        visit_mut::visit_type_reference_mut(self, ty);
    }

    fn visit_lifetime_mut(&mut self, lifetime: &mut syn::Lifetime) {
        if lifetime.ident == "_" {
            *lifetime = self.0.clone();
        }
    }
}

fn box_handler(method: &mut syn::ImplItemFn) -> (Type, TokenStream, bool) {
    let sig = &mut method.sig;
    if sig.asyncness.take().is_none() {
        abort!(sig.ident, "expected an async handler");
    }
    let ReturnType::Type(_, output) = &sig.output else {
        abort!(sig.ident, "expected a Result return type");
    };
    let mut output = (**output).clone();
    let mut inputs = sig.inputs.iter_mut();
    let Some(FnArg::Receiver(receiver)) = inputs.next() else {
        abort!(sig.ident, "expected &self");
    };
    let syn::ReceiverKind::Reference(_, lifetime, None) = &mut receiver.kind else {
        abort!(receiver, "expected &self");
    };
    let lifetime = lifetime.get_or_insert_with(|| parse_quote!('__oxana_worker));
    if sig.generics.params.is_empty() {
        sig.generics.params.push(parse_quote!(#lifetime));
    } else if sig.generics.params.len() != 1
        || !sig
            .generics
            .lifetimes()
            .any(|p| p.lifetime == *lifetime && p.bounds.is_empty())
    {
        abort!(sig.generics, "only the &self lifetime may be generic");
    }
    BindOutputLifetime(lifetime).visit_type_mut(&mut output);
    let Some(FnArg::Typed(job)) = inputs.next() else {
        abort!(sig.ident, "expected a job argument");
    };
    if matches!(*job.pat, Pat::Wild(_)) {
        *job.pat = parse_quote!(__oxana_job);
    }
    let Pat::Ident(binding) = &mut *job.pat else {
        abort!(job.pat, "expected a job binding such as job or mut job");
    };
    if binding.by_ref.is_some() || binding.subpat.is_some() {
        abort!(binding, "expected an owned job binding");
    }
    let name = &binding.ident;
    let mutable = binding.mutability.take();
    let takes_ctx = if let Some(FnArg::Typed(ctx)) = inputs.next() {
        if sig.ident == "process_batch" {
            abort!(
                ctx,
                "use each BatchItem.ctx instead of a batch-wide JobContext"
            );
        }
        let Type::Reference(reference) = &mut *ctx.ty else {
            abort!(ctx.ty, "expected &JobContext");
        };
        reference.lifetime = Some(lifetime.clone());
        true
    } else {
        false
    };
    if let Some(extra) = inputs.next() {
        abort!(extra, "unexpected worker argument");
    }
    sig.output = parse_quote!(
        -> ::std::pin::Pin<::std::boxed::Box<
            dyn ::std::future::Future<Output = #output> + ::std::marker::Send + #lifetime
        >>
    );
    let body = &method.block.stmts;
    // Force capture of the whole argument, including fields the body never reads.
    method.block = syn::parse_quote_spanned!(sig.ident.span()=> {
        ::std::boxed::Box::pin(async move {
            let #mutable #name = #name;
            // Give the async block the declared return type for coercions
            // such as Ok(&self.string) to Result<&str, _>, including early returns.
            if let ::std::option::Option::Some(result) = ::std::option::Option::<#output>::None {
                return result;
            }
            #(#body)*
        })
    });
    ((*job.ty).clone(), quote!(for<#lifetime> #output), takes_ctx)
}

fn type_argument<'a>(ty: &'a Type, name: &str, index: usize) -> Option<&'a Type> {
    let Type::Path(ty) = ty else { return None };
    let segment = ty.path.segments.last()?;
    if segment.ident != name {
        return None;
    }
    let syn::PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    let syn::GenericArgument::Type(arg) = args.args.get(index)? else {
        return None;
    };
    Some(arg)
}

fn expand_worker_impl(
    struct_ident: &Ident,
    type_args: &TokenStream,
    output: &TokenStream,
    args: &OxanaArgs,
    batch_config: Option<TokenStream>,
    takes_ctx: bool,
) -> TokenStream {
    let max_retries = match &args.max_retries {
        Some(max_retries) => expand_max_retries(max_retries, type_args),
        None => quote!(),
    };

    let retry_delay = match &args.retry_delay {
        Some(retry_delay) => expand_retry_delay(retry_delay, type_args),
        None => quote!(),
    };

    let timeout = match (args.timeout_ms, &args.timeout) {
        (Some(_), Some(_)) => abort!(struct_ident, "use either timeout_ms or timeout"),
        (Some(ms), None) => Some(quote!(Some(::std::time::Duration::from_millis(#ms)))),
        (None, Some(func)) => {
            let func = crate::hook(func, "timeout");
            Some(quote!(#func(self)))
        }
        (None, None) => None,
    }
    .map(|body| {
        quote! {
            fn timeout(&self) -> Option<::std::time::Duration> { #body }
        }
    });

    let cron = match &args.cron {
        Some(cron) => expand_cron(cron),
        None => quote!(),
    };

    let future = quote! {
        impl ::std::future::Future<Output = ::std::result::Result<(), Self::Error>> + ::std::marker::Send
    };
    let process = if batch_config.is_some() {
        quote! {
            fn run_batch(&self, jobs: Vec<oxana::BatchItem<#type_args>>) -> #future {
                oxana::discard_ok::<Self::Error, _>(Self::process_batch(self, jobs))
            }
        }
    } else {
        let ctx = takes_ctx.then(|| quote!(, ctx));
        quote! {
            fn process<'a>(&'a self, job: #type_args, ctx: &'a oxana::JobContext) -> #future {
                oxana::discard_ok::<Self::Error, _>(Self::process(self, job #ctx))
            }
        }
    };

    // Constrain the error separately so a public worker never exposes
    // the handler's private success type in its associated type.
    let (generics, bounds, error) = match &args.error {
        Some(error) => (quote!(), quote!(), quote!(#error)),
        None => (
            quote!(<__OxanaError>),
            quote!(where
                #output: oxana::HandlerOutput<Error = __OxanaError>,
                __OxanaError: oxana::IntoWorkerError + ::std::marker::Send + ::std::marker::Sync + 'static
            ),
            quote!(__OxanaError),
        ),
    };
    quote! {
        impl #generics oxana::Worker<#type_args> for #struct_ident #bounds {
            type Error = #error;

            #process

            #max_retries

            #retry_delay

            #timeout

            #cron

            #batch_config
        }
    }
}

fn expand_registry(struct_ident: &Ident, type_args: &TokenStream, args: &OxanaArgs) -> TokenStream {
    let component_registry = match &args.registry {
        Some(registry) => quote!(#registry),
        None => quote!(ComponentRegistry),
    };

    if cfg!(feature = "registry") && component_registry.to_string() != "None" {
        quote! {
            oxana::register_component! {
                #component_registry(oxana::ComponentRegistry {
                    module_path: module_path!(),
                    type_name: stringify!(#struct_ident),
                    definition: || {
                        oxana::ComponentDefinition::WorkerRegistration(
                            |runtime| runtime.worker::<#struct_ident, #type_args>()
                        )
                    }
                })
            }
        }
    } else {
        quote!()
    }
}

fn expand_max_retries(max_retries: &MaxRetries, type_args: &TokenStream) -> TokenStream {
    match max_retries {
        MaxRetries::Value(value) => {
            quote! {
                fn max_retries(&self, _job: &#type_args) -> u32 {
                    #value
                }
            }
        }
        MaxRetries::CustomFunc(func) => {
            let func = crate::hook(func, "max_retries");
            quote! {
                fn max_retries(&self, job: &#type_args) -> u32 {
                    #func(self, job)
                }
            }
        }
    }
}

fn expand_retry_delay(retry_delay: &RetryDelay, type_args: &TokenStream) -> TokenStream {
    match retry_delay {
        RetryDelay::Value(value) => {
            quote! {
                fn retry_delay(&self, _job: &#type_args, _retries: u32) -> u64 {
                    #value
                }
            }
        }
        RetryDelay::CustomFunc(func) => {
            let func = crate::hook(func, "retry_delay");
            quote! {
                fn retry_delay(&self, job: &#type_args, retries: u32) -> u64 {
                    #func(self, job, retries)
                }
            }
        }
    }
}

fn expand_batch_config(struct_ident: &Ident, args: &OxanaArgs) -> Option<TokenStream> {
    match (args.batch_size, args.batch_timeout_ms) {
        (Some(size), Some(timeout_ms)) => {
            if size == 0 {
                abort!(struct_ident, "batch_size must be greater than zero");
            }

            Some(quote! {
                fn batch_config() -> Option<oxana::WorkerBatchConfig>
                where
                    Self: Sized,
                {
                    Some(oxana::WorkerBatchConfig::new(
                        #size,
                        std::time::Duration::from_millis(#timeout_ms),
                    ))
                }
            })
        }
        (None, None) => None,
        (Some(_), None) => abort!(struct_ident, "batch_size requires batch_timeout_ms"),
        (None, Some(_)) => abort!(struct_ident, "batch_timeout_ms requires batch_size"),
    }
}

fn expand_cron(cron: &Cron) -> TokenStream {
    let cron_schedule = &cron.schedule;
    let queue = &cron.queue;

    quote! {
        fn cron_schedule() -> Option<String>
        where
            Self: Sized,
        {
            Some(#cron_schedule.to_string())
        }

        fn cron_queue_config() -> Option<oxana::QueueConfig>
        where
            Self: Sized,
        {
            use oxana::Queue;
            Some(#queue::to_config())
        }
    }
}
