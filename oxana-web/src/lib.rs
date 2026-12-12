mod error;
mod filters;
mod handlers;
mod pagination;
mod templates;

use axum::{
    Router,
    extract::Extension,
    http::header::{CACHE_CONTROL, CONTENT_TYPE},
    routing::{get, post},
};

const JOBS_PER_PAGE: usize = 50;

#[derive(Clone)]
pub struct OxanaWebState {
    pub storage: oxana::Storage,
    pub catalog: oxana::Catalog,
    pub base_path: String,
}

impl OxanaWebState {
    pub fn new(storage: oxana::Storage, catalog: oxana::Catalog, base_path: String) -> Self {
        Self {
            storage,
            catalog,
            base_path,
        }
    }
}

pub fn router(state: OxanaWebState) -> Router {
    Router::new()
        .merge(assets())
        .route("/", get(handlers::dashboard))
        .route("/busy", get(handlers::busy))
        .route("/queues", get(handlers::queues_list))
        .route("/metrics", get(handlers::metrics))
        .route("/metrics/job", get(handlers::metric_detail))
        .route("/cron", get(handlers::cron_jobs))
        .route("/cron/enqueue", post(handlers::enqueue_cron_job))
        .route("/on-demand", get(handlers::on_demand_jobs))
        .route("/on-demand/enqueue", post(handlers::enqueue_on_demand_job))
        .route("/scheduled", get(handlers::scheduled_jobs))
        .route("/dead", get(handlers::dead_jobs))
        .route("/dead/revive_all", post(handlers::revive_all_dead))
        .route("/dead/wipe", post(handlers::wipe_dead))
        .route("/retries", get(handlers::retry_jobs))
        .route("/retries/retry_all_now", post(handlers::retry_all_now))
        .route("/jobs/{*job_id}", get(handlers::job_detail))
        .route("/queues/{queue_key}", get(handlers::queue_detail))
        .route("/enqueue", post(handlers::enqueue_job))
        .route("/queues/{queue_key}/pause", post(handlers::pause_queue))
        .route("/queues/{queue_key}/unpause", post(handlers::unpause_queue))
        .route(
            "/queues/{queue_key}/concurrency",
            post(handlers::set_queue_concurrency),
        )
        .route("/queues/{queue_key}/wipe", post(handlers::wipe_queue))
        .route(
            "/queues/{queue_key}/jobs/{job_id}/delete",
            post(handlers::delete_job),
        )
        .layer(Extension(state))
}

fn assets() -> Router {
    fn asset(content_type: &'static str, bytes: &'static [u8]) -> axum::routing::MethodRouter {
        get(move || async move {
            (
                [
                    (CONTENT_TYPE, content_type),
                    (CACHE_CONTROL, "private, max-age=3600"),
                ],
                bytes,
            )
        })
    }

    // Keep the font license with the embedded fonts in host binaries, too.
    const STYLES: &str = concat!(
        include_str!("../assets/dashboard.css"),
        "/*\n",
        include_str!("../assets/OFL.txt"),
        "*/"
    );

    Router::new()
        .route(
            "/assets/logo-light.svg",
            asset("image/svg+xml", include_bytes!("../assets/logo-light.svg")),
        )
        .route(
            "/assets/logo-dark.svg",
            asset("image/svg+xml", include_bytes!("../assets/logo-dark.svg")),
        )
        .route(
            "/assets/dashboard.css",
            asset("text/css", STYLES.as_bytes()),
        )
        .route(
            "/assets/charts.js",
            asset("text/javascript", include_bytes!("../assets/charts.js")),
        )
        .route(
            "/assets/inter.woff2",
            asset("font/woff2", include_bytes!("../assets/inter.woff2")),
        )
        .route(
            "/assets/jetbrains-mono.woff2",
            asset(
                "font/woff2",
                include_bytes!("../assets/jetbrains-mono.woff2"),
            ),
        )
}

#[cfg(test)]
mod tests {
    use axum::{
        Router,
        body::{Body, to_bytes},
        extract::Path,
        http::{Request, StatusCode},
        routing::get,
    };
    use tower::ServiceExt;

    #[tokio::test]
    async fn dashboard_assets_are_served_under_the_mount_path() {
        for mount in ["/", "", "/oxana", "/admin/jobs/"] {
            let app = if mount.is_empty() || mount == "/" {
                super::assets()
            } else {
                Router::new().nest(mount, super::assets())
            };
            check_assets(app, mount.trim_end_matches('/')).await;
        }
    }

    async fn check_assets(app: Router, prefix: &str) {
        for (file, mime) in [
            ("logo-light.svg", "image/svg+xml"),
            ("logo-dark.svg", "image/svg+xml"),
            ("dashboard.css", "text/css"),
            ("charts.js", "text/javascript"),
            ("inter.woff2", "font/woff2"),
            ("jetbrains-mono.woff2", "font/woff2"),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::get(format!("{prefix}/assets/{file}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["content-type"], mime);
            assert_eq!(response.headers()["cache-control"], "private, max-age=3600");
            let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            assert!(!bytes.is_empty());
        }
    }

    #[tokio::test]
    async fn job_detail_route_captures_slash_job_ids() {
        let app = Router::new().route(
            "/jobs/{*job_id}",
            get(|Path(job_id): Path<String>| async move { job_id }),
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/jobs/crate%3A%3AWorker%2Ftype-123")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"crate::Worker/type-123");
    }

    #[tokio::test]
    async fn delete_job_route_captures_strictly_encoded_slash_job_ids() {
        let app = Router::new().route(
            "/queues/{queue_key}/jobs/{job_id}/delete",
            get(
                |Path((queue_key, job_id)): Path<(String, String)>| async move {
                    format!("{queue_key}:{job_id}")
                },
            ),
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/queues/default/jobs/crate%3A%3AWorker%2Ftype-123/delete")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"default:crate::Worker/type-123");
    }
}
