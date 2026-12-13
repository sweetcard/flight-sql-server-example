use super::{
    auth::{AuthConfig, AuthThrottle},
    health::HealthState,
};
use crate::catalog::{coordinator::CatalogCoordinator, publish::*};
use axum::{
    extract::{DefaultBodyLimit, Request, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, RequestExt, Router,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::sync::{Arc, OnceLock};

#[derive(Clone)]
pub struct Admin {
    pub readonly: bool,
    pub auth: Arc<AuthConfig>,
    pub throttle: Arc<AuthThrottle>,
    pub health: HealthState,
    pub coordinator: Arc<OnceLock<Arc<CatalogCoordinator>>>,
}
fn role(h: &HeaderMap, c: &AuthConfig) -> Option<String> {
    let (kind, token) = h.get("authorization")?.to_str().ok()?.split_once(' ')?;
    if kind.eq_ignore_ascii_case("Bearer") {
        return c.validate_token(token).ok().map(|a| a.role);
    }
    if !kind.eq_ignore_ascii_case("Basic") {
        return None;
    }
    let data = String::from_utf8(STANDARD.decode(token).ok()?).ok()?;
    let (u, p) = data.split_once(':')?;
    c.validate_credentials(u, p)
}
fn error(code: &str, status: u16) -> Response {
    (
        StatusCode::from_u16(status).unwrap(),
        Json(json!({"code":code})),
    )
        .into_response()
}
impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        match self{
 Failure::Invalid=>error("INVALID_ARGUMENT",400),Failure::Forbidden=>error("PERMISSION_DENIED",403),
 Failure::Unavailable=>error("CATALOG_UNAVAILABLE",503),Failure::Internal=>error("INTERNAL",500),
 Failure::Dependency=>error("DEPENDENCY_NOT_READY",412),Failure::Referenced=>error("ORPHAN_VIEW_REFERENCED",412),
 Failure::Attempt=>error("ATTEMPT_MISMATCH",412),Failure::Idempotency=>error("IDEMPOTENCY_CONFLICT",409),
 Failure::Conflict{target,expected,generation,actual,current}=>(StatusCode::CONFLICT,Json(json!({"code":"CONFLICT","targetViewName":target,"expectedOldRev":expected,"expectedOldPublishGen":generation,"actualRev":actual,"actualPublishGen":current}))).into_response(),
 Failure::Local(r)=>(StatusCode::INTERNAL_SERVER_ERROR,Json(json!({"code":"COMMITTED_LOCAL_APPLY_FAILED","requestId":r.request_id,"targetViewName":r.target_view_name,"committedRev":r.committed_rev,"publishGen":r.new_publish_gen,"detail":"Check publish receipt and resynchronize replica"}))).into_response()
 }
    }
}
async fn dispatch(State(a): State<Admin>, req: Request) -> std::result::Result<Response, Failure> {
    let Some(subject) = role(req.headers(), &a.auth) else {
        tokio::time::sleep(a.throttle.record_failure_delay()).await;
        return Ok(error("UNAUTHORIZED", 401));
    };
    a.throttle.record_success();
    let path = req.uri().path().to_owned();
    let receipt = path == "/admin/v1/publish-receipt";
    if subject != "admin" || a.auth.admin_password.is_none() || (a.readonly && !receipt) {
        return Err(Failure::Forbidden);
    }
    if !a.health.ready.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(Failure::Unavailable);
    }
    let Some(c) = a.coordinator.get().cloned() else {
        return Ok(error("UNSUPPORTED_RUN_MODE", 412));
    };
    if receipt {
        let Json(q) = req
            .extract::<Json<Lookup>, _>()
            .await
            .map_err(|_| Failure::Invalid)?;
        let receipt = c.receipt(q).await?;
        return Ok(Json(json!({"found":receipt.is_some(),"receipt":receipt})).into_response());
    }
    // Retain the DDL guard through commit and apply even on disconnect.
    let task = if path.ends_with("/publish-view") {
        let Json(p) = req
            .extract::<Json<Publish>, _>()
            .await
            .map_err(|_| Failure::Invalid)?;
        tokio::spawn(c.publish(p))
    } else {
        let Json(p) = req
            .extract::<Json<DropOrphan>, _>()
            .await
            .map_err(|_| Failure::Invalid)?;
        tokio::spawn(c.drop_orphan(p))
    };
    let (r, replay) = task.await.map_err(|_| Failure::Internal)??;
    let value: Value = json!({"requestId":r.request_id,"attemptId":r.attempt_id,"targetViewName":r.target_view_name,"status":r.status,"committedRev":r.committed_rev,"publishGen":r.new_publish_gen,"definitionDigest":r.definition_digest,"manifestDigest":r.manifest_digest,"idempotentReplay":replay});
    Ok(Json(value).into_response())
}
pub fn router(admin: Admin) -> Router {
    Router::new()
        .route("/admin/v1/publish-view", post(dispatch))
        .route("/admin/v1/publish-receipt", post(dispatch))
        .route("/admin/v1/drop-orphan-version-view", post(dispatch))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(admin)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{memory_store::MemoryCatalogStore, CatalogState};
    use crate::engine::Engine as DuckEngine;
    use axum::body::{to_bytes, Body};
    use tower::ServiceExt;

    #[tokio::test]
    async fn wave2_r2_readonly_admin_routes() {
        let health = HealthState::new();
        health.set_ready(true);
        let auth = AuthConfig::new("reader".into(), "read".into(), "k".repeat(32), 60)
            .with_admin_username(Some("operator".into()))
            .with_admin_password("write");
        let coordinator = CatalogCoordinator::new(
            Arc::new(MemoryCatalogStore::new()),
            Arc::new(DuckEngine::open(Default::default()).unwrap()),
            Arc::new(CatalogState::new()),
            "test".into(),
        );
        let app = router(Admin {
            readonly: true,
            auth: Arc::new(auth),
            throttle: Arc::new(AuthThrottle::new()),
            health,
            coordinator: Arc::new(OnceLock::from(Arc::new(coordinator))),
        });
        for (path, status, expected) in [
            ("publish-view", 403, json!({"code":"PERMISSION_DENIED"})),
            (
                "drop-orphan-version-view",
                403,
                json!({"code":"PERMISSION_DENIED"}),
            ),
            (
                "publish-receipt",
                200,
                json!({"found":false,"receipt":null}),
            ),
        ] {
            let req = Request::post(format!("/admin/v1/{path}"))
                .header(
                    "authorization",
                    format!("Basic {}", STANDARD.encode("operator:write")),
                )
                .header("content-type", "application/json")
                .body(Body::from(r#"{"requestId":"check"}"#))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status().as_u16(), status, "{path}");
            let bytes = to_bytes(resp.into_body(), 1024).await.unwrap();
            assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), expected);
        }
    }
}
