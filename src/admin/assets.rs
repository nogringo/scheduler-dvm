use axum::body::Body;
use axum::extract::Path;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use rust_embed::RustEmbed;

/// The SvelteKit build. In debug builds rust-embed reads it from disk at runtime.
#[derive(RustEmbed)]
#[folder = "admin/build/"]
#[allow_missing = true]
struct Assets;

const NOT_BUILT: &str = "The admin app is not built. Run `npm install && npm run build` in admin/, then rebuild the DVM.";

fn file(path: &str) -> Option<Response> {
    let asset = Assets::get(path)?;
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    // SvelteKit fingerprints everything under _app/immutable.
    let cache = if path.starts_with("_app/immutable/") { "public, max-age=31536000, immutable" } else { "no-cache" };
    Some(
        Response::builder()
            .header(header::CONTENT_TYPE, mime.as_ref())
            .header(header::CACHE_CONTROL, cache)
            .header("x-content-type-options", "nosniff")
            .header("x-frame-options", "DENY")
            .body(Body::from(asset.data.into_owned()))
            .unwrap(),
    )
}

fn index() -> Response {
    file("index.html").unwrap_or_else(|| (StatusCode::SERVICE_UNAVAILABLE, NOT_BUILT).into_response())
}

pub async fn admin_index() -> Response {
    index()
}

/// Unknown paths get the app shell, so client-side routes survive a reload.
pub async fn admin_asset(Path(path): Path<String>) -> Response {
    file(&path).unwrap_or_else(index)
}
