//! Embedded Web Graph Explorer UI (`GET /`).

use axum::http::{HeaderValue, header};
use axum::response::IntoResponse;

const EXPLORER_HTML: &str = include_str!("../explorer.html");

const EXPLORER_CSP: &str = concat!(
    "default-src 'none'; ",
    "script-src 'unsafe-inline'; ",
    "style-src 'unsafe-inline'; ",
    "img-src 'self' data: blob:; ",
    "connect-src 'self'; ",
    "frame-ancestors 'none'; ",
    "base-uri 'none'; ",
    "object-src 'none'; ",
    "form-action 'none'",
);

pub(super) async fn explorer_ui() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, HeaderValue::from_static("text/html; charset=utf-8")),
            (header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(EXPLORER_CSP)),
            (header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff")),
            (header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY")),
            (header::REFERRER_POLICY, HeaderValue::from_static("no-referrer")),
        ],
        EXPLORER_HTML,
    )
}
