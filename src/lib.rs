pub mod api;
pub mod config;
pub mod forwarder;
pub mod server;
pub mod store;
pub mod worker;

use std::{sync::Arc, time::Duration};

use anyhow::Result;
use axum::{
    Json, Router,
    body::{Body, Bytes, HttpBody},
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{Html, IntoResponse, Response},
    routing::{any, get},
};
use bytes::BytesMut;
use tokio::{net::TcpListener, sync::Notify};
use tracing::{debug, error, info, warn};

use crate::{
    config::Config,
    forwarder::Forwarder,
    store::{NewEvent, Store, encode_headers},
    worker::{Backoff, Worker},
};

/// 웹훅을 받는 경로 앞부분. `/h/{slug}` 또는 `/h/{slug}/하위/경로`
const INGEST_PREFIX: &str = "/h/";

/// 웹훅 본문을 받다가 이 시간 동안 데이터가 하나도 오지 않으면 끊는다.
const BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub wake_worker: Arc<Notify>,
    pub admin_token: Arc<str>,
    /// 받을 수 있는 웹훅 본문의 최대 크기
    pub max_body_bytes: usize,
}

/// 서버와 백그라운드 작업을 띄운다. `shutdown`이 끝나면 서버도 종료된다.
pub async fn run(
    config: Config,
    store: Store,
    listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let admin_token = match config.admin_token.clone() {
        Some(t) => t,
        None => {
            let t = random_hex(16);
            warn!("ADMIN_TOKEN not set, generated a temporary token (changes on restart): {t}");
            t
        }
    };

    let wake_worker = Arc::new(Notify::new());
    let worker = Worker {
        store: store.clone(),
        forwarder: Forwarder::new(config.request_timeout)?,
        backoff: Backoff {
            min: config.min_backoff,
            max: config.max_backoff,
        },
        lease: config.request_timeout + std::time::Duration::from_secs(30),
        concurrency: config.max_concurrency,
        wake: wake_worker.clone(),
    };
    let worker_task = tokio::spawn(worker.run());
    let prune_task = tokio::spawn(worker::prune_loop(store.clone(), config.retention));

    let state = AppState {
        store: store.clone(),
        wake_worker,
        admin_token: admin_token.into(),
        max_body_bytes: config.max_body_bytes,
    };
    let app = Router::new()
        .route("/", get(panel))
        .route("/logo.svg", get(logo))
        .route("/healthz", get(healthz))
        .route("/h/{slug}", any(ingest))
        .route("/h/{slug}/{*rest}", any(ingest))
        .route(
            "/d/{token}/alive",
            get(destination_alive).post(destination_alive),
        )
        .nest("/api", api::router(state.clone()))
        .layer(DefaultBodyLimit::max(config.max_body_bytes))
        .with_state(state);

    info!(
        "listening on {} (panel: /, webhooks: /h/{{slug}}, recovery notice: /d/{{token}}/alive)",
        listener.local_addr()?
    );
    server::serve(listener, app, server::Timeouts::default(), shutdown).await;
    worker_task.abort();
    prune_task.abort();
    // 이미 줄 서 있는 DB 작업(받은 웹훅 저장 등)을 마치고 연결을 깔끔하게 닫는다.
    store.close().await;
    Ok(())
}

async fn panel() -> Html<&'static str> {
    Html(include_str!("panel.html"))
}

async fn logo() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "image/svg+xml"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        include_str!("logo.svg"),
    )
}

/// 헬스체크. 인증 없이 열려 있고, DB가 응답하면 200, 아니면 503을 돌려준다.
async fn healthz(State(state): State<AppState>) -> Response {
    match state.store.ping().await {
        Ok(()) => (StatusCode::OK, "ok").into_response(),
        Err(e) => {
            error!("health check failed: {e:#}");
            (StatusCode::SERVICE_UNAVAILABLE, "db unavailable").into_response()
        }
    }
}

/// 웹훅을 받아 디스크에 저장하고 목적지마다 전달 작업을 만든다.
/// 실제 전달은 워커가 바로 이어서 하고, 실패하면 성공할 때까지 다시 보낸다.
async fn ingest(
    State(state): State<AppState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let rest = uri.path().strip_prefix(INGEST_PREFIX).unwrap_or_default();
    let (slug, sub_path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    let path_and_query = match uri.query() {
        Some(q) => format!("{sub_path}?{q}"),
        None => sub_path.to_string(),
    };

    let body = match read_body(body, &headers, state.max_body_bytes, BODY_IDLE_TIMEOUT).await {
        Ok(body) => body,
        Err(rejection) => return rejection.into_response(),
    };
    let event = NewEvent {
        method: method.to_string(),
        path_and_query,
        headers: encode_headers(&headers),
        body,
    };

    // 엔드포인트를 찾는 것과 저장하는 것을 DB 작업 하나로 한다.
    match state.store.ingest(slug.to_string(), event).await {
        Ok(Some((event_id, destinations))) => {
            state.wake_worker.notify_one();
            (
                StatusCode::ACCEPTED,
                Json(serde_json::json!({ "event_id": event_id, "destinations": destinations })),
            )
                .into_response()
        }
        Ok(None) => (StatusCode::NOT_FOUND, "unknown endpoint").into_response(),
        Err(e) => {
            // 저장조차 못 했으면 보낸 쪽이 다시 보낼 수 있도록 에러를 돌려준다.
            error!("failed to store webhook: {e:#}");
            (StatusCode::SERVICE_UNAVAILABLE, "failed to buffer webhook").into_response()
        }
    }
}

/// 본문을 버퍼 하나에 받는다. Content-Length를 알면 그만큼 미리 잡아서, 조각을 모은 뒤 다시 이어 붙이는
/// 복사(본문 크기만큼의 메모리가 한 번 더 필요하다) 없이 받는다.
/// 한도를 넘는다고 밝힌 요청은 받기 전에 거절하고, 데이터가 오다가 멈추면 끊는다.
async fn read_body(
    mut body: Body,
    headers: &HeaderMap,
    limit: usize,
    idle_timeout: Duration,
) -> Result<Bytes, (StatusCode, &'static str)> {
    const TOO_LARGE: (StatusCode, &str) = (StatusCode::PAYLOAD_TOO_LARGE, "body too large");
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok());
    if declared.is_some_and(|n| n > limit) {
        return Err(TOO_LARGE);
    }

    let mut buf = BytesMut::with_capacity(declared.unwrap_or(0));
    loop {
        let frame = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx));
        let frame = match tokio::time::timeout(idle_timeout, frame).await {
            Err(_) => {
                return Err((StatusCode::REQUEST_TIMEOUT, "timed out reading body"));
            }
            Ok(None) => break,
            Ok(Some(Err(e))) => {
                debug!("failed to read webhook body: {e}");
                return Err((StatusCode::BAD_REQUEST, "failed to read body"));
            }
            Ok(Some(Ok(frame))) => frame,
        };
        if let Ok(data) = frame.into_data() {
            if buf.len() + data.len() > limit {
                return Err(TOO_LARGE);
            }
            buf.extend_from_slice(&data);
        }
    }
    Ok(buf.freeze())
}

/// 목적지 서버가 "다시 살아났다"고 알리는 곳. 목적지마다 받은 복구 토큰으로 호출한다.
/// 응답 없음 상태로 쌓아 둔 웹훅을 바로 보내기 시작한다.
async fn destination_alive(State(state): State<AppState>, Path(token): Path<String>) -> Response {
    match state.store.mark_alive_by_token(token).await {
        Ok(Some((id, queued))) => {
            info!(
                destination = id,
                queued, "destination recovery notice received, sending held webhooks"
            );
            state.wake_worker.notify_one();
            Json(serde_json::json!({ "status": "ok", "queued": queued })).into_response()
        }
        Ok(None) => (StatusCode::NOT_FOUND, "unknown token").into_response(),
        Err(e) => {
            error!("failed to handle recovery notice: {e:#}");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

pub fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::fill(&mut buf[..]);
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use futures_util::{StreamExt, stream};

    use super::*;

    const IDLE: Duration = Duration::from_millis(200);

    fn content_length(n: usize) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(header::CONTENT_LENGTH, n.into());
        h
    }

    fn chunks(
        parts: &[&'static str],
    ) -> impl futures_util::Stream<Item = Result<Bytes, Infallible>> {
        stream::iter(
            parts
                .iter()
                .map(|p| Ok(Bytes::from_static(p.as_bytes())))
                .collect::<Vec<_>>(),
        )
    }

    #[tokio::test]
    async fn reads_chunked_body_into_one_buffer() {
        let body = Body::from_stream(chunks(&["ab", "cd", "e"]));
        let got = read_body(body, &HeaderMap::new(), 10, IDLE).await.unwrap();
        assert_eq!(got, Bytes::from("abcde"));
    }

    #[tokio::test]
    async fn rejects_declared_and_actual_oversized_bodies() {
        // 선언한 크기가 한도를 넘으면 받지도 않는다
        let r = read_body(Body::from("x"), &content_length(11), 10, IDLE).await;
        assert_eq!(r.unwrap_err().0, StatusCode::PAYLOAD_TOO_LARGE);
        // 크기를 밝히지 않고 한도보다 많이 보내도 거절한다
        let body = Body::from_stream(chunks(&["xxxxxx", "xxxxx"]));
        let r = read_body(body, &HeaderMap::new(), 10, IDLE).await;
        assert_eq!(r.unwrap_err().0, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn gives_up_on_stalled_uploads() {
        // 한 조각 보내고 끝내지 않은 채 멈춘 업로드
        let body = Body::from_stream(chunks(&["partial"]).chain(stream::pending()));
        let r = read_body(body, &content_length(100), 1000, IDLE).await;
        assert_eq!(r.unwrap_err().0, StatusCode::REQUEST_TIMEOUT);
    }
}
