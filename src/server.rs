//! 연결을 받아 HTTP로 처리한다.
//!
//! `axum::serve`는 hyper에 타이머를 넘겨주지 않아서, 아무것도 보내지 않는 연결이나 keep-alive로 놀고 있는
//! 연결이 영영 닫히지 않는다. 웹훅 수신기는 인터넷에 열려 있기 마련이라 그런 연결이 쌓이면 파일 디스크립터와
//! 메모리가 계속 늘어나므로, hyper 연결을 직접 띄우고 타임아웃을 건다.

use std::{
    io,
    pin::{Pin, pin},
    task::{Context, Poll},
    time::Duration,
};

use axum::Router;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::{conn::auto, graceful::GracefulShutdown},
    service::TowerToHyperService,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpListener,
    time::Sleep,
};
use tracing::{debug, error};

/// HTTP/2 연결 서문(preface) 길이. hyper는 HTTP/1인지 2인지 가리려고 처음에 이만큼까지 읽어 본다.
const H2_PREFACE_LEN: usize = 24;

#[derive(Clone, Copy, Debug)]
pub struct Timeouts {
    /// 요청 헤더가 이 시간 안에 다 오지 않으면 연결을 끊는다.
    /// keep-alive로 다음 요청 없이 놀고 있는 연결도 이 시간이 지나면 닫힌다.
    pub header_read: Duration,
    /// HTTP/2 연결이 살아 있는지 이 간격으로 확인하고, 답이 없으면 닫는다.
    pub http2_keep_alive: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            header_read: Duration::from_secs(30),
            http2_keep_alive: Duration::from_secs(60),
        }
    }
}

/// `shutdown`이 끝나면 새 연결을 그만 받고, 처리 중인 요청이 끝날 때까지 기다렸다가 돌아온다.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    timeouts: Timeouts,
    shutdown: impl Future<Output = ()>,
) {
    let mut builder = auto::Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(timeouts.header_read);
    builder
        .http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(timeouts.http2_keep_alive);

    let graceful = GracefulShutdown::new();
    let mut shutdown = pin!(shutdown);
    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(e) if is_connection_error(&e) => continue,
                Err(e) => {
                    // 파일 디스크립터가 모자란 경우처럼 바로 다시 해도 소용없는 에러는 잠깐 쉬었다 한다.
                    error!("failed to accept connection: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            },
            () = &mut shutdown => break,
        };
        // 응답이 작아서 Nagle 알고리즘이 끼어들면 지연만 생긴다.
        let _ = stream.set_nodelay(true);
        let io = TokioIo::new(FirstBytesDeadline::new(stream, timeouts.header_read));
        let conn = builder
            .serve_connection_with_upgrades(io, TowerToHyperService::new(app.clone()))
            .into_owned();
        let conn = graceful.watch(conn);
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                debug!("connection closed with error: {e}");
            }
        });
    }
    drop(listener);
    graceful.shutdown().await;
}

fn is_connection_error(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

/// 연결 첫머리에 기한을 둔다.
///
/// hyper는 HTTP/1인지 2인지 가리려고 첫 24바이트를 읽는 동안에는 타임아웃을 걸지 않는다.
/// 그래서 연결만 열고 아무것도 보내지 않으면(또는 한두 바이트만 보내면) 헤더 읽기 타임아웃도 시작되지 않는다.
/// 첫 24바이트가 기한 안에 오지 않으면 연결을 끊고, 그 뒤로는 hyper의 타임아웃에 맡긴다.
struct FirstBytesDeadline<T> {
    io: T,
    /// 기한이 풀리기까지 더 받아야 하는 바이트 수
    remaining: usize,
    deadline: Option<Pin<Box<Sleep>>>,
}

impl<T> FirstBytesDeadline<T> {
    fn new(io: T, timeout: Duration) -> Self {
        Self {
            io,
            remaining: H2_PREFACE_LEN,
            deadline: Some(Box::pin(tokio::time::sleep(timeout))),
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for FirstBytesDeadline<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let before = buf.filled().len();
        let result = Pin::new(&mut this.io).poll_read(cx, buf);
        if let Some(deadline) = &mut this.deadline {
            match &result {
                Poll::Ready(Ok(())) => {
                    let n = buf.filled().len() - before;
                    this.remaining = this.remaining.saturating_sub(n);
                    // 다 받았거나 상대가 연결을 닫았으면 더 기다릴 것이 없다.
                    if this.remaining == 0 || n == 0 {
                        this.deadline = None;
                    }
                }
                Poll::Pending => {
                    if deadline.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "client did not start a request in time",
                        )));
                    }
                }
                Poll::Ready(Err(_)) => {}
            }
        }
        result
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for FirstBytesDeadline<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use axum::routing::get;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        sync::oneshot,
    };

    use super::*;

    const SHORT: Duration = Duration::from_millis(300);

    async fn spawn_server() -> (std::net::SocketAddr, oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route("/", get(|| async { "hi" }));
        let timeouts = Timeouts {
            header_read: SHORT,
            http2_keep_alive: SHORT,
        };
        let (stop, stopped) = oneshot::channel::<()>();
        tokio::spawn(serve(listener, app, timeouts, async {
            let _ = stopped.await;
        }));
        (addr, stop)
    }

    /// 서버가 연결을 닫을 때까지 읽고, 그때까지 받은 것과 걸린 시간을 돌려준다.
    async fn read_until_closed(conn: &mut TcpStream) -> (Vec<u8>, Duration) {
        let start = Instant::now();
        let mut got = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(5), conn.read_to_end(&mut got));
        // 서버가 끊으면 EOF나 연결 재설정으로 끝난다. 5초가 지나도 열려 있으면 실패다.
        assert!(read.await.is_ok(), "connection was not closed");
        (got, start.elapsed())
    }

    #[tokio::test]
    async fn closes_connections_that_send_nothing() {
        let (addr, _stop) = spawn_server().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        let (got, took) = read_until_closed(&mut conn).await;
        assert!(got.is_empty());
        assert!(took >= SHORT - Duration::from_millis(50), "{took:?}");
    }

    #[tokio::test]
    async fn closes_connections_that_stall_inside_the_preface() {
        let (addr, _stop) = spawn_server().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        // "PRI"까지는 HTTP/2 서문과 같아서 hyper가 다음 바이트를 기다린다.
        conn.write_all(b"PRI").await.unwrap();
        read_until_closed(&mut conn).await;
    }

    #[tokio::test]
    async fn serves_requests_then_closes_idle_keep_alive() {
        let (addr, _stop) = spawn_server().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(b"GET / HTTP/1.1\r\nhost: x\r\n\r\n")
            .await
            .unwrap();
        let (got, _) = read_until_closed(&mut conn).await;
        let got = String::from_utf8(got).unwrap();
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
        assert!(got.ends_with("hi"), "{got}");
    }

    #[tokio::test]
    async fn stops_accepting_after_shutdown() {
        let (addr, stop) = spawn_server().await;
        stop.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(TcpStream::connect(addr).await.is_err());
    }
}
