//! 엔드포인트, 목적지, 받은 웹훅, 목적지별 전달 상태를 SQLite에 보관한다.
//! 받은 웹훅은 전달하기 전에 먼저 디스크에 저장하므로 프로세스가 죽어도 잃어버리지 않는다.
//!
//! SQLite 연결은 하나만 열고 전용 스레드 하나가 혼자 쓴다. 비동기 쪽은 작업을 채널로 넘기고 결과만 기다린다.
//! 쿼리마다 블로킹 스레드로 옮겨 가 연결 락을 기다리게 하면, 그 스레드들이 락 앞에 줄을 서느라
//! 같은 스레드 풀을 쓰는 DNS 조회까지 밀리고, 큰 본문이 스레드마다 다른 메모리 영역에 흩어진다.

use std::{
    collections::HashMap,
    panic::AssertUnwindSafe,
    path::Path,
    sync::{Arc, mpsc},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, anyhow};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use bytes::Bytes;
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::Serialize;
use tokio::sync::oneshot;
use tracing::error;

/// 받은 그대로 저장할 웹훅 한 건
#[derive(Debug, Clone)]
pub struct NewEvent {
    pub method: String,
    /// `/h/{slug}` 뒤에 붙어 온 경로와 쿼리 (예: `/push?x=1`, 없으면 빈 문자열)
    pub path_and_query: String,
    /// [`encode_headers`]로 묶은 헤더
    pub headers: Vec<u8>,
    pub body: Bytes,
}

/// 목적지로 보낼 웹훅 한 건. 같은 웹훅을 여러 목적지로 보낼 때는 하나를 나눠 쓴다.
#[derive(Debug)]
pub struct Webhook {
    pub method: String,
    pub path_and_query: String,
    pub headers: HeaderMap,
    pub body: Bytes,
}

#[derive(Debug, Clone, Serialize)]
pub struct Endpoint {
    pub id: i64,
    pub name: String,
    pub slug: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Destination {
    pub id: i64,
    pub endpoint_id: i64,
    pub url: String,
    pub enabled: bool,
    /// 에러 응답을 받았을 때 다시 보낼 최대 횟수. `None`이면 성공할 때까지 계속 보낸다.
    pub max_retries: Option<u32>,
    /// 목적지가 응답하지 않기 시작한 시각. 이 동안은 보내지 않고 쌓아 두기만 한다.
    pub down_since: Option<i64>,
    /// 목적지 서버가 "다시 살아났다"고 알릴 때 쓰는 토큰
    pub recover_token: String,
    pub created_at: i64,
}

#[derive(Debug, Serialize)]
pub struct EndpointSummary {
    #[serde(flatten)]
    pub endpoint: Endpoint,
    pub destinations: Vec<Destination>,
    pub event_count: i64,
    pub pending_count: i64,
    pub last_received_at: Option<i64>,
}

/// 워커가 처리할 전달 한 건
#[derive(Debug, Clone)]
pub struct Job {
    pub delivery_id: i64,
    pub destination_id: i64,
    pub attempts: u32,
    /// 목적지가 에러로 응답한 횟수 (응답이 아예 없었던 시도는 세지 않는다)
    pub error_responses: u32,
    pub max_retries: Option<u32>,
    pub url: String,
    pub webhook: Arc<Webhook>,
}

/// 워커가 한 번에 가져간 전달들
#[derive(Debug)]
pub struct Claimed {
    pub jobs: Vec<Job>,
    /// 달라는 만큼 다 채우지 못했을 때(지금 보낼 것을 다 가져갔을 때) 그다음으로 보낼 시각.
    /// 보낼 것이 더 없거나, 다 채워서 따로 알아보지 않았으면 `None`.
    pub next_due: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct EventSummary {
    pub id: i64,
    pub endpoint_id: i64,
    pub endpoint_name: String,
    pub method: String,
    pub path: String,
    pub received_at: i64,
    pub body_size: i64,
    pub delivered: i64,
    pub pending: i64,
    pub failed: i64,
}

#[derive(Debug, Serialize)]
pub struct DeliveryInfo {
    pub id: i64,
    pub event_id: i64,
    pub endpoint_name: String,
    pub destination_id: i64,
    pub url: String,
    /// `pending`(보내는 중/재시도 대기), `delivered`(성공), `failed`(재시도 횟수 초과)
    pub state: String,
    pub attempts: u32,
    pub last_status: Option<u16>,
    pub last_error: Option<String>,
    pub next_attempt_at: Option<i64>,
    pub delivered_at: Option<i64>,
    pub created_at: i64,
    /// 목적지가 응답 없음 상태라서 복구 알림을 기다리는 중인지
    pub destination_down: bool,
}

#[derive(Debug, Serialize)]
pub struct EventDetail {
    #[serde(flatten)]
    pub summary: EventSummary,
    /// 본문 없이 조회했으면 비어 있다.
    pub headers: Vec<(String, String)>,
    /// 본문 없이 조회했으면 `None`
    pub body: Option<String>,
    pub deliveries: Vec<DeliveryInfo>,
}

#[derive(Debug, Serialize)]
pub struct Stats {
    pub endpoints: i64,
    pub destinations: i64,
    /// 응답 없음 상태인 목적지 수
    pub down_destinations: i64,
    pub events_24h: i64,
    pub delivered_24h: i64,
    pub pending: i64,
    /// 에러 응답을 받아 재시도를 기다리는 전달 수
    pub retrying: i64,
    /// 재시도 횟수를 다 써서 멈춘 전달 수
    pub failed: i64,
}

// `concat!`으로 붙여 쓸 수 있게 SQL 조각을 매크로로 둔다.
macro_rules! destination_select {
    () => {
        "SELECT id, endpoint_id, url, enabled, max_retries, down_since, recover_token, created_at
         FROM destinations"
    };
}

macro_rules! event_summary_select {
    () => {
        "SELECT e.id, e.endpoint_id, ep.name, e.method, e.path_and_query,
            e.received_at, length(e.body),
            (SELECT COUNT(*) FROM deliveries WHERE event_id = e.id AND state = 'delivered'),
            (SELECT COUNT(*) FROM deliveries WHERE event_id = e.id AND state = 'pending'),
            (SELECT COUNT(*) FROM deliveries WHERE event_id = e.id AND state = 'failed')
         FROM events e JOIN endpoints ep ON ep.id = e.endpoint_id"
    };
}

macro_rules! delivery_select {
    () => {
        "SELECT d.id, d.event_id, ep.name, d.destination_id, dst.url, d.state,
            d.attempts, d.last_status, d.last_error, d.next_attempt_at, d.delivered_at, d.created_at,
            dst.down_since IS NOT NULL
         FROM deliveries d
         JOIN destinations dst ON dst.id = d.destination_id
         JOIN events e ON e.id = d.event_id
         JOIN endpoints ep ON ep.id = e.endpoint_id"
    };
}

/// 오래된 기록을 지울 때 한 트랜잭션에서 지우는 웹훅 수.
/// 한 번에 다 지우면 그동안 웹훅 수신을 포함한 모든 DB 작업이 멈춘다.
const PRUNE_BATCH: usize = 500;

/// DB_PATH가 디렉터리를 가리키면(`/data/`처럼 `/`로 끝나거나 이미 있는 디렉터리)
/// 그 안의 기본 파일 이름을 쓴다.
fn resolve_db_path(path: &Path) -> std::path::PathBuf {
    let s = path.as_os_str().to_string_lossy();
    if s.ends_with('/') || s.ends_with(std::path::MAIN_SEPARATOR) || path.is_dir() {
        path.join("webhook-buffer.db")
    } else {
        path.to_path_buf()
    }
}

/// DB 작업이 커밋을 얼마나 확실히 디스크에 남겨야 하는지
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Access {
    /// 읽기만 한다. 지금 설정을 그대로 쓴다.
    Read,
    /// 정전이 나도 남아야 하는 쓰기. 커밋마다 WAL을 fsync한다(`synchronous = FULL`).
    /// 받은 웹훅과 사람이 바꾼 설정이 여기에 해당한다.
    Durable,
    /// 잃어도 다시 하면 되는 쓰기(`synchronous = NORMAL`). 전달 상태 갱신처럼 자주 일어나는 것들이다.
    /// 프로세스가 죽어도 남고, 정전 때만 마지막 몇 개가 되돌아갈 수 있다(그러면 한 번 더 보낼 뿐이다).
    /// 그 뒤에 `Durable` 커밋이 한 번이라도 있으면 그때 앞선 커밋까지 함께 디스크에 내려간다.
    Relaxed,
}

impl Access {
    /// 이 쓰기에 맞추는 문장. 읽기는 설정을 바꾸지 않는다.
    fn pragma(self) -> Option<&'static str> {
        match self {
            Access::Read => None,
            Access::Durable => Some("PRAGMA synchronous = FULL"),
            Access::Relaxed => Some("PRAGMA synchronous = NORMAL"),
        }
    }
}

type Task = Box<dyn FnOnce(&mut Connection) + Send>;

enum Msg {
    Run(Access, Task),
    Close(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct Store {
    tx: mpsc::Sender<Msg>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let path = resolve_db_path(path);
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("cannot create DB directory: {}", dir.display()))?;
        }
        let conn = Connection::open(&path)
            .with_context(|| format!("cannot open DB: {}", path.display()))?;
        Self::start(conn)
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::start(Connection::open_in_memory()?)
    }

    fn start(conn: Connection) -> Result<Self> {
        init(&conn)?;
        let (tx, rx) = mpsc::channel();
        std::thread::Builder::new()
            .name("sqlite".into())
            .spawn(move || db_thread(conn, rx))
            .context("cannot start DB thread")?;
        Ok(Self { tx })
    }

    async fn run<T, F>(&self, access: Access, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        let (done, result) = oneshot::channel();
        let task: Task = Box::new(move |c: &mut Connection| {
            let _ = done.send(f(c));
        });
        self.tx
            .send(Msg::Run(access, task))
            .map_err(|_| anyhow!("database is closed"))?;
        Ok(result
            .await
            .map_err(|_| anyhow!("database task did not finish"))??)
    }

    async fn read<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        self.run(Access::Read, f).await
    }

    async fn write_durable<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        self.run(Access::Durable, f).await
    }

    async fn write_relaxed<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        self.run(Access::Relaxed, f).await
    }

    /// 이미 줄 서 있는 DB 작업을 모두 마친 뒤 연결을 닫는다. 그 뒤로 들어오는 작업은 에러가 된다.
    pub async fn close(&self) {
        let (done, closed) = oneshot::channel();
        if self.tx.send(Msg::Close(done)).is_ok() {
            let _ = closed.await;
        }
    }

    /// DB가 쿼리에 응답하는지 확인한다. 헬스체크용.
    pub async fn ping(&self) -> Result<()> {
        self.read(|c| c.prepare_cached("SELECT 1")?.query_row([], |_| Ok(())))
            .await
    }

    // ---------- 엔드포인트 / 목적지 ----------

    pub async fn create_endpoint(&self, name: String, slug: String) -> Result<Endpoint> {
        self.write_durable(move |c| {
            let created_at = now_ms();
            c.prepare_cached("INSERT INTO endpoints (name, slug, created_at) VALUES (?1, ?2, ?3)")?
                .execute(params![name, slug, created_at])?;
            Ok(Endpoint {
                id: c.last_insert_rowid(),
                name,
                slug,
                created_at,
            })
        })
        .await
    }

    pub async fn slug_exists(&self, slug: String) -> Result<bool> {
        self.read(move |c| {
            c.prepare_cached("SELECT 1 FROM endpoints WHERE slug = ?1")?
                .query_row([slug], |_| Ok(()))
                .optional()
                .map(|r| r.is_some())
        })
        .await
    }

    pub async fn delete_endpoint(&self, id: i64) -> Result<bool> {
        self.write_durable(move |c| {
            c.prepare_cached("DELETE FROM endpoints WHERE id = ?1")?
                .execute([id])
                .map(|n| n > 0)
        })
        .await
    }

    pub async fn list_endpoints(&self) -> Result<Vec<EndpointSummary>> {
        self.read(|c| {
            // 아직 못 보낸 전달은 목적지별 인덱스로 센다. 웹훅 쪽에서 세면 엔드포인트의 웹훅을 전부 훑게 된다.
            // 마지막 수신 시각은 가장 최근 웹훅 하나만 읽는다. MAX(received_at)은 모든 웹훅 행을 읽는다.
            let mut endpoints = c
                .prepare_cached(
                    "SELECT ep.id, ep.name, ep.slug, ep.created_at,
                        (SELECT COUNT(*) FROM events WHERE endpoint_id = ep.id),
                        (SELECT COUNT(*) FROM deliveries d
                          JOIN destinations dst ON dst.id = d.destination_id
                          WHERE dst.endpoint_id = ep.id AND d.state IN ('pending', 'failed')),
                        (SELECT received_at FROM events WHERE endpoint_id = ep.id
                          ORDER BY id DESC LIMIT 1)
                     FROM endpoints ep ORDER BY ep.id",
                )?
                .query_map([], |r| {
                    Ok(EndpointSummary {
                        endpoint: Endpoint {
                            id: r.get(0)?,
                            name: r.get(1)?,
                            slug: r.get(2)?,
                            created_at: r.get(3)?,
                        },
                        destinations: Vec::new(),
                        event_count: r.get(4)?,
                        pending_count: r.get(5)?,
                        last_received_at: r.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            let mut stmt = c.prepare_cached(concat!(destination_select!(), " ORDER BY id"))?;
            for d in stmt.query_map([], destination_from_row)? {
                let d = d?;
                if let Ok(i) = endpoints.binary_search_by_key(&d.endpoint_id, |e| e.endpoint.id) {
                    endpoints[i].destinations.push(d);
                }
            }
            Ok(endpoints)
        })
        .await
    }

    /// 목적지를 추가한다. 엔드포인트가 없으면 `None`.
    pub async fn add_destination(
        &self,
        endpoint_id: i64,
        url: String,
        max_retries: Option<u32>,
        recover_token: String,
    ) -> Result<Option<Destination>> {
        self.write_durable(move |c| {
            let exists = c
                .prepare_cached("SELECT 1 FROM endpoints WHERE id = ?1")?
                .query_row([endpoint_id], |_| Ok(()))
                .optional()?
                .is_some();
            if !exists {
                return Ok(None);
            }
            let created_at = now_ms();
            c.prepare_cached(
                "INSERT INTO destinations (endpoint_id, url, max_retries, recover_token, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?
            .execute(params![endpoint_id, url, max_retries, recover_token, created_at])?;
            Ok(Some(Destination {
                id: c.last_insert_rowid(),
                endpoint_id,
                url,
                enabled: true,
                max_retries,
                down_since: None,
                recover_token,
                created_at,
            }))
        })
        .await
    }

    /// 목적지를 켜거나 끈다. 꺼 두는 동안 그 목적지로 가는 전달은 보류해 두고, 다시 켜면 바로 보낸다.
    pub async fn set_destination_enabled(&self, id: i64, enabled: bool) -> Result<bool> {
        self.write_durable(move |c| {
            let tx = c.transaction()?;
            let changed = tx
                .prepare_cached("UPDATE destinations SET enabled = ?2 WHERE id = ?1")?
                .execute(params![id, enabled])?
                > 0;
            if changed {
                if enabled {
                    // 응답 없음 상태라면 복구 알림이 올 때까지 계속 보류한다.
                    tx.prepare_cached(
                        "UPDATE deliveries SET next_attempt_at = ?2
                         WHERE destination_id = ?1 AND state = 'pending' AND next_attempt_at IS NULL
                           AND (SELECT down_since IS NULL FROM destinations WHERE id = ?1)",
                    )?
                    .execute(params![id, now_ms()])?;
                } else {
                    hold_pending(&tx, id)?;
                }
            }
            tx.commit()?;
            Ok(changed)
        })
        .await
    }

    pub async fn set_max_retries(&self, id: i64, max_retries: Option<u32>) -> Result<bool> {
        self.write_durable(move |c| {
            c.prepare_cached("UPDATE destinations SET max_retries = ?2 WHERE id = ?1")?
                .execute(params![id, max_retries])
                .map(|n| n > 0)
        })
        .await
    }

    pub async fn delete_destination(&self, id: i64) -> Result<bool> {
        self.write_durable(move |c| {
            c.prepare_cached("DELETE FROM destinations WHERE id = ?1")?
                .execute([id])
                .map(|n| n > 0)
        })
        .await
    }

    /// 목적지가 다시 살아났다고 표시하고, 쌓아 둔 전달을 바로 보내도록 한다.
    /// 목적지가 없으면 `None`, 있으면 바로 보낼 전달 수를 돌려준다.
    pub async fn mark_destination_alive(&self, id: i64) -> Result<Option<usize>> {
        self.write_durable(move |c| set_alive(c, id)).await
    }

    /// 복구 토큰으로 목적지를 찾아 살아났다고 표시한다. 돌려주는 값은 `(목적지 id, 보낼 전달 수)`.
    pub async fn mark_alive_by_token(&self, token: String) -> Result<Option<(i64, usize)>> {
        self.write_durable(move |c| {
            let Some(id) = c
                .prepare_cached("SELECT id FROM destinations WHERE recover_token = ?1")?
                .query_row([token], |r| r.get::<_, i64>(0))
                .optional()?
            else {
                return Ok(None);
            };
            Ok(set_alive(c, id)?.map(|n| (id, n)))
        })
        .await
    }

    // ---------- 웹훅 수신 / 전달 ----------

    /// 슬러그로 엔드포인트를 찾아 받은 웹훅을 저장하고, 켜져 있는 목적지마다 전달 작업을 만든다.
    /// 엔드포인트가 없으면 `None`, 있으면 `(웹훅 id, 목적지 수)`를 돌려준다.
    /// 디스크에 확실히 남긴 뒤에야 돌아온다.
    pub async fn ingest(&self, slug: String, event: NewEvent) -> Result<Option<(i64, usize)>> {
        self.write_durable(move |c| {
            let tx = c.transaction()?;
            let Some(endpoint_id) = tx
                .prepare_cached("SELECT id FROM endpoints WHERE slug = ?1")?
                .query_row([slug], |r| r.get::<_, i64>(0))
                .optional()?
            else {
                return Ok(None);
            };
            let now = now_ms();
            tx.prepare_cached(
                "INSERT INTO events (endpoint_id, method, path_and_query, received_at, headers, body)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?
            .execute(params![
                endpoint_id,
                event.method,
                event.path_and_query,
                now,
                event.headers,
                event.body.as_ref(),
            ])?;
            let event_id = tx.last_insert_rowid();
            let destinations = insert_deliveries(&tx, event_id, endpoint_id, now)?;
            tx.commit()?;
            Ok(Some((event_id, destinations)))
        })
        .await
    }

    /// 이미 받은 웹훅을 현재 켜져 있는 목적지 전체로 다시 보낸다. 웹훅이 없으면 `None`.
    pub async fn replay_event(&self, event_id: i64) -> Result<Option<usize>> {
        self.write_durable(move |c| {
            let tx = c.transaction()?;
            let Some(endpoint_id) = tx
                .prepare_cached("SELECT endpoint_id FROM events WHERE id = ?1")?
                .query_row([event_id], |r| r.get::<_, i64>(0))
                .optional()?
            else {
                return Ok(None);
            };
            let destinations = insert_deliveries(&tx, event_id, endpoint_id, now_ms())?;
            tx.commit()?;
            Ok(Some(destinations))
        })
        .await
    }

    /// 보낼 시각이 된 전달을 가져오면서 `lease_until`까지 다른 쪽에서 다시 집어가지 않도록 잡아 둔다.
    /// 꺼져 있거나 응답 없음 상태인 목적지로 가는 전달은 가져오지 않는다.
    /// 다 가져갔으면 그다음 보낼 시각도 같은 DB 작업에서 알아 둔다.
    pub async fn claim_due(&self, now: i64, limit: usize, lease_until: i64) -> Result<Claimed> {
        self.write_relaxed(move |c| {
            let tx = c.transaction()?;
            // 보류 중인 전달은 next_attempt_at이 NULL이라 인덱스 범위에 들어오지 않는다.
            // 그래서 목적지가 오래 죽어 있어 보류가 많이 쌓여도 이 쿼리는 느려지지 않는다.
            let due = tx
                .prepare_cached(
                    "SELECT d.id, d.destination_id, d.attempts, d.error_responses, dst.max_retries,
                            dst.url, d.event_id
                     FROM deliveries d
                     JOIN destinations dst ON dst.id = d.destination_id
                     WHERE d.state = 'pending' AND d.next_attempt_at <= ?1
                       AND dst.enabled = 1 AND dst.down_since IS NULL
                     ORDER BY d.next_attempt_at, d.id
                     LIMIT ?2",
                )?
                .query_map(params![now, limit as i64], |r| {
                    Ok(Due {
                        delivery_id: r.get(0)?,
                        destination_id: r.get(1)?,
                        attempts: r.get(2)?,
                        error_responses: r.get(3)?,
                        max_retries: r.get(4)?,
                        url: r.get(5)?,
                        event_id: r.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if due.is_empty() {
                return Ok(Claimed {
                    jobs: Vec::new(),
                    next_due: next_due_at(&tx)?,
                });
            }

            let mut jobs = Vec::with_capacity(due.len());
            {
                let mut load = tx.prepare_cached(
                    "SELECT method, path_and_query, headers, body FROM events WHERE id = ?1",
                )?;
                let mut lease =
                    tx.prepare_cached("UPDATE deliveries SET next_attempt_at = ?2 WHERE id = ?1")?;
                // 한 웹훅을 여러 목적지로 보낼 때 본문을 목적지마다 따로 읽어 메모리에 겹쳐 올리지 않는다.
                let mut webhooks: HashMap<i64, Arc<Webhook>> = HashMap::new();
                for d in due {
                    let webhook = match webhooks.get(&d.event_id) {
                        Some(w) => w.clone(),
                        None => {
                            let w = Arc::new(load.query_row([d.event_id], webhook_from_row)?);
                            webhooks.insert(d.event_id, w.clone());
                            w
                        }
                    };
                    lease.execute(params![d.delivery_id, lease_until])?;
                    jobs.push(Job {
                        delivery_id: d.delivery_id,
                        destination_id: d.destination_id,
                        attempts: d.attempts,
                        error_responses: d.error_responses,
                        max_retries: d.max_retries,
                        url: d.url,
                        webhook,
                    });
                }
            }
            tx.commit()?;
            let next_due = if jobs.len() < limit {
                next_due_at(c)?
            } else {
                None
            };
            Ok(Claimed { jobs, next_due })
        })
        .await
    }

    /// 다음으로 보낼 전달의 예정 시각 (보낼 것이 없으면 `None`)
    pub async fn next_due(&self) -> Result<Option<i64>> {
        self.read(|c| next_due_at(c)).await
    }

    pub async fn mark_delivered(&self, id: i64, attempts: u32, status: u16) -> Result<()> {
        self.write_relaxed(move |c| {
            c.prepare_cached(
                "UPDATE deliveries
                 SET state = 'delivered', attempts = ?2, last_status = ?3, last_error = NULL,
                     next_attempt_at = NULL, delivered_at = ?4
                 WHERE id = ?1",
            )?
            .execute(params![id, attempts, status, now_ms()])
            .map(drop)
        })
        .await
    }

    /// 목적지가 에러로 응답했다. `next_attempt_at`이 `None`이면 재시도 횟수를 다 쓴 것이므로 멈춘다.
    pub async fn mark_error_response(
        &self,
        id: i64,
        attempts: u32,
        error_responses: u32,
        next_attempt_at: Option<i64>,
        status: Option<u16>,
        error: String,
    ) -> Result<()> {
        self.write_relaxed(move |c| {
            c.prepare_cached(
                "UPDATE deliveries
                 SET state = CASE WHEN ?4 IS NULL THEN 'failed' ELSE 'pending' END,
                     attempts = ?2, error_responses = ?3, next_attempt_at = ?4,
                     last_status = ?5, last_error = ?6
                 WHERE id = ?1 AND state = 'pending'",
            )?
            .execute(params![
                id,
                attempts,
                error_responses,
                next_attempt_at,
                status,
                error
            ])
            .map(drop)
        })
        .await
    }

    /// 목적지가 아예 응답하지 않았다. 목적지를 응답 없음 상태로 바꾸고, 그 목적지로 가는 전달은
    /// 복구 알림이 올 때까지 보류한다.
    pub async fn mark_unreachable(
        &self,
        id: i64,
        destination_id: i64,
        attempts: u32,
        error: String,
    ) -> Result<()> {
        self.write_relaxed(move |c| {
            let tx = c.transaction()?;
            tx.prepare_cached(
                "UPDATE deliveries
                 SET attempts = ?2, next_attempt_at = NULL, last_status = NULL, last_error = ?3
                 WHERE id = ?1 AND state = 'pending'",
            )?
            .execute(params![id, attempts, error])?;
            let went_down = tx
                .prepare_cached(
                    "UPDATE destinations SET down_since = ?2 WHERE id = ?1 AND down_since IS NULL",
                )?
                .execute(params![destination_id, now_ms()])?
                > 0;
            // 이미 응답 없음 상태였다면 나머지는 그때 보류해 두었다.
            if went_down {
                hold_pending(&tx, destination_id)?;
            }
            tx.commit()
        })
        .await
    }

    /// 대기 중이거나 멈춘 전달을 지금 바로 다시 보내도록 한다.
    /// 목적지가 꺼져 있거나 응답 없음 상태면 그 상태가 풀릴 때까지 보류한다.
    pub async fn retry_now(&self, id: i64) -> Result<bool> {
        self.write_durable(move |c| {
            c.prepare_cached(
                "UPDATE deliveries SET state = 'pending',
                     next_attempt_at = (SELECT CASE WHEN enabled = 1 AND down_since IS NULL THEN ?2 END
                                        FROM destinations WHERE id = deliveries.destination_id)
                 WHERE id = ?1 AND state IN ('pending', 'failed')",
            )?
            .execute(params![id, now_ms()])
            .map(|n| n > 0)
        })
        .await
    }

    /// 아직 전달하지 못한 건을 포기하고 지운다.
    pub async fn delete_delivery(&self, id: i64) -> Result<bool> {
        self.write_durable(move |c| {
            c.prepare_cached(
                "DELETE FROM deliveries WHERE id = ?1 AND state IN ('pending', 'failed')",
            )?
            .execute([id])
            .map(|n| n > 0)
        })
        .await
    }

    // ---------- 패널용 조회 ----------

    pub async fn list_events(
        &self,
        endpoint_id: Option<i64>,
        before: Option<i64>,
        limit: usize,
    ) -> Result<Vec<EventSummary>> {
        self.read(move |c| {
            let before = before.unwrap_or(i64::MAX);
            // 엔드포인트로 거를 때는 (endpoint_id, id) 인덱스를 타도록 쿼리를 따로 쓴다.
            match endpoint_id {
                Some(endpoint_id) => c
                    .prepare_cached(concat!(
                        event_summary_select!(),
                        " WHERE e.endpoint_id = ?1 AND e.id < ?2 ORDER BY e.id DESC LIMIT ?3"
                    ))?
                    .query_map(
                        params![endpoint_id, before, limit as i64],
                        event_summary_from_row,
                    )?
                    .collect(),
                None => c
                    .prepare_cached(concat!(
                        event_summary_select!(),
                        " WHERE e.id < ?1 ORDER BY e.id DESC LIMIT ?2"
                    ))?
                    .query_map(params![before, limit as i64], event_summary_from_row)?
                    .collect(),
            }
        })
        .await
    }

    /// 웹훅 하나를 자세히 본다. `with_body`가 거짓이면 헤더와 본문은 읽지 않는다.
    pub async fn get_event(&self, id: i64, with_body: bool) -> Result<Option<EventDetail>> {
        self.read(move |c| {
            let Some(summary) = c
                .prepare_cached(concat!(event_summary_select!(), " WHERE e.id = ?1"))?
                .query_row([id], event_summary_from_row)
                .optional()?
            else {
                return Ok(None);
            };
            // 본문과 헤더는 큰 BLOB일 수 있어서 따로, 필요할 때만 읽는다.
            let (headers, body) = if with_body {
                c.prepare_cached("SELECT headers, body FROM events WHERE id = ?1")?
                    .query_row([id], |r| {
                        Ok((
                            headers_for_display(r.get_ref(0)?.as_blob()?),
                            Some(String::from_utf8_lossy(r.get_ref(1)?.as_blob()?).into_owned()),
                        ))
                    })?
            } else {
                (Vec::new(), None)
            };
            let deliveries = c
                .prepare_cached(concat!(
                    delivery_select!(),
                    " WHERE d.event_id = ?1 ORDER BY d.id"
                ))?
                .query_map([id], delivery_from_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(Some(EventDetail {
                summary,
                headers,
                body,
                deliveries,
            }))
        })
        .await
    }

    /// 아직 전달하지 못한 건 (대기 중 + 재시도 횟수를 다 써서 멈춘 것).
    /// 대기 중인 것(보류된 것 먼저, 그다음 보낼 시각 순)을 앞에, 멈춘 것을 뒤에 둔다.
    pub async fn list_undelivered(&self, limit: usize) -> Result<Vec<DeliveryInfo>> {
        self.read(move |c| {
            // 상태별로 나눠 (state, next_attempt_at) 인덱스 순서대로 읽는다.
            // 한 쿼리로 정렬하면 쌓인 전달을 모두 읽고 정렬한 뒤에야 앞의 몇 개를 고른다.
            let mut stmt = c.prepare_cached(concat!(
                delivery_select!(),
                " WHERE d.state = ?1 ORDER BY d.next_attempt_at, d.id LIMIT ?2"
            ))?;
            let mut rows = Vec::new();
            for state in ["pending", "failed"] {
                let left = limit - rows.len();
                if left == 0 {
                    break;
                }
                for row in stmt.query_map(params![state, left as i64], delivery_from_row)? {
                    rows.push(row?);
                }
            }
            Ok(rows)
        })
        .await
    }

    pub async fn stats(&self) -> Result<Stats> {
        self.read(|c| {
            let since = now_ms() - 24 * 60 * 60 * 1000;
            // 모든 하위 쿼리가 인덱스 범위만 센다. delivered_at은 전달에 성공했을 때만 채워진다.
            c.prepare_cached(
                "SELECT
                    (SELECT COUNT(*) FROM endpoints),
                    (SELECT COUNT(*) FROM destinations),
                    (SELECT COUNT(*) FROM destinations WHERE down_since IS NOT NULL),
                    (SELECT COUNT(*) FROM events WHERE received_at >= ?1),
                    (SELECT COUNT(*) FROM deliveries WHERE delivered_at >= ?1),
                    (SELECT COUNT(*) FROM deliveries WHERE state = 'pending'),
                    (SELECT COUNT(*) FROM deliveries WHERE state = 'pending' AND error_responses > 0),
                    (SELECT COUNT(*) FROM deliveries WHERE state = 'failed')",
            )?
            .query_row([since], |r| {
                Ok(Stats {
                    endpoints: r.get(0)?,
                    destinations: r.get(1)?,
                    down_destinations: r.get(2)?,
                    events_24h: r.get(3)?,
                    delivered_24h: r.get(4)?,
                    pending: r.get(5)?,
                    retrying: r.get(6)?,
                    failed: r.get(7)?,
                })
            })
        })
        .await
    }

    /// `cutoff`보다 오래됐고 모든 목적지에 전달이 끝난 웹훅 기록을 지운다.
    /// 다른 DB 작업이 오래 기다리지 않도록 조금씩 나눠 지운다.
    pub async fn prune(&self, cutoff: i64) -> Result<usize> {
        let ids: Vec<i64> = self
            .read(move |c| {
                c.prepare_cached(
                    "SELECT id FROM events WHERE received_at < ?1
                     AND NOT EXISTS (SELECT 1 FROM deliveries d
                                     WHERE d.event_id = events.id AND d.state != 'delivered')",
                )?
                .query_map([cutoff], |r| r.get(0))?
                .collect()
            })
            .await?;

        let mut pruned = 0;
        for chunk in ids.chunks(PRUNE_BATCH) {
            let chunk = chunk.to_vec();
            pruned += self
                .write_relaxed(move |c| {
                    let tx = c.transaction()?;
                    let mut n = 0;
                    {
                        // 고른 뒤에 다시 보내기로 전달이 새로 생겼을 수 있으니 지울 때 한 번 더 확인한다.
                        let mut delete = tx.prepare_cached(
                            "DELETE FROM events WHERE id = ?1
                             AND NOT EXISTS (SELECT 1 FROM deliveries
                                             WHERE event_id = ?1 AND state != 'delivered')",
                        )?;
                        for id in chunk {
                            n += delete.execute([id])?;
                        }
                    }
                    tx.commit()?;
                    Ok(n)
                })
                .await?;
        }
        Ok(pruned)
    }
}

/// DB 스레드. 연결을 혼자 들고 작업을 들어온 순서대로 처리한다.
/// `Store`가 모두 사라지거나 `close`가 오면 연결을 닫고 끝난다.
fn db_thread(mut conn: Connection, rx: mpsc::Receiver<Msg>) {
    // init에서 FULL로 열었다.
    let mut current = Access::Durable;
    for msg in rx {
        let (access, task) = match msg {
            Msg::Run(access, task) => (access, task),
            Msg::Close(done) => {
                drop(conn);
                let _ = done.send(());
                return;
            }
        };
        if let Some(sql) = access.pragma().filter(|_| access != current) {
            if let Err(e) = conn.prepare_cached(sql).and_then(|mut s| s.execute([])) {
                // 원하는 만큼 안전하게 남길 수 없으면 실행하지 않는다. 기다리던 쪽은 에러를 받는다.
                error!("cannot run {sql}: {e}");
                continue;
            }
            current = access;
        }
        // 작업 하나가 패닉해도 DB 스레드는 살아 있어야 한다. 열려 있던 트랜잭션은 되감긴다.
        if std::panic::catch_unwind(AssertUnwindSafe(|| task(&mut conn))).is_err() {
            error!("database task panicked");
        }
    }
}

/// 스키마를 만들고 필요한 마이그레이션을 한다. DB 스레드를 띄우기 전에 한 번 부른다.
fn init(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA foreign_keys = ON;
         -- 큰 웹훅을 받거나 한꺼번에 지운 뒤에도 WAL 파일이 커진 채로 남지 않게 한다.
         PRAGMA journal_size_limit = 67108864;
         CREATE TABLE IF NOT EXISTS endpoints (
             id         INTEGER PRIMARY KEY AUTOINCREMENT,
             name       TEXT    NOT NULL,
             slug       TEXT    NOT NULL UNIQUE,
             created_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS destinations (
             id          INTEGER PRIMARY KEY AUTOINCREMENT,
             endpoint_id INTEGER NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
             url         TEXT    NOT NULL,
             enabled     INTEGER NOT NULL DEFAULT 1,
             created_at  INTEGER NOT NULL
         );
         -- 작은 칼럼을 BLOB보다 앞에 둔다. SQLite는 뒤쪽 칼럼을 읽으려면 앞에 있는 큰 BLOB의
         -- 오버플로 페이지를 끝까지 따라가야 한다. (이전 버전에서 만든 DB는 received_at이 맨 뒤에 있다.)
         CREATE TABLE IF NOT EXISTS events (
             id             INTEGER PRIMARY KEY AUTOINCREMENT,
             endpoint_id    INTEGER NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
             method         TEXT    NOT NULL,
             path_and_query TEXT    NOT NULL,
             received_at    INTEGER NOT NULL,
             headers        BLOB    NOT NULL,
             body           BLOB    NOT NULL
         );
         CREATE TABLE IF NOT EXISTS deliveries (
             id              INTEGER PRIMARY KEY AUTOINCREMENT,
             event_id        INTEGER NOT NULL REFERENCES events(id) ON DELETE CASCADE,
             destination_id  INTEGER NOT NULL REFERENCES destinations(id) ON DELETE CASCADE,
             state           TEXT    NOT NULL DEFAULT 'pending',
             attempts        INTEGER NOT NULL DEFAULT 0,
             next_attempt_at INTEGER,
             last_status     INTEGER,
             last_error      TEXT,
             delivered_at    INTEGER,
             created_at      INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_destinations_endpoint ON destinations (endpoint_id);
         CREATE INDEX IF NOT EXISTS idx_events_endpoint ON events (endpoint_id, id);
         CREATE INDEX IF NOT EXISTS idx_deliveries_due ON deliveries (state, next_attempt_at);",
    )?;
    // 자주 쓰는 쿼리는 매번 SQL을 다시 해석하지 않도록 준비해 둔 문장을 재사용한다.
    conn.set_prepared_statement_cache_capacity(64);
    migrate(conn)?;
    Ok(())
}

/// 처음 만든 스키마 뒤로 바뀐 것들을 적용한다. `user_version`으로 어디까지 했는지 기록한다.
fn migrate(c: &Connection) -> rusqlite::Result<()> {
    let version: i64 = c.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version < 1 {
        let tx = c.unchecked_transaction()?;
        tx.execute_batch(
            "ALTER TABLE destinations ADD COLUMN max_retries INTEGER;
             ALTER TABLE destinations ADD COLUMN down_since INTEGER;
             ALTER TABLE destinations ADD COLUMN recover_token TEXT;
             ALTER TABLE deliveries ADD COLUMN error_responses INTEGER NOT NULL DEFAULT 0;",
        )?;
        // 이미 있던 목적지에도 복구 토큰을 만들어 준다.
        let ids = tx
            .prepare("SELECT id FROM destinations")?
            .query_map([], |r| r.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for id in ids {
            tx.execute(
                "UPDATE destinations SET recover_token = ?2 WHERE id = ?1",
                params![id, crate::random_hex(16)],
            )?;
        }
        tx.execute_batch(
            "CREATE UNIQUE INDEX idx_destinations_recover_token ON destinations (recover_token);
             PRAGMA user_version = 1;",
        )?;
        tx.commit()?;
    }
    if version < 2 {
        // 패널과 워커가 자주 부르는 쿼리가 표 전체를 훑지 않도록 인덱스를 다시 짠다.
        // 그리고 꺼져 있거나 응답 없음 상태인 목적지로 가는 전달은 next_attempt_at을 비워 보류해 둔다.
        let tx = c.unchecked_transaction()?;
        tx.execute_batch(
            "DROP INDEX IF EXISTS idx_deliveries_event;
             DROP INDEX IF EXISTS idx_deliveries_destination;
             CREATE INDEX idx_deliveries_event_state ON deliveries (event_id, state);
             CREATE INDEX idx_deliveries_destination_state ON deliveries (destination_id, state);
             CREATE INDEX idx_deliveries_delivered_at ON deliveries (delivered_at);
             CREATE INDEX idx_deliveries_retrying ON deliveries (state) WHERE error_responses > 0;
             CREATE INDEX idx_events_received_at ON events (received_at);
             UPDATE deliveries SET next_attempt_at = NULL
              WHERE state = 'pending' AND destination_id IN
                    (SELECT id FROM destinations WHERE enabled = 0 OR down_since IS NOT NULL);
             PRAGMA user_version = 2;",
        )?;
        tx.commit()?;
    }
    Ok(())
}

fn set_alive(c: &mut Connection, id: i64) -> rusqlite::Result<Option<usize>> {
    let tx = c.transaction()?;
    let Some(enabled) = tx
        .prepare_cached("SELECT enabled FROM destinations WHERE id = ?1")?
        .query_row([id], |r| r.get::<_, bool>(0))
        .optional()?
    else {
        return Ok(None);
    };
    tx.prepare_cached("UPDATE destinations SET down_since = NULL WHERE id = ?1")?
        .execute([id])?;
    // 보류해 둔 것과 재시도를 기다리던 것을 모두 지금 보낸다. 꺼져 있으면 켤 때까지 계속 보류한다.
    let queued = tx
        .prepare_cached(
            "UPDATE deliveries SET next_attempt_at = ?2 WHERE destination_id = ?1 AND state = 'pending'",
        )?
        .execute(params![id, enabled.then(now_ms)])?;
    tx.commit()?;
    Ok(Some(queued))
}

fn next_due_at(c: &Connection) -> rusqlite::Result<Option<i64>> {
    c.prepare_cached(
        "SELECT d.next_attempt_at FROM deliveries d
         JOIN destinations dst ON dst.id = d.destination_id
         WHERE d.state = 'pending' AND d.next_attempt_at IS NOT NULL
           AND dst.enabled = 1 AND dst.down_since IS NULL
         ORDER BY d.next_attempt_at LIMIT 1",
    )?
    .query_row([], |r| r.get(0))
    .optional()
}

/// 목적지로 가는 대기 중인 전달을 보류한다(next_attempt_at을 비운다).
/// 워커는 next_attempt_at이 있는 것만 보므로, 보류한 전달이 아무리 많아도 워커 쿼리에 걸리지 않는다.
fn hold_pending(c: &Connection, destination_id: i64) -> rusqlite::Result<usize> {
    c.prepare_cached(
        "UPDATE deliveries SET next_attempt_at = NULL
         WHERE destination_id = ?1 AND state = 'pending' AND next_attempt_at IS NOT NULL",
    )?
    .execute([destination_id])
}

/// 엔드포인트의 켜져 있는 목적지마다 전달 작업을 만들고 그 수를 돌려준다.
/// 응답 없음 상태인 목적지로 가는 것은 처음부터 보류해 둔다.
fn insert_deliveries(
    c: &Connection,
    event_id: i64,
    endpoint_id: i64,
    now: i64,
) -> rusqlite::Result<usize> {
    c.prepare_cached(
        "INSERT INTO deliveries (event_id, destination_id, next_attempt_at, created_at)
         SELECT ?1, id, CASE WHEN down_since IS NULL THEN ?3 END, ?3
         FROM destinations WHERE endpoint_id = ?2 AND enabled = 1 ORDER BY id",
    )?
    .execute(params![event_id, endpoint_id, now])
}

/// 워커가 가져갈 전달 한 건 (웹훅 내용은 따로 읽는다)
struct Due {
    delivery_id: i64,
    destination_id: i64,
    attempts: u32,
    error_responses: u32,
    max_retries: Option<u32>,
    url: String,
    event_id: i64,
}

fn webhook_from_row(r: &Row) -> rusqlite::Result<Webhook> {
    Ok(Webhook {
        method: r.get(0)?,
        path_and_query: r.get(1)?,
        headers: header_map(r.get_ref(2)?.as_blob()?),
        // SQLite가 읽어 둔 버퍼에서 바로 한 번만 복사한다.
        body: Bytes::copy_from_slice(r.get_ref(3)?.as_blob()?),
    })
}

fn destination_from_row(r: &Row) -> rusqlite::Result<Destination> {
    Ok(Destination {
        id: r.get(0)?,
        endpoint_id: r.get(1)?,
        url: r.get(2)?,
        enabled: r.get(3)?,
        max_retries: r.get(4)?,
        down_since: r.get(5)?,
        recover_token: r.get(6)?,
        created_at: r.get(7)?,
    })
}

fn event_summary_from_row(r: &Row) -> rusqlite::Result<EventSummary> {
    Ok(EventSummary {
        id: r.get(0)?,
        endpoint_id: r.get(1)?,
        endpoint_name: r.get(2)?,
        method: r.get(3)?,
        path: r.get(4)?,
        received_at: r.get(5)?,
        body_size: r.get(6)?,
        delivered: r.get(7)?,
        pending: r.get(8)?,
        failed: r.get(9)?,
    })
}

fn delivery_from_row(r: &Row) -> rusqlite::Result<DeliveryInfo> {
    Ok(DeliveryInfo {
        id: r.get(0)?,
        event_id: r.get(1)?,
        endpoint_name: r.get(2)?,
        destination_id: r.get(3)?,
        url: r.get(4)?,
        state: r.get(5)?,
        attempts: r.get(6)?,
        last_status: r.get(7)?,
        last_error: r.get(8)?,
        next_attempt_at: r.get(9)?,
        delivered_at: r.get(10)?,
        created_at: r.get(11)?,
        destination_down: r.get(12)?,
    })
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// 받은 헤더를 "name: value\n" 줄로 이어 붙여 저장할 형태로 만든다.
/// 헤더 값에는 줄바꿈이 들어갈 수 없으므로 그대로 이어 붙여도 된다.
pub fn encode_headers(headers: &HeaderMap) -> Vec<u8> {
    let len = headers
        .iter()
        .map(|(k, v)| k.as_str().len() + v.len() + 3)
        .sum();
    let mut out = Vec::with_capacity(len);
    for (name, value) in headers {
        out.extend_from_slice(name.as_str().as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(value.as_bytes());
        out.push(b'\n');
    }
    out
}

/// 저장한 헤더 묶음을 (이름, 값) 줄로 나눈다.
fn split_headers(raw: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> {
    raw.split(|&b| b == b'\n').filter_map(|line| {
        let pos = line.windows(2).position(|w| w == b": ")?;
        Some((&line[..pos], &line[pos + 2..]))
    })
}

/// 저장한 헤더를 목적지로 보낼 `HeaderMap`으로 되돌린다. 올바르지 않은 헤더는 건너뛴다.
fn header_map(raw: &[u8]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in split_headers(raw) {
        if let (Ok(name), Ok(value)) =
            (HeaderName::from_bytes(name), HeaderValue::from_bytes(value))
        {
            map.append(name, value);
        }
    }
    map
}

/// 패널에 보여 줄 헤더 목록
fn headers_for_display(raw: &[u8]) -> Vec<(String, String)> {
    split_headers(raw)
        .map(|(k, v)| {
            (
                String::from_utf8_lossy(k).into_owned(),
                String::from_utf8_lossy(v).into_owned(),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_roundtrip() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("application/json"));
        headers.append("x-signature", HeaderValue::from_static("sha256=abc: def"));
        headers.append("x-signature", HeaderValue::from_static("second"));
        headers.insert("x-empty", HeaderValue::from_static(""));
        let raw = encode_headers(&headers);
        assert_eq!(header_map(&raw), headers);
        assert_eq!(
            headers_for_display(&raw),
            [
                ("content-type", "application/json"),
                ("x-signature", "sha256=abc: def"),
                ("x-signature", "second"),
                ("x-empty", ""),
            ]
            .map(|(k, v)| (k.to_string(), v.to_string()))
        );
    }

    fn event() -> NewEvent {
        NewEvent {
            method: "POST".into(),
            path_and_query: String::new(),
            headers: Vec::new(),
            body: Bytes::from_static(b"x"),
        }
    }

    async fn destination(store: &Store, endpoint_id: i64, url: &str) -> Destination {
        store
            .add_destination(endpoint_id, url.into(), None, crate::random_hex(16))
            .await
            .unwrap()
            .unwrap()
    }

    async fn ingest(store: &Store, slug: &str) -> i64 {
        store.ingest(slug.into(), event()).await.unwrap().unwrap().0
    }

    async fn claim(store: &Store) -> Vec<Job> {
        let now = now_ms();
        store.claim_due(now, 10, now + 60_000).await.unwrap().jobs
    }

    #[tokio::test]
    async fn claim_leases_jobs_and_skips_disabled_destinations() {
        let store = Store::open_in_memory().unwrap();
        let ep = store.create_endpoint("a".into(), "a".into()).await.unwrap();
        let d1 = destination(&store, ep.id, "http://one").await;
        let d2 = destination(&store, ep.id, "http://two").await;
        ingest(&store, "a").await;
        store.set_destination_enabled(d2.id, false).await.unwrap();

        let jobs = claim(&store).await;
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].url, "http://one");
        // 잡아 둔 작업은 다시 나오지 않는다
        assert!(claim(&store).await.is_empty());

        // 다시 켜면 꺼 둔 동안 보류한 전달을 바로 보낸다
        store.set_destination_enabled(d2.id, true).await.unwrap();
        let jobs = claim(&store).await;
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].destination_id, d2.id);
        let _ = d1;
    }

    #[tokio::test]
    async fn fan_out_shares_one_copy_of_the_webhook() {
        let store = Store::open_in_memory().unwrap();
        let ep = store.create_endpoint("a".into(), "a".into()).await.unwrap();
        destination(&store, ep.id, "http://one").await;
        destination(&store, ep.id, "http://two").await;
        assert_eq!(
            store.ingest("a".into(), event()).await.unwrap().unwrap().1,
            2
        );
        assert_eq!(store.ingest("nope".into(), event()).await.unwrap(), None);

        let jobs = claim(&store).await;
        assert_eq!(jobs.len(), 2);
        assert!(Arc::ptr_eq(&jobs[0].webhook, &jobs[1].webhook));
        assert_eq!(jobs[0].webhook.body, Bytes::from_static(b"x"));
    }

    #[tokio::test]
    async fn unreachable_destination_holds_deliveries_until_alive() {
        let store = Store::open_in_memory().unwrap();
        let ep = store.create_endpoint("a".into(), "a".into()).await.unwrap();
        let d = destination(&store, ep.id, "http://one").await;
        ingest(&store, "a").await;
        ingest(&store, "a").await;

        // 하나를 보내 보다가 응답이 없었다. 함께 쌓여 있던 것도 보류된다.
        let now = now_ms();
        let job = store
            .claim_due(now, 1, now + 60_000)
            .await
            .unwrap()
            .jobs
            .remove(0);
        store
            .mark_unreachable(job.delivery_id, d.id, 1, "connect refused".into())
            .await
            .unwrap();
        // 응답 없음 상태에서는 새로 들어온 것도 보내지 않는다
        ingest(&store, "a").await;
        assert!(claim(&store).await.is_empty());
        assert_eq!(store.next_due().await.unwrap(), None);
        assert_eq!(store.stats().await.unwrap().down_destinations, 1);
        assert_eq!(store.stats().await.unwrap().pending, 3);

        assert_eq!(
            store
                .mark_alive_by_token(d.recover_token.clone())
                .await
                .unwrap(),
            Some((d.id, 3))
        );
        assert_eq!(claim(&store).await.len(), 3);
        assert_eq!(
            store.mark_alive_by_token("nope".into()).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn error_response_without_next_attempt_marks_failed() {
        let store = Store::open_in_memory().unwrap();
        let ep = store.create_endpoint("a".into(), "a".into()).await.unwrap();
        destination(&store, ep.id, "http://one").await;
        let event = ingest(&store, "a").await;
        let job = claim(&store).await.remove(0);
        store
            .mark_error_response(job.delivery_id, 1, 1, None, Some(500), "500".into())
            .await
            .unwrap();

        let stats = store.stats().await.unwrap();
        assert_eq!((stats.pending, stats.retrying, stats.failed), (0, 0, 1));
        // 다 보내지 못한 웹훅은 보관 기간이 지나도 지우지 않는다
        assert_eq!(store.prune(now_ms() + 1).await.unwrap(), 0);

        assert!(store.retry_now(job.delivery_id).await.unwrap());
        let detail = store.get_event(event, false).await.unwrap().unwrap();
        assert_eq!(detail.summary.pending, 1);
        assert_eq!(detail.body, None);
        assert_eq!(store.stats().await.unwrap().retrying, 1);
        assert_eq!(claim(&store).await.len(), 1);
    }

    #[tokio::test]
    async fn retry_waiting_delivery_is_not_due_until_its_time() {
        let store = Store::open_in_memory().unwrap();
        let ep = store.create_endpoint("a".into(), "a".into()).await.unwrap();
        destination(&store, ep.id, "http://one").await;
        ingest(&store, "a").await;
        let job = claim(&store).await.remove(0);
        let at = now_ms() + 60_000;
        store
            .mark_error_response(job.delivery_id, 1, 1, Some(at), Some(503), "503".into())
            .await
            .unwrap();
        assert!(claim(&store).await.is_empty());
        assert_eq!(store.next_due().await.unwrap(), Some(at));
        // 다 가져갔을 때는 그다음 보낼 시각도 함께 알려 준다
        let now = now_ms();
        assert_eq!(
            store.claim_due(now, 10, now).await.unwrap().next_due,
            Some(at)
        );
        let queue = store.list_undelivered(10).await.unwrap();
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].next_attempt_at, Some(at));
    }

    #[tokio::test]
    async fn prune_keeps_events_with_pending_deliveries() {
        let store = Store::open_in_memory().unwrap();
        let ep = store.create_endpoint("a".into(), "a".into()).await.unwrap();
        destination(&store, ep.id, "http://one").await;
        store.create_endpoint("b".into(), "b".into()).await.unwrap();
        let pending = ingest(&store, "a").await;
        let done = ingest(&store, "b").await;

        assert_eq!(store.prune(now_ms() + 1).await.unwrap(), 1);
        assert!(store.get_event(pending, true).await.unwrap().is_some());
        assert!(store.get_event(done, true).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn prune_deletes_in_batches() {
        let store = Store::open_in_memory().unwrap();
        store.create_endpoint("a".into(), "a".into()).await.unwrap();
        let n = PRUNE_BATCH * 2 + 7;
        for _ in 0..n {
            ingest(&store, "a").await;
        }
        assert_eq!(store.prune(now_ms() + 1).await.unwrap(), n);
        assert_eq!(store.stats().await.unwrap().events_24h, 0);
    }

    #[tokio::test]
    async fn event_detail_includes_headers_and_body_on_request() {
        let store = Store::open_in_memory().unwrap();
        store.create_endpoint("a".into(), "a".into()).await.unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-signature", HeaderValue::from_static("abc"));
        let id = store
            .ingest(
                "a".into(),
                NewEvent {
                    method: "PUT".into(),
                    path_and_query: "/p?q=1".into(),
                    headers: encode_headers(&headers),
                    body: Bytes::from_static(b"{\"a\":1}"),
                },
            )
            .await
            .unwrap()
            .unwrap()
            .0;
        let e = store.get_event(id, true).await.unwrap().unwrap();
        assert_eq!(e.headers, [("x-signature".to_string(), "abc".to_string())]);
        assert_eq!(e.body.as_deref(), Some("{\"a\":1}"));
        assert_eq!(e.summary.body_size, 7);
        assert_eq!(e.summary.path, "/p?q=1");
        assert_eq!(store.list_events(None, None, 10).await.unwrap().len(), 1);
        assert_eq!(
            store.list_events(Some(999), None, 10).await.unwrap().len(),
            0
        );
    }

    #[tokio::test]
    async fn relaxed_writes_skip_fsync_and_durable_writes_restore_it() {
        let store = Store::open_in_memory().unwrap();
        let sync = || store.read(|c| c.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0)));
        assert_eq!(sync().await.unwrap(), 2); // FULL
        store.claim_due(0, 1, 0).await.unwrap();
        assert_eq!(sync().await.unwrap(), 1); // NORMAL
        store.create_endpoint("a".into(), "a".into()).await.unwrap();
        assert_eq!(sync().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn close_finishes_queued_work_then_refuses_more() {
        let store = Store::open_in_memory().unwrap();
        let create = store.create_endpoint("a".into(), "a".into());
        let (created, ()) = tokio::join!(create, store.close());
        assert!(created.is_ok());
        assert!(store.ping().await.is_err());
    }

    /// 0번 스키마(처음 버전)로 만든 DB
    fn v0_database() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE endpoints (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL,
                 slug TEXT NOT NULL UNIQUE, created_at INTEGER NOT NULL);
             CREATE TABLE destinations (id INTEGER PRIMARY KEY AUTOINCREMENT, endpoint_id INTEGER NOT NULL,
                 url TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL);
             CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, endpoint_id INTEGER NOT NULL,
                 method TEXT NOT NULL, path_and_query TEXT NOT NULL, headers BLOB NOT NULL,
                 body BLOB NOT NULL, received_at INTEGER NOT NULL);
             CREATE TABLE deliveries (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER NOT NULL,
                 destination_id INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
                 attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at INTEGER, last_status INTEGER,
                 last_error TEXT, delivered_at INTEGER, created_at INTEGER NOT NULL);
             CREATE INDEX idx_deliveries_event ON deliveries (event_id);
             CREATE INDEX idx_deliveries_destination ON deliveries (destination_id);
             INSERT INTO endpoints VALUES (1, 'a', 'a', 0);
             INSERT INTO destinations (endpoint_id, url, created_at) VALUES (1, 'http://x', 0);",
        )
        .unwrap();
        c
    }

    #[tokio::test]
    async fn migrates_v0_database() {
        let store = Store::start(v0_database()).unwrap();
        let (token, max): (String, Option<u32>) = store
            .read(|c| {
                c.query_row(
                    "SELECT recover_token, max_retries FROM destinations",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
            })
            .await
            .unwrap();
        assert_eq!(token.len(), 32);
        assert_eq!(max, None);
    }

    #[tokio::test]
    async fn migration_v2_holds_deliveries_of_down_destinations() {
        let c = v0_database();
        // 1번 스키마까지 올리고, 응답 없음 상태인 목적지로 가는 대기 중 전달을 만든다.
        migrate(&c).unwrap();
        c.execute_batch(
            "PRAGMA user_version = 1;
             DROP INDEX idx_deliveries_event_state; DROP INDEX idx_deliveries_destination_state;
             DROP INDEX idx_deliveries_delivered_at; DROP INDEX idx_deliveries_retrying;
             DROP INDEX idx_events_received_at;
             CREATE INDEX idx_deliveries_event ON deliveries (event_id);
             CREATE INDEX idx_deliveries_destination ON deliveries (destination_id);
             UPDATE destinations SET down_since = 1;
             INSERT INTO events (endpoint_id, method, path_and_query, headers, body, received_at)
                 VALUES (1, 'POST', '', x'', x'', 5);
             INSERT INTO deliveries (event_id, destination_id, next_attempt_at, created_at)
                 VALUES (1, 1, 5, 5);",
        )
        .unwrap();
        let store = Store::start(c).unwrap();
        let (version, next, indexes): (i64, Option<i64>, Vec<String>) = store
            .read(|c| {
                Ok((
                    c.query_row("PRAGMA user_version", [], |r| r.get(0))?,
                    c.query_row("SELECT next_attempt_at FROM deliveries", [], |r| r.get(0))?,
                    c.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx_%' ORDER BY name")?
                        .query_map([], |r| r.get(0))?
                        .collect::<rusqlite::Result<_>>()?,
                ))
            })
            .await
            .unwrap();
        assert_eq!(version, 2);
        assert_eq!(next, None);
        assert!(!indexes.contains(&"idx_deliveries_event".to_string()));
        assert!(indexes.contains(&"idx_events_received_at".to_string()));

        // 복구 알림이 오면 보류했던 전달을 보낸다
        assert_eq!(store.mark_destination_alive(1).await.unwrap(), Some(1));
        assert_eq!(claim(&store).await.len(), 1);
    }
}
