//! 저장된 전달 작업을 목적지마다 보내는 백그라운드 작업

use std::{sync::Arc, time::Duration};

use tokio::sync::{Notify, Semaphore};
use tracing::{debug, info, warn};

use crate::{
    forwarder::Forwarder,
    store::{Job, Store, now_ms},
};

/// 새 웹훅이 들어오지 않아도 이 간격마다 한 번은 DB를 다시 본다.
const MAX_IDLE: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
pub struct Backoff {
    pub min: Duration,
    pub max: Duration,
}

impl Backoff {
    /// `attempts`번 실패한 뒤 다음 시도까지 기다릴 시간. 실패할 때마다 두 배로 늘어난다.
    pub fn delay(&self, attempts: u32) -> Duration {
        let factor = 2u32.saturating_pow(attempts.saturating_sub(1));
        self.min.saturating_mul(factor).min(self.max)
    }
}

#[derive(Clone)]
pub struct Worker {
    pub store: Store,
    pub forwarder: Forwarder,
    pub backoff: Backoff,
    /// 한 번의 요청이 끝나기 전에 같은 작업을 다시 집어가지 않도록 잡아 두는 시간
    pub lease: Duration,
    pub concurrency: usize,
    pub wake: Arc<Notify>,
}

impl Worker {
    pub async fn run(self) {
        let permits = Arc::new(Semaphore::new(self.concurrency));
        loop {
            // 보낼 자리가 하나라도 날 때까지 기다린 뒤, 남은 자리만큼 작업을 가져온다.
            let first = permits
                .clone()
                .acquire_owned()
                .await
                .expect("semaphore closed");
            let limit = 1 + permits.available_permits();
            let now = now_ms();
            // 자러 갈지, 간다면 언제 깰지. 다 채워 가져왔으면 바로 다음 것을 가져오러 간다.
            let (jobs, sleep_until) = match self
                .store
                .claim_due(now, limit, now + self.lease.as_millis() as i64)
                .await
            {
                Ok(claimed) => {
                    // 달라는 만큼 다 못 받았으면 지금 보낼 것은 다 가져온 것이다.
                    let drained = claimed.jobs.len() < limit;
                    (claimed.jobs, drained.then_some(claimed.next_due))
                }
                Err(e) => {
                    warn!("failed to fetch delivery jobs: {e:#}");
                    (Vec::new(), Some(Some(now_ms() + 1000)))
                }
            };

            let mut first = Some(first);
            for job in jobs {
                let permit = match first.take() {
                    Some(p) => p,
                    None => permits
                        .clone()
                        .acquire_owned()
                        .await
                        .expect("semaphore closed"),
                };
                let worker = self.clone();
                tokio::spawn(async move {
                    let rescheduled = worker.deliver(job).await;
                    drop(permit);
                    // 재시도 시각이 새로 잡혔으면 지금 자고 있는 시간보다 이를 수 있으니 다시 계산하게 깨운다.
                    if rescheduled {
                        worker.wake.notify_one();
                    }
                });
            }
            drop(first);

            if let Some(next_due) = sleep_until {
                self.sleep_until(next_due).await;
            }
        }
    }

    /// 다음으로 보낼 시각까지(없으면 `MAX_IDLE` 동안) 자다가, 새로 보낼 것이 생기면 깬다.
    async fn sleep_until(&self, next_due: Option<i64>) {
        let sleep_for = match next_due {
            Some(at) => Duration::from_millis((at - now_ms()).max(0) as u64).min(MAX_IDLE),
            None => MAX_IDLE,
        };
        // 그새 보낼 시각이 된 작업이 있어도 너무 바쁘게 돌지 않도록 아주 잠깐은 쉰다.
        let sleep_for = sleep_for.max(Duration::from_millis(10));
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = self.wake.notified() => {}
        }
    }

    /// 한 번 보내 보고 결과를 남긴다. 재시도 시각을 새로 잡았으면 `true`.
    async fn deliver(&self, job: Job) -> bool {
        let attempts = job.attempts + 1;
        let mut rescheduled = false;
        let result = match self.forwarder.send(&job.url, &job.webhook).await {
            Ok(status) => {
                if attempts > 1 {
                    info!(
                        delivery = job.delivery_id,
                        attempts,
                        url = %job.url,
                        "redelivery succeeded"
                    );
                } else {
                    debug!(delivery = job.delivery_id, url = %job.url, "delivered");
                }
                self.store
                    .mark_delivered(job.delivery_id, attempts, status)
                    .await
            }
            Err(err) if err.unreachable => {
                // 응답이 아예 없으면 다시 두드리지 않고, 목적지가 살아났다고 알려줄 때까지 쌓아 둔다.
                warn!(
                    delivery = job.delivery_id,
                    url = %job.url,
                    "destination unreachable, holding until recovery notice: {}",
                    err.message
                );
                self.store
                    .mark_unreachable(job.delivery_id, job.destination_id, attempts, err.message)
                    .await
            }
            Err(err) => {
                // 에러로 응답한 경우만 정해진 횟수까지 다시 보낸다. 첫 응답은 재시도가 아니므로 세지 않는다.
                let error_responses = job.error_responses + 1;
                let retries_used = error_responses - 1;
                let next_attempt_at = match job.max_retries {
                    Some(max) if retries_used >= max => {
                        warn!(
                            delivery = job.delivery_id,
                            url = %job.url,
                            "gave up after {max} retries: {}",
                            err.message
                        );
                        None
                    }
                    _ => {
                        let delay = self.backoff.delay(error_responses);
                        warn!(
                            delivery = job.delivery_id,
                            attempts,
                            url = %job.url,
                            "delivery failed, retrying in {:.1}s: {}",
                            delay.as_secs_f32(),
                            err.message
                        );
                        rescheduled = true;
                        Some(now_ms() + delay.as_millis() as i64)
                    }
                };
                self.store
                    .mark_error_response(
                        job.delivery_id,
                        attempts,
                        error_responses,
                        next_attempt_at,
                        err.status,
                        err.message,
                    )
                    .await
            }
        };
        if let Err(e) = result {
            // 상태를 못 남겨도 잡아 둔 시간이 지나면 다시 보내므로 웹훅은 사라지지 않는다.
            warn!(
                delivery = job.delivery_id,
                "failed to save delivery state: {e:#}"
            );
        }
        rescheduled
    }
}

/// 다 보낸 지 오래된 웹훅 기록을 주기적으로 지운다.
pub async fn prune_loop(store: Store, retention: Duration) {
    let mut tick = tokio::time::interval(Duration::from_secs(60 * 60));
    loop {
        tick.tick().await;
        match store.prune(now_ms() - retention.as_millis() as i64).await {
            Ok(0) => {}
            Ok(n) => info!("pruned {n} old webhook records"),
            Err(e) => warn!("failed to prune webhook records: {e:#}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_and_caps() {
        let b = Backoff {
            min: Duration::from_secs(1),
            max: Duration::from_secs(10),
        };
        assert_eq!(b.delay(1), Duration::from_secs(1));
        assert_eq!(b.delay(2), Duration::from_secs(2));
        assert_eq!(b.delay(4), Duration::from_secs(8));
        assert_eq!(b.delay(5), Duration::from_secs(10));
        assert_eq!(b.delay(1000), Duration::from_secs(10));
    }
}
