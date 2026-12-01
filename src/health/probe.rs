//! Background upstream health probing, Prometheus/OTel gauge recording, and readiness transition logging.

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::{Either, OptionFuture};
use futures_util::stream::{self, StreamExt};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::config::{HealthMode, HealthPolicy, PolledHealth};
use crate::metrics::{HealthGauge, ServerMetrics};
use crate::state::{ClProbeTarget, CoreState};
use crate::transport::{HttpTarget, ProxyClient};

use super::cl::{cl_peer_count, cl_syncing_status};
use super::el::el_batch_detect;
use super::eval::{
    ClProbe, ClSyncEval, ElSyncEval, LocalErrorGate, LocalProbe, Probe, ReadinessEval,
    RetainedCount, RetainedLocal, eval_cl_syncing, eval_el_syncing, evaluate_readiness_at,
    now_unix,
};
use super::fetch::ProbeTarget;
use super::reference::{ReferencePoller, ReferenceProbe};

/// Source of readiness and health data for `/healthz`, `/readyz`, and `node_health`.
pub(crate) enum HealthSource {
    /// `--trust-upstream`: no background poller, `watch` channel, or policy is allocated.
    Trusted,
    /// Active background polling feeding snapshots via `watch`.
    Polled {
        rx: watch::Receiver<Probe>,
        policy: HealthPolicy,
    },
}

impl HealthSource {
    pub(crate) fn startup_message(&self) -> &'static str {
        match self {
            Self::Trusted => "upstreams configured (trusted)",
            Self::Polled { rx, .. } if rx.borrow().has_errors() => {
                "upstreams configured (initial probe degraded)"
            }
            Self::Polled { .. } => "upstreams connected",
        }
    }
}

struct PollObserver {
    policy: HealthPolicy,
    /// Previous readiness; starts `true` so a healthy first poll stays quiet and an
    /// unhealthy first poll logs `"not ready"` once (mathematically equivalent to `None`).
    was_ready: bool,
    /// True once `net_peerCount` has succeeded at least once; keeps unsupported `-32601`
    /// EL peer gauges unregistered across outages without coupling to Prometheus storage.
    el_peers_supported: bool,
}

impl PollObserver {
    const fn new(policy: HealthPolicy) -> Self {
        Self {
            policy,
            was_ready: true,
            el_peers_supported: false,
        }
    }

    fn observe(&mut self, metrics: &ServerMetrics, probe: &Probe, now: Option<u64>) {
        let eval = evaluate_readiness_at(self.policy, probe, || now);
        let ready = eval.is_ready();
        let status = if ready { "ready" } else { "not_ready" };
        debug!(status, "health poll");

        self.record_metrics(metrics, probe, eval);

        match (std::mem::replace(&mut self.was_ready, ready), ready) {
            (false, true) => info!("readiness recovered"),
            (true, false) => {
                warn!(
                    el_syncing = %eval.el_sync,
                    cl_syncing = eval.cl_sync.map(display),
                    el_reference_lag = eval.el_reference_lag.map(display),
                    el_block = eval.el_block_fresh.map(display),
                    cl_slot = eval.cl_slot_fresh.map(display),
                    "not ready"
                );
            }
            _ => {}
        }
    }

    fn log_retained_error(&self, local: &LocalProbe, retained: RetainedLocal) {
        let el_error = retained.el.map(|_| eval_el_syncing(&local.el, None));
        let cl_error = retained
            .cl
            .and(local.cl.as_ref())
            .map(|cl| eval_cl_syncing(&cl.status, None));
        let failures = RetainedCount {
            streak: retained.streak,
            threshold: self.policy.readyz_error_threshold,
        };
        warn!(
            %failures,
            el_error = el_error.map(display),
            cl_error = cl_error.map(display),
            "transient health probe error (readiness retained)"
        );
    }

    fn record_metrics(&mut self, metrics: &ServerMetrics, probe: &Probe, eval: ReadinessEval<'_>) {
        use HealthGauge as G;
        let local = &probe.local;

        metrics.set_health(G::ElHealth, f64::from(eval.el_sync.is_ok()));
        // An unsupported `net_peerCount` (`-32601`) leaves the gauge unset; a failed call
        // drops it to 0 only if a previous reading proved the EL supports it.
        match local.el.as_ref().and_then(|batch| batch.peers.as_ref()) {
            Ok(Some(peers)) => {
                self.el_peers_supported = true;
                metrics.set_health(G::ElPeers, *peers as f64);
            }
            Err(_) if self.el_peers_supported => metrics.set_health(G::ElPeers, 0.0),
            Ok(None) | Err(_) => {}
        }
        let el_distance = match eval.el_sync {
            ElSyncEval::SyncingProgress { distance, .. } => distance as f64,
            _ => 0.0,
        };
        metrics.set_health(G::ElSyncDistance, el_distance);
        if let Ok(block) = local.el.as_ref().and_then(|batch| batch.block.as_ref()) {
            metrics.set_health(G::ElBlockNumber, block.number as f64);
        }

        if let Some(cl) = &local.cl {
            metrics.set_health(
                G::ClHealth,
                f64::from(eval.cl_sync.is_some_and(ClSyncEval::is_ok)),
            );
            metrics.set_health(G::ClPeers, cl.peers.as_ref().map_or(0.0, |&p| p as f64));
            let effective_cl = cl
                .status
                .as_ref()
                .ok()
                .copied()
                .or_else(|| probe.retained.and_then(|r| r.cl));
            metrics.set_health(
                G::ClSyncDistance,
                effective_cl.map_or(0.0, |s| s.sync_distance as f64),
            );
            if let Ok(status) = &cl.status {
                metrics.set_health(G::ClSlotNumber, status.head_slot as f64);
            }
        }

        if let Some(reference) = probe.reference.as_deref() {
            metrics.set_health(G::ReferenceHealth, f64::from(reference.state.is_healthy()));
            if let Some(sample) = reference.state.sample() {
                metrics.set_health(G::ReferenceBlockNumber, sample.block_number as f64);
                metrics.set_health(G::ReferenceBlockLag, sample.block_lag as f64);
            }
        }
    }
}

struct Publisher {
    tx: watch::Sender<Probe>,
    gate: LocalErrorGate,
    observer: PollObserver,
}

impl Publisher {
    fn new(
        policy: HealthPolicy,
        local: Arc<LocalProbe>,
        reference: Option<Arc<ReferenceProbe>>,
        metrics: &ServerMetrics,
        now: impl FnOnce() -> Option<u64>,
    ) -> (Self, watch::Receiver<Probe>) {
        let mut gate = LocalErrorGate::new();
        let mut observer = PollObserver::new(policy);
        let now_val = policy.strict.and_then(|_| now());
        let retained = gate.on_local_poll(&local, reference.as_deref(), policy, now_val);
        let initial = Probe {
            local,
            reference,
            retained,
        };
        observer.observe(metrics, &initial, now_val);
        let (tx, rx) = watch::channel(initial);
        (Self { tx, gate, observer }, rx)
    }

    fn publish_local(
        &mut self,
        metrics: &ServerMetrics,
        local: Arc<LocalProbe>,
        now: impl FnOnce() -> Option<u64>,
    ) {
        let policy = self.observer.policy;
        let reference = self.tx.borrow().reference.clone();
        let now_val = policy.strict.and_then(|_| now());
        let retained = self
            .gate
            .on_local_poll(&local, reference.as_deref(), policy, now_val);
        let probe = Probe {
            local,
            reference,
            retained,
        };
        self.observer.observe(metrics, &probe, now_val);
        if let Some(retained) = probe.retained {
            self.observer.log_retained_error(&probe.local, retained);
        }
        // `CoreState` holds a receiver and the poller task holds `Arc<CoreState>`.
        self.tx.send_replace(probe);
    }

    fn publish_reference(
        &mut self,
        metrics: &ServerMetrics,
        reference: Arc<ReferenceProbe>,
        now: impl FnOnce() -> Option<u64>,
    ) {
        let policy = self.observer.policy;
        let local = Arc::clone(&self.tx.borrow().local);
        let now_val = policy.strict.and_then(|_| now());
        let retained = self
            .gate
            .on_reference_poll(&local, &reference, policy, now_val);
        let probe = Probe {
            local,
            reference: Some(reference),
            retained,
        };
        self.observer.observe(metrics, &probe, now_val);
        self.tx.send_replace(probe);
    }
}

pub(crate) struct HealthPoller {
    publisher: Publisher,
    interval: Duration,
    timeout: Duration,
    reference: Option<ReferencePoller>,
}

/// Warm the initial health snapshot (when `mode` is `HealthMode::Polled`) before
/// constructing `watch::channel`, eliminating any unreachable `Pending` state.
pub(crate) async fn warm(
    mode: HealthMode,
    client: &ProxyClient,
    el: &HttpTarget,
    cl: Option<&ClProbeTarget>,
    metrics: &ServerMetrics,
) -> (HealthSource, Option<HealthPoller>) {
    let HealthMode::Polled(polled) = mode else {
        return (HealthSource::Trusted, None);
    };
    let PolledHealth {
        interval,
        timeout,
        policy,
        reference,
    } = *polled;
    let mut reference = reference.map(ReferencePoller::new);
    let el_probe = ProbeTarget::from_target(client, el, timeout);
    let ref_fut = reference.as_mut().map(|poller| poller.poll_once(el_probe));
    let (local, ref_probe) = tokio::join!(
        probe_local(client, el, cl, timeout),
        OptionFuture::from(ref_fut),
    );
    let (publisher, rx) = Publisher::new(policy, local, ref_probe, metrics, now_unix);
    (
        HealthSource::Polled { rx, policy },
        Some(HealthPoller {
            publisher,
            interval,
            timeout,
            reference,
        }),
    )
}

impl HealthPoller {
    pub(crate) fn spawn(
        self,
        state: Arc<CoreState>,
        shutdown: crate::lifecycle::Shutdown,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = shutdown.deadline() => {}
                () = self.run(state) => {}
            }
        })
    }

    /// Refresh the shared [`Probe`] on two independent cadences. Each sleeps its own
    /// interval after a completed poll, so a slow upstream gets a full breather and a
    /// shorter reference interval never delays local polling. Both cadences run
    /// concurrently as streams and publish through `&mut Publisher` one at a time.
    async fn run(self, state: Arc<CoreState>) {
        let Self {
            mut publisher,
            interval,
            timeout,
            reference,
        } = self;
        let state = &*state;
        let local = stream::unfold((), move |()| async move {
            tokio::time::sleep(interval).await;
            let probe = probe_local(&state.client, &state.el, state.cl.as_ref(), timeout).await;
            Some((Either::Left(probe), ()))
        });
        let references = match reference {
            None => Either::Left(stream::empty()),
            Some(poller) => Either::Right(stream::unfold(poller, move |mut poller| async move {
                tokio::time::sleep(poller.interval()).await;
                let probe = poller
                    .poll_once(ProbeTarget::from_target(&state.client, &state.el, timeout))
                    .await;
                Some((Either::Right(probe), poller))
            })),
        };
        let mut updates = std::pin::pin!(stream::select(local, references));
        while let Some(update) = updates.next().await {
            match update {
                Either::Left(local) => publisher.publish_local(&state.metrics, local, now_unix),
                Either::Right(reference) => {
                    publisher.publish_reference(&state.metrics, reference, now_unix);
                }
            }
        }
    }
}

/// Query local EL (and CL when configured) signals once. Each call is bounded by
/// `--health-timeout`; failures land in the result rather than aborting.
async fn probe_local(
    client: &ProxyClient,
    el: &HttpTarget,
    cl: Option<&ClProbeTarget>,
    timeout: Duration,
) -> Arc<LocalProbe> {
    let el_target = ProbeTarget::from_target(client, el, timeout);
    let (el, cl) = match cl {
        Some(cl) => {
            let target = |uri| ProbeTarget::new(client, &cl.beacon, uri, timeout);
            // Independent upstreams share one poll; a slow EL does not delay CL calls.
            // EL still uses one batch request and owns transport detection.
            let (el, status, peers) = tokio::join!(
                el_batch_detect(el_target),
                cl_syncing_status(target(&cl.probe_uris.syncing)),
                cl_peer_count(target(&cl.probe_uris.peer_count)),
            );
            (el, Some(ClProbe { status, peers }))
        }
        None => (el_batch_detect(el_target).await, None),
    };
    Arc::new(LocalProbe { el, cl })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::*;
    use crate::health::el::{ElBatchResult, ElBlockResult, ElSyncingResult};
    use crate::health::fetch::HealthError;
    use crate::health::reference::{ReferenceSample, ReferenceState};

    const DEFAULT_POLICY: HealthPolicy = HealthPolicy {
        el_max_reference_lag: 1,
        readyz_error_threshold: NonZeroU32::MIN,
        strict: None,
        slot_clock: None,
    };

    struct LogSink(Arc<std::sync::Mutex<String>>);

    impl std::io::Write for LogSink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap()
                .push_str(&String::from_utf8_lossy(buf));
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn el_only_probe_metrics_omit_cl_reference_and_unsupported_peer_gauges() {
        let probe = Probe {
            local: Arc::new(LocalProbe {
                el: Ok(ElBatchResult {
                    syncing: Ok(ElSyncingResult::Synced),
                    peers: Ok(None),
                    block: Ok(ElBlockResult {
                        number: 50,
                        timestamp: 1_700_000_000,
                    }),
                }),
                cl: None,
            }),
            reference: None,
            retained: None,
        };
        let metrics = ServerMetrics::disabled();
        let mut observer = PollObserver::new(DEFAULT_POLICY);
        let mut record = |p: &Probe| {
            observer.record_metrics(
                &metrics,
                p,
                evaluate_readiness_at(DEFAULT_POLICY, p, || {
                    panic!("non-strict evaluation must not read the clock")
                }),
            )
        };
        // A transient outage before/around `-32601` must never register or pin `ElPeers` at 0.
        let outage = Probe {
            local: Arc::new(LocalProbe {
                el: Err(HealthError::Timeout),
                cl: None,
            }),
            reference: None,
            retained: None,
        };
        record(&outage);
        record(&probe);

        let rendered = metrics.render_prometheus();
        assert!(rendered.contains("ethonyx_upstream_block_number 50"));
        assert!(!rendered.contains("layer=\"cl\""));
        assert!(!rendered.contains("ethonyx_upstream_slot_number"));
        assert!(!rendered.contains("ethonyx_upstream_peers"));
        assert!(!rendered.contains("ethonyx_reference_"));

        // Once an EL proves `net_peerCount` support, a subsequent outage still drops it to 0.
        let with_peers = Probe {
            local: Arc::new(LocalProbe {
                el: Ok(ElBatchResult {
                    syncing: Ok(ElSyncingResult::Synced),
                    peers: Ok(Some(12)),
                    block: Ok(ElBlockResult {
                        number: 51,
                        timestamp: 1_700_000_001,
                    }),
                }),
                cl: None,
            }),
            reference: None,
            retained: None,
        };
        record(&with_peers);
        assert!(
            metrics
                .render_prometheus()
                .contains("ethonyx_upstream_peers{layer=\"el\"} 12")
        );
        record(&outage);
        assert!(
            metrics
                .render_prometheus()
                .contains("ethonyx_upstream_peers{layer=\"el\"} 0")
        );
    }

    #[test]
    fn readiness_is_logged_once_per_transition_and_a_healthy_start_is_quiet() {
        let log = Arc::new(std::sync::Mutex::new(String::new()));
        let sink = Arc::clone(&log);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || LogSink(Arc::clone(&sink)))
            .finish();
        let logged = || {
            let text = log.lock().unwrap();
            (
                text.matches("not ready").count(),
                text.matches("readiness recovered").count(),
            )
        };
        let local_at = |syncing, timestamp| {
            Arc::new(LocalProbe {
                el: Ok(ElBatchResult {
                    syncing: Ok(syncing),
                    peers: Ok(None),
                    block: Ok(ElBlockResult {
                        number: 50,
                        timestamp,
                    }),
                }),
                cl: None,
            })
        };
        let local = |syncing| local_at(syncing, 1_700_000_000);
        let no_clock =
            || -> Option<u64> { panic!("non-strict observation must not read the clock") };
        let strict_policy = HealthPolicy {
            strict: Some(crate::config::StrictFreshness {
                el_max_block_age_secs: 60,
                cl_max_slot_age_secs: 60,
            }),
            ..DEFAULT_POLICY
        };
        let metrics = ServerMetrics::disabled();

        tracing::subscriber::with_default(subscriber, || {
            tracing::callsite::rebuild_interest_cache();
            let (mut healthy_start, _rx) = Publisher::new(
                DEFAULT_POLICY,
                local(ElSyncingResult::Synced),
                None,
                &metrics,
                no_clock,
            );
            assert_eq!(logged(), (0, 0), "a healthy first poll stays quiet");
            healthy_start.publish_local(&metrics, local(ElSyncingResult::SyncingBool), no_clock);
            healthy_start.publish_local(&metrics, local(ElSyncingResult::SyncingBool), no_clock);
            assert_eq!(logged(), (1, 0), "one warning per degradation");
            healthy_start.publish_local(&metrics, local(ElSyncingResult::Synced), no_clock);
            healthy_start.publish_local(&metrics, local(ElSyncingResult::Synced), no_clock);
            assert_eq!(logged(), (1, 1), "one notice per recovery");

            let (_degraded_start, _rx2) = Publisher::new(
                DEFAULT_POLICY,
                local(ElSyncingResult::SyncingBool),
                None,
                &metrics,
                no_clock,
            );
            assert_eq!(
                logged(),
                (2, 1),
                "a degraded first poll is reported at once"
            );

            // Deterministic `--readyz-strict` transitions across the exact 60s/61s freshness boundary.
            const TS: u64 = 1_700_000_000;
            let (mut strict, _rx3) = Publisher::new(
                strict_policy,
                local_at(ElSyncingResult::Synced, TS),
                None,
                &metrics,
                || Some(TS + 60),
            );
            assert_eq!(
                logged(),
                (2, 1),
                "strict fresh boundary (age == 60) stays quiet"
            );
            strict.publish_local(&metrics, local_at(ElSyncingResult::Synced, TS), || {
                Some(TS + 61)
            });
            strict.publish_local(&metrics, local_at(ElSyncingResult::Synced, TS), || {
                Some(TS + 62)
            });
            assert_eq!(logged(), (3, 1), "strict stale transition logs once");
            strict.publish_local(&metrics, local_at(ElSyncingResult::Synced, TS + 5), || {
                Some(TS + 65)
            });
            assert_eq!(logged(), (3, 2), "strict freshness recovery logs once");
        });
    }

    #[test]
    fn transient_error_retention_logs_warning_keeps_gauge_and_ignores_reference_ticks() {
        let log = Arc::new(std::sync::Mutex::new(String::new()));
        let sink = Arc::clone(&log);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || LogSink(Arc::clone(&sink)))
            .finish();
        let counts = || {
            let text = log.lock().unwrap();
            (
                text.matches("transient health probe error (readiness retained)")
                    .count(),
                text.matches("not ready").count(),
                text.matches("readiness recovered").count(),
            )
        };
        let policy = HealthPolicy {
            readyz_error_threshold: NonZeroU32::new(2).unwrap(),
            ..DEFAULT_POLICY
        };
        let synced = |number| {
            Arc::new(LocalProbe {
                el: Ok(ElBatchResult {
                    syncing: Ok(ElSyncingResult::Synced),
                    peers: Ok(Some(6)),
                    block: Ok(ElBlockResult {
                        number,
                        timestamp: 1_700_000_000,
                    }),
                }),
                cl: None,
            })
        };
        let rpc_err = || {
            Arc::new(LocalProbe {
                el: Ok(ElBatchResult {
                    syncing: Ok(ElSyncingResult::Synced),
                    peers: Ok(Some(6)),
                    block: Err(HealthError::Rpc("tx not found".into())),
                }),
                cl: None,
            })
        };
        let ref_ok = || {
            Arc::new(ReferenceProbe {
                state: ReferenceState::Active(ReferenceSample {
                    block_number: 50,
                    block_lag: 0,
                }),
                errors: Vec::new(),
            })
        };
        let no_clock =
            || -> Option<u64> { panic!("non-strict observation must not read the clock") };
        let metrics = ServerMetrics::disabled();

        tracing::subscriber::with_default(subscriber, || {
            tracing::callsite::rebuild_interest_cache();
            let (mut pub_, rx) =
                Publisher::new(policy, synced(50), Some(ref_ok()), &metrics, no_clock);
            assert_eq!(counts(), (0, 0, 0));
            assert!(
                metrics
                    .render_prometheus()
                    .contains("ethonyx_upstream_health_status{layer=\"el\"} 1")
            );

            // 1st transient EL RPC error logs a transient warning, keeps gauge at 1, and retains readiness.
            pub_.publish_local(&metrics, rpc_err(), no_clock);
            assert_eq!(counts(), (1, 0, 0));
            assert!(rx.borrow().retained.is_some());
            assert!(
                metrics
                    .render_prometheus()
                    .contains("ethonyx_upstream_health_status{layer=\"el\"} 1")
            );
            {
                let text = log.lock().unwrap();
                assert!(
                    text.contains("1/2"),
                    "expected failure ratio in log: {text}"
                );
                assert!(
                    text.contains("eth_getBlockByNumber: rpc error: tx not found"),
                    "expected raw EL error in log: {text}"
                );
            }

            // Reference ticks must neither advance streak nor re-emit the transient warning.
            pub_.publish_reference(&metrics, ref_ok(), no_clock);
            assert_eq!(counts(), (1, 0, 0));
            assert_eq!(rx.borrow().retained.unwrap().streak.get(), 1);

            // Immediate recovery stays quiet (no spurious `readiness recovered`).
            pub_.publish_local(&metrics, synced(51), no_clock);
            assert_eq!(counts(), (1, 0, 0));
            assert!(rx.borrow().retained.is_none());

            // Two consecutive errors degrade to `not ready` on the 2nd poll and drop gauge to 0.
            pub_.publish_local(&metrics, rpc_err(), no_clock);
            assert_eq!(counts(), (2, 0, 0));
            pub_.publish_local(&metrics, rpc_err(), no_clock);
            assert_eq!(counts(), (2, 1, 0));
            assert!(rx.borrow().retained.is_none());
            assert!(
                metrics
                    .render_prometheus()
                    .contains("ethonyx_upstream_health_status{layer=\"el\"} 0")
            );

            // Recovery after true degradation logs `readiness recovered` once and restores gauge to 1.
            pub_.publish_local(&metrics, synced(52), no_clock);
            assert_eq!(counts(), (2, 1, 1));
            assert!(
                metrics
                    .render_prometheus()
                    .contains("ethonyx_upstream_health_status{layer=\"el\"} 1")
            );

            // Reference lag arriving during active retention disarms, logs `not ready`, and drops EL gauge.
            pub_.publish_local(&metrics, rpc_err(), no_clock);
            assert_eq!(counts(), (3, 1, 1));
            assert!(rx.borrow().retained.is_some());
            let ref_lag = Arc::new(ReferenceProbe {
                state: ReferenceState::Active(ReferenceSample {
                    block_number: 60,
                    block_lag: 5,
                }),
                errors: Vec::new(),
            });
            pub_.publish_reference(&metrics, ref_lag, no_clock);
            assert_eq!(counts(), (3, 2, 1));
            assert!(rx.borrow().retained.is_none());
            assert!(
                metrics
                    .render_prometheus()
                    .contains("ethonyx_upstream_health_status{layer=\"el\"} 0")
            );
        });
    }

    #[test]
    fn cl_transient_error_retention_logs_cl_error_and_preserves_cl_gauges() {
        use crate::health::cl::ClStatus;

        let log = Arc::new(std::sync::Mutex::new(String::new()));
        let sink = Arc::clone(&log);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || LogSink(Arc::clone(&sink)))
            .finish();
        let policy = HealthPolicy {
            readyz_error_threshold: NonZeroU32::new(2).unwrap(),
            ..DEFAULT_POLICY
        };
        let dual = |cl_status: Result<ClStatus, HealthError>| {
            Arc::new(LocalProbe {
                el: Ok(ElBatchResult {
                    syncing: Ok(ElSyncingResult::Synced),
                    peers: Ok(Some(6)),
                    block: Ok(ElBlockResult {
                        number: 50,
                        timestamp: 1_700_000_000,
                    }),
                }),
                cl: Some(ClProbe {
                    status: cl_status,
                    peers: Ok(40),
                }),
            })
        };
        let cl_ok = ClStatus {
            head_slot: 100,
            sync_distance: 1,
            is_syncing: false,
            is_optimistic: false,
            el_offline: false,
        };
        let no_clock =
            || -> Option<u64> { panic!("non-strict observation must not read the clock") };
        let metrics = ServerMetrics::disabled();

        tracing::subscriber::with_default(subscriber, || {
            tracing::callsite::rebuild_interest_cache();
            let (mut pub_, rx) = Publisher::new(policy, dual(Ok(cl_ok)), None, &metrics, no_clock);
            pub_.publish_local(&metrics, dual(Err(HealthError::Timeout)), no_clock);
            assert!(rx.borrow().retained.is_some());
            let prom = metrics.render_prometheus();
            assert!(prom.contains("ethonyx_upstream_health_status{layer=\"cl\"} 1"));
            assert!(prom.contains("ethonyx_upstream_sync_distance{layer=\"cl\"} 1"));
            {
                let text = log.lock().unwrap();
                assert!(
                    text.contains("transient health probe error (readiness retained)"),
                    "got: {text}"
                );
                assert!(
                    text.contains("cl_error="),
                    "expected cl_error field: {text}"
                );
                assert!(text.contains("node/syncing: timeout"), "got: {text}");
                assert!(
                    !text.contains("el_error="),
                    "healthy EL must not emit el_error: {text}"
                );
            }

            // 2nd consecutive CL error drops CL health gauge to 0 and sync distance to 0.
            pub_.publish_local(&metrics, dual(Err(HealthError::Timeout)), no_clock);
            assert!(rx.borrow().retained.is_none());
            let prom = metrics.render_prometheus();
            assert!(prom.contains("ethonyx_upstream_health_status{layer=\"cl\"} 0"));
            assert!(prom.contains("ethonyx_upstream_sync_distance{layer=\"cl\"} 0"));

            // Simultaneous EL+CL error after recovery emits both `el_error` and `cl_error` at WARN.
            pub_.publish_local(&metrics, dual(Ok(cl_ok)), no_clock);
            log.lock().unwrap().clear();
            let both_err = Arc::new(LocalProbe {
                el: Err(HealthError::Timeout),
                cl: Some(ClProbe {
                    status: Err(HealthError::Timeout),
                    peers: Err(HealthError::Timeout),
                }),
            });
            pub_.publish_local(&metrics, both_err, no_clock);
            {
                let text = log.lock().unwrap();
                assert!(text.contains("WARN"), "expected WARN level: {text}");
                assert!(
                    text.contains("el_error=eth_syncing: timeout"),
                    "expected el_error: {text}"
                );
                assert!(
                    text.contains("cl_error=node/syncing: timeout"),
                    "expected cl_error: {text}"
                );
            }

            // Cold-start failure with `threshold = 2` logs `not ready` once and never logs retained.
            log.lock().unwrap().clear();
            let (_cold, cold_rx) = Publisher::new(
                policy,
                dual(Err(HealthError::Timeout)),
                None,
                &metrics,
                no_clock,
            );
            assert!(cold_rx.borrow().retained.is_none());
            {
                let text = log.lock().unwrap();
                assert_eq!(text.matches("not ready").count(), 1, "got: {text}");
                assert_eq!(
                    text.matches("transient health probe error (readiness retained)")
                        .count(),
                    0,
                    "cold start must not log retained warning: {text}"
                );
            }
        });
    }
}
