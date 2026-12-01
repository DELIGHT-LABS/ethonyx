//! Pure synchronous upstream probe state and readiness/freshness evaluation.

use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;

use crate::config::{HealthPolicy, SlotClock};

use super::cl::ClStatus;
use super::el::{ElBatchResult, ElBlockResult, ElSyncingResult};
use super::fetch::{HealthError, MethodError};
use super::reference::{ReferenceProbe, ReferenceSample};

pub(super) struct ClProbe {
    pub(super) status: Result<ClStatus, HealthError>,
    pub(super) peers: Result<u64, HealthError>,
}

pub(super) struct LocalProbe {
    pub(super) el: Result<ElBatchResult, HealthError>,
    pub(super) cl: Option<ClProbe>,
}

/// Consecutive local probe error streak and configured `--readyz-error-threshold`
/// (`1 <= streak < threshold`).
#[derive(Clone, Copy)]
pub(super) struct RetainedCount {
    pub(super) streak: NonZeroU32,
    pub(super) threshold: NonZeroU32,
}

impl fmt::Display for RetainedCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.streak, self.threshold)
    }
}

/// Prior synced EL/CL snapshot retained for `/readyz` while consecutive local
/// probe `HealthError`s remain below `--readyz-error-threshold`.
#[derive(Clone, Copy)]
pub(super) struct RetainedLocal {
    pub(super) el: Option<ElBlockResult>,
    pub(super) cl: Option<ClStatus>,
    pub(super) streak: NonZeroU32,
}

/// Upstream probe results captured by background polling and shared with request
/// handlers via a `watch` channel. `local` and `reference` live in separate `Arc`s
/// so independent poll cadences swap their half with zero field-by-field cloning.
#[derive(Clone)]
pub(crate) struct Probe {
    pub(super) local: Arc<LocalProbe>,
    pub(super) reference: Option<Arc<ReferenceProbe>>,
    pub(super) retained: Option<RetainedLocal>,
}

impl Probe {
    pub(super) fn has_errors(&self) -> bool {
        !self
            .local
            .el
            .as_ref()
            .is_ok_and(|el| el.syncing.is_ok() && el.peers.is_ok() && el.block.is_ok())
            || self
                .local
                .cl
                .as_ref()
                .is_some_and(|cl| cl.status.is_err() || cl.peers.is_err())
            || self
                .reference
                .as_deref()
                .is_some_and(|reference| !reference.errors.is_empty())
    }
}

#[derive(Clone, Copy)]
pub(super) enum ElSyncEval<'a> {
    Synced {
        block: u64,
        retained: Option<RetainedCount>,
    },
    SyncingBool,
    SyncingProgress {
        current_block: u64,
        distance: u64,
    },
    Err(MethodError<'a>),
}

impl ElSyncEval<'_> {
    pub(super) const fn is_ok(self) -> bool {
        matches!(self, Self::Synced { .. })
    }

    pub(super) const fn is_syncing(self) -> bool {
        matches!(self, Self::SyncingBool | Self::SyncingProgress { .. })
    }

    pub(super) const fn is_reachable(self) -> bool {
        !matches!(self, Self::Err(_))
    }
}

impl fmt::Display for ElSyncEval<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Synced {
                block,
                retained: None,
            } => write!(f, "synced (block {block})"),
            Self::Synced {
                block,
                retained: Some(count),
            } => write!(f, "synced (block {block}; retained, error {count})"),
            Self::SyncingBool => f.write_str("syncing (true)"),
            Self::SyncingProgress {
                current_block,
                distance,
            } => write!(f, "syncing (block {current_block}, distance {distance})"),
            Self::Err(err) => err.fmt(f),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ClSyncEval<'a> {
    Synced {
        status: ClStatus,
        retained: Option<RetainedCount>,
    },
    Syncing(ClStatus),
    Optimistic(ClStatus),
    ElOffline(u64),
    Err(MethodError<'a>),
}

impl ClSyncEval<'_> {
    pub(super) const fn is_ok(self) -> bool {
        matches!(self, Self::Synced { .. })
    }

    pub(super) const fn is_syncing(self) -> bool {
        matches!(self, Self::Syncing(_))
    }

    pub(super) const fn is_reachable(self) -> bool {
        !matches!(self, Self::Err(_) | Self::ElOffline(_))
    }
}

impl fmt::Display for ClSyncEval<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Synced {
                status,
                retained: None,
            } => write!(
                f,
                "synced (slot {}, distance {})",
                status.head_slot, status.sync_distance
            ),
            Self::Synced {
                status,
                retained: Some(count),
            } => write!(
                f,
                "synced (slot {}, distance {}; retained, error {count})",
                status.head_slot, status.sync_distance
            ),
            Self::Syncing(s) => write!(
                f,
                "syncing (slot {}, distance {})",
                s.head_slot, s.sync_distance
            ),
            Self::Optimistic(s) => write!(
                f,
                "optimistic (slot {}, distance {})",
                s.head_slot, s.sync_distance
            ),
            Self::ElOffline(head_slot) => write!(f, "el_offline (slot {head_slot})"),
            Self::Err(err) => err.fmt(f),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct ReferenceLagEval {
    sample: Option<ReferenceSample>,
    max_lag: u64,
}

impl ReferenceLagEval {
    pub(super) fn is_ok(self) -> bool {
        self.sample.is_none_or(|s| s.block_lag <= self.max_lag)
    }
}

impl fmt::Display for ReferenceLagEval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.sample {
            Some(sample) if sample.block_lag <= self.max_lag => write!(
                f,
                "lag {} (reference block {}, max {})",
                sample.block_lag, sample.block_number, self.max_lag
            ),
            Some(sample) => write!(
                f,
                "lag {} exceeds max {} (reference block {})",
                sample.block_lag, self.max_lag, sample.block_number
            ),
            None => f.write_str("reference unavailable (fail-open)"),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum FreshEval<'a> {
    Measured {
        kind: &'static str,
        num: u64,
        age: u64,
        max_age: u64,
    },
    Disabled {
        head_slot: u64,
    },
    ClockUnavailable,
    Err(MethodError<'a>),
}

impl FreshEval<'_> {
    pub(super) const fn is_ok(self) -> bool {
        match self {
            Self::Measured { age, max_age, .. } => age <= max_age,
            Self::Disabled { .. } => true,
            Self::ClockUnavailable | Self::Err(_) => false,
        }
    }
}

impl fmt::Display for FreshEval<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Measured {
                kind,
                num,
                age,
                max_age,
            } if age <= max_age => write!(f, "{kind} {num}, age {age}s"),
            Self::Measured {
                kind,
                num,
                age,
                max_age,
            } => write!(f, "{kind} {num} stale: {age}s (max {max_age})"),
            Self::Disabled { head_slot } => write!(f, "slot {head_slot} (age check disabled)"),
            Self::ClockUnavailable => f.write_str("system clock before unix epoch"),
            Self::Err(err) => err.fmt(f),
        }
    }
}

/// Zero-allocation readiness evaluation shared across `HEAD /readyz`, `GET /readyz`,
/// `node_health`, health probe metrics, and readiness transition logs.
#[derive(Clone, Copy)]
pub(super) struct ReadinessEval<'a> {
    pub(super) el_sync: ElSyncEval<'a>,
    pub(super) cl_sync: Option<ClSyncEval<'a>>,
    pub(super) el_reference_lag: Option<ReferenceLagEval>,
    pub(super) el_block_fresh: Option<FreshEval<'a>>,
    pub(super) cl_slot_fresh: Option<FreshEval<'a>>,
}

impl ReadinessEval<'_> {
    pub(super) fn is_ready(self) -> bool {
        self.el_sync.is_ok()
            && self.cl_sync.is_none_or(ClSyncEval::is_ok)
            && self.el_reference_lag.is_none_or(ReferenceLagEval::is_ok)
            && self.el_block_fresh.is_none_or(FreshEval::is_ok)
            && self.cl_slot_fresh.is_none_or(FreshEval::is_ok)
    }
}

pub(super) fn evaluate_readiness<'a>(policy: HealthPolicy, probe: &'a Probe) -> ReadinessEval<'a> {
    evaluate_readiness_at(policy, probe, now_unix)
}

pub(super) fn evaluate_readiness_at<'a>(
    policy: HealthPolicy,
    probe: &'a Probe,
    now: impl FnOnce() -> Option<u64>,
) -> ReadinessEval<'a> {
    evaluate_parts(
        policy,
        &probe.local,
        probe.reference.as_deref(),
        probe.retained,
        now,
    )
}

fn evaluate_parts<'a>(
    policy: HealthPolicy,
    local: &'a LocalProbe,
    reference: Option<&ReferenceProbe>,
    retained: Option<RetainedLocal>,
    now: impl FnOnce() -> Option<u64>,
) -> ReadinessEval<'a> {
    let retained_count = retained.map(|r| RetainedCount {
        streak: r.streak,
        threshold: policy.readyz_error_threshold,
    });
    let retained_el = retained.and_then(|r| r.el);
    let retained_cl = retained.and_then(|r| r.cl);
    let el_sync = eval_el_syncing(&local.el, retained_el.zip(retained_count));
    let cl_sync = local
        .cl
        .as_ref()
        .map(|cl| eval_cl_syncing(&cl.status, retained_cl.zip(retained_count)));
    let el_reference_lag = reference.map(|reference| ReferenceLagEval {
        sample: reference.state.sample(),
        max_lag: policy.el_max_reference_lag,
    });

    // `now` is only needed for strict freshness checks; the default path skips reading the clock.
    let (el_block_fresh, cl_slot_fresh) = match policy.strict {
        Some(strict) => {
            let now = now();
            (
                Some(eval_el_block_fresh(
                    &local.el,
                    retained_el,
                    strict.el_max_block_age_secs,
                    now,
                )),
                local.cl.as_ref().map(|cl| {
                    eval_cl_slot_fresh(
                        &cl.status,
                        retained_cl,
                        policy.slot_clock,
                        strict.cl_max_slot_age_secs,
                        now,
                    )
                }),
            )
        }
        None => (None, None),
    };

    ReadinessEval {
        el_sync,
        cl_sync,
        el_reference_lag,
        el_block_fresh,
        cl_slot_fresh,
    }
}

#[derive(Clone, Copy)]
enum LayerRaw<T> {
    Synced(T),
    Error,
    Unhealthy,
}

fn classify_el(el: &Result<ElBatchResult, HealthError>) -> LayerRaw<ElBlockResult> {
    let Ok(batch) = el else {
        return LayerRaw::Error;
    };
    match &batch.syncing {
        Err(_) => LayerRaw::Error,
        Ok(ElSyncingResult::SyncingBool | ElSyncingResult::SyncingProgress { .. }) => {
            LayerRaw::Unhealthy
        }
        Ok(ElSyncingResult::Synced) => match &batch.block {
            Ok(block) => LayerRaw::Synced(*block),
            Err(_) => LayerRaw::Error,
        },
    }
}

fn classify_cl(cl: Option<&ClProbe>) -> Option<LayerRaw<ClStatus>> {
    cl.map(|cl| match &cl.status {
        Err(_) => LayerRaw::Error,
        Ok(s) if s.el_offline || s.is_syncing || s.is_optimistic => LayerRaw::Unhealthy,
        Ok(s) => LayerRaw::Synced(*s),
    })
}

#[derive(Clone, Copy)]
struct LastSynced {
    el: ElBlockResult,
    cl: Option<ClStatus>,
}

impl LastSynced {
    const fn is_fresh(self, policy: HealthPolicy, now: Option<u64>) -> bool {
        let Some(strict) = policy.strict else {
            return true;
        };
        let Some(now) = now else {
            return false;
        };
        let el_fresh = self.el.age(now) <= strict.el_max_block_age_secs;
        let cl_fresh = match (self.cl, policy.slot_clock) {
            (Some(cl), Some(clock)) => {
                clock.slot_age(cl.head_slot, now) <= strict.cl_max_slot_age_secs
            }
            _ => true,
        };
        el_fresh && cl_fresh
    }
}

const fn fresh_synced(
    el_raw: LayerRaw<ElBlockResult>,
    cl_raw: Option<LayerRaw<ClStatus>>,
) -> Option<LastSynced> {
    let LayerRaw::Synced(el) = el_raw else {
        return None;
    };
    let cl = match cl_raw {
        None => None,
        Some(LayerRaw::Synced(status)) => Some(status),
        Some(LayerRaw::Error | LayerRaw::Unhealthy) => return None,
    };
    Some(LastSynced { el, cl })
}

#[derive(Clone, Copy)]
enum GateState {
    /// Cold start, last poll not ready, explicit unhealthy state, or threshold exhausted.
    Disarmed,
    /// Last overall snapshot was ready with these effective synced readings;
    /// `retained` is `None` when fresh or `Some` (`1 <= streak < threshold`) while retaining errors.
    Armed {
        synced: LastSynced,
        retained: Option<RetainedLocal>,
    },
}

/// Pure Sans-IO state machine tracking consecutive local probe `HealthError`s.
///
/// Invariants:
/// - Cold start (`GateState::Disarmed`) never retains; initial errors fail closed immediately.
/// - Explicit unhealthy states (`syncing`, `optimistic`, `el_offline`), reference lag,
///   and `--readyz-strict` staleness (both on the prior armed snapshot and the candidate
///   retained snapshot) disarm retention immediately so a failing poll can never promote
///   `not_ready (503)` back to `ready (200)`.
/// - One combined streak counts consecutive local polls with any readiness-blocking
///   `HealthError` (never incremented by reference poll ticks).
pub(super) struct LocalErrorGate {
    state: GateState,
}

impl LocalErrorGate {
    pub(super) const fn new() -> Self {
        Self {
            state: GateState::Disarmed,
        }
    }

    pub(super) fn on_local_poll(
        &mut self,
        local: &LocalProbe,
        reference: Option<&ReferenceProbe>,
        policy: HealthPolicy,
        now: Option<u64>,
    ) -> Option<RetainedLocal> {
        if policy.readyz_error_threshold.get() == 1 {
            self.state = GateState::Disarmed;
            return None;
        }

        let el_raw = classify_el(&local.el);
        let cl_raw = classify_cl(local.cl.as_ref());

        // 1. Fresh synced local probe: reset error streak and arm retention only if overall ready.
        if let Some(synced) = fresh_synced(el_raw, cl_raw) {
            self.state = if evaluate_parts(policy, local, reference, None, || now).is_ready() {
                GateState::Armed {
                    synced,
                    retained: None,
                }
            } else {
                GateState::Disarmed
            };
            return None;
        }

        // 2. Explicit unhealthy upstream verdict disarms immediately.
        if matches!(el_raw, LayerRaw::Unhealthy) || matches!(cl_raw, Some(LayerRaw::Unhealthy)) {
            self.state = GateState::Disarmed;
            return None;
        }

        // 3. At least one layer hit a `HealthError` while the other (if any) is `Synced`.
        //    Verify `prev` itself had not already expired under `--readyz-strict` between polls
        //    so a fresh sibling cannot pair with a retained layer to promote `503 -> 200`.
        let GateState::Armed {
            synced: prev,
            retained: prev_retained,
        } = self.state
        else {
            return None;
        };
        let next_streak = prev_retained.map_or(NonZeroU32::MIN, |r| r.streak.saturating_add(1));
        if next_streak >= policy.readyz_error_threshold || !prev.is_fresh(policy, now) {
            self.state = GateState::Disarmed;
            return None;
        }

        let retained = RetainedLocal {
            el: matches!(el_raw, LayerRaw::Error).then_some(prev.el),
            cl: matches!(cl_raw, Some(LayerRaw::Error))
                .then_some(prev.cl)
                .flatten(),
            streak: next_streak,
        };
        if !evaluate_parts(policy, local, reference, Some(retained), || now).is_ready() {
            self.state = GateState::Disarmed;
            return None;
        }

        // Advance armed snapshot with any layer that produced a fresh synced reading this poll.
        self.state = GateState::Armed {
            synced: LastSynced {
                el: match el_raw {
                    LayerRaw::Synced(block) => block,
                    _ => prev.el,
                },
                cl: match cl_raw {
                    Some(LayerRaw::Synced(status)) => Some(status),
                    _ => prev.cl,
                },
            },
            retained: Some(retained),
        };
        Some(retained)
    }

    pub(super) fn on_reference_poll(
        &mut self,
        local: &LocalProbe,
        reference: &ReferenceProbe,
        policy: HealthPolicy,
        now: Option<u64>,
    ) -> Option<RetainedLocal> {
        if policy.readyz_error_threshold.get() == 1 {
            self.state = GateState::Disarmed;
            return None;
        }

        let prev_retained = match self.state {
            GateState::Armed { retained, .. } => retained,
            GateState::Disarmed => None,
        };
        // Reference ticks never advance the local error streak.
        if !evaluate_parts(policy, local, Some(reference), prev_retained, || now).is_ready() {
            self.state = GateState::Disarmed;
            return None;
        }
        // If reference lag just recovered while local is already fresh synced, arm retention.
        if matches!(self.state, GateState::Disarmed)
            && let Some(synced) =
                fresh_synced(classify_el(&local.el), classify_cl(local.cl.as_ref()))
        {
            self.state = GateState::Armed {
                synced,
                retained: None,
            };
        }
        prev_retained
    }
}

pub(super) fn now_unix() -> Option<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs())
}

pub(super) fn eval_el_syncing(
    el: &Result<ElBatchResult, HealthError>,
    retained: Option<(ElBlockResult, RetainedCount)>,
) -> ElSyncEval<'_> {
    if let Some((block, count)) = retained {
        return ElSyncEval::Synced {
            block: block.number,
            retained: Some(count),
        };
    }
    let batch = match el {
        Ok(batch) => batch,
        Err(err) => return ElSyncEval::Err(MethodError("eth_syncing", err)),
    };
    match &batch.syncing {
        Err(err) => ElSyncEval::Err(MethodError("eth_syncing", err)),
        Ok(ElSyncingResult::SyncingBool) => ElSyncEval::SyncingBool,
        Ok(ElSyncingResult::SyncingProgress {
            current_block,
            distance,
        }) => ElSyncEval::SyncingProgress {
            current_block: *current_block,
            distance: *distance,
        },
        Ok(ElSyncingResult::Synced) => match &batch.block {
            Ok(b) => ElSyncEval::Synced {
                block: b.number,
                retained: None,
            },
            Err(err) => ElSyncEval::Err(MethodError("eth_getBlockByNumber", err)),
        },
    }
}

pub(super) fn eval_cl_syncing(
    r: &Result<ClStatus, HealthError>,
    retained: Option<(ClStatus, RetainedCount)>,
) -> ClSyncEval<'_> {
    if let Some((status, count)) = retained {
        return ClSyncEval::Synced {
            status,
            retained: Some(count),
        };
    }
    match r {
        Err(e) => ClSyncEval::Err(MethodError("node/syncing", e)),
        Ok(s) if s.el_offline => ClSyncEval::ElOffline(s.head_slot),
        Ok(s) if s.is_syncing => ClSyncEval::Syncing(*s),
        Ok(s) if s.is_optimistic => ClSyncEval::Optimistic(*s),
        Ok(s) => ClSyncEval::Synced {
            status: *s,
            retained: None,
        },
    }
}

fn eval_el_block_fresh(
    el: &Result<ElBatchResult, HealthError>,
    retained: Option<ElBlockResult>,
    max_age: u64,
    now: Option<u64>,
) -> FreshEval<'_> {
    let block = match retained {
        Some(block) => Ok(block),
        None => el
            .as_ref()
            .and_then(|batch| batch.block.as_ref())
            .copied()
            .map_err(|err| MethodError("eth_getBlockByNumber", err)),
    };
    match (block, now) {
        (Err(err), _) => FreshEval::Err(err),
        (Ok(_), None) => FreshEval::ClockUnavailable,
        (Ok(block), Some(now)) => FreshEval::Measured {
            kind: "block",
            num: block.number,
            age: block.age(now),
            max_age,
        },
    }
}

fn eval_cl_slot_fresh(
    r: &Result<ClStatus, HealthError>,
    retained: Option<ClStatus>,
    slot_clock: Option<SlotClock>,
    max_age: u64,
    now: Option<u64>,
) -> FreshEval<'_> {
    let status = match retained {
        Some(status) => Ok(status),
        None => r
            .as_ref()
            .copied()
            .map_err(|err| MethodError("node/syncing", err)),
    };
    match (status, slot_clock, now) {
        (Err(err), _, _) => FreshEval::Err(err),
        (Ok(s), None, _) => FreshEval::Disabled {
            head_slot: s.head_slot,
        },
        (Ok(_), Some(_), None) => FreshEval::ClockUnavailable,
        (Ok(s), Some(clock), Some(now)) => FreshEval::Measured {
            kind: "slot",
            num: s.head_slot,
            age: clock.slot_age(s.head_slot, now),
            max_age,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::el::ElBlockResult;

    fn assert_eval<E: fmt::Display>(ok: bool, eval: E, expected_ok: bool, expected_detail: &str) {
        assert_eq!(ok, expected_ok);
        assert_eq!(eval.to_string(), expected_detail);
    }

    fn batch(
        syncing: Result<ElSyncingResult, HealthError>,
        block: Result<ElBlockResult, HealthError>,
    ) -> Result<ElBatchResult, HealthError> {
        Ok(ElBatchResult {
            syncing,
            peers: Ok(Some(1)),
            block,
        })
    }

    #[test]
    fn el_syncing_false_requires_readable_latest_block() {
        let ok = batch(
            Ok(ElSyncingResult::Synced),
            Ok(ElBlockResult {
                number: 42,
                timestamp: 1000,
            }),
        );
        let e = eval_el_syncing(&ok, None);
        assert_eval(e.is_ok(), e, true, "synced (block 42)");

        let broken_block = batch(
            Ok(ElSyncingResult::Synced),
            Err(HealthError::Rpc("db error".into())),
        );
        let e_err = eval_el_syncing(&broken_block, None);
        assert_eval(
            e_err.is_ok(),
            e_err,
            false,
            "eth_getBlockByNumber: rpc error: db error",
        );
    }

    #[test]
    fn el_syncing_object_reports_progress_even_when_latest_block_is_null() {
        let null_block = batch(
            Ok(ElSyncingResult::SyncingProgress {
                current_block: 0x10,
                distance: 0x10,
            }),
            Err(HealthError::decode_msg("null block")),
        );
        let e = eval_el_syncing(&null_block, None);
        assert_eval(e.is_ok(), e, false, "syncing (block 16, distance 16)");
        assert!(e.is_syncing());
        assert!(e.is_reachable());
    }

    #[test]
    fn el_syncing_error_is_prefixed() {
        let r = batch(
            Err(HealthError::Rpc("boom".into())),
            Ok(ElBlockResult {
                number: 1,
                timestamp: 1,
            }),
        );
        let e = eval_el_syncing(&r, None);
        assert_eval(e.is_ok(), e, false, "eth_syncing: rpc error: boom");
        assert!(!e.is_reachable());
    }

    #[test]
    fn cl_syncing_distinguishes_synced_syncing_optimistic_and_el_offline() {
        let r_ok = Ok(ClStatus {
            head_slot: 42,
            sync_distance: 0,
            is_syncing: false,
            is_optimistic: false,
            el_offline: false,
        });
        let e_ok = eval_cl_syncing(&r_ok, None);
        assert_eval(e_ok.is_ok(), e_ok, true, "synced (slot 42, distance 0)");

        // Active syncing with `is_optimistic: true` stays `Syncing` (206-eligible).
        let r_sync = Ok(ClStatus {
            head_slot: 42,
            sync_distance: 5,
            is_syncing: true,
            is_optimistic: true,
            el_offline: false,
        });
        let e_sync = eval_cl_syncing(&r_sync, None);
        assert_eval(
            e_sync.is_ok(),
            e_sync,
            false,
            "syncing (slot 42, distance 5)",
        );
        assert!(e_sync.is_syncing());
        assert!(e_sync.is_reachable());

        // Non-syncing optimistic (silent EL stall / ENOSPC) fails readiness and is not syncing.
        let r_opt = Ok(ClStatus {
            head_slot: 42,
            sync_distance: 0,
            is_syncing: false,
            is_optimistic: true,
            el_offline: false,
        });
        let e_opt = eval_cl_syncing(&r_opt, None);
        assert_eval(
            e_opt.is_ok(),
            e_opt,
            false,
            "optimistic (slot 42, distance 0)",
        );
        assert!(!e_opt.is_syncing());
        assert!(e_opt.is_reachable());

        // `el_offline: true` takes precedence even over `is_syncing: true` (unreachable Engine API).
        let r_off = Ok(ClStatus {
            head_slot: 42,
            sync_distance: 5,
            is_syncing: true,
            is_optimistic: true,
            el_offline: true,
        });
        let e_off = eval_cl_syncing(&r_off, None);
        assert_eval(e_off.is_ok(), e_off, false, "el_offline (slot 42)");
        assert!(!e_off.is_reachable());
    }

    #[test]
    fn reference_lag_eval_covers_within_lagging_retained_and_unavailable() {
        use super::super::reference::ReferenceState;

        let eval_lag = |state: ReferenceState, local_block: Option<u64>, max_lag: u64| {
            let probe = Probe {
                local: Arc::new(LocalProbe {
                    el: batch(
                        Ok(ElSyncingResult::Synced),
                        local_block
                            .map(|number| ElBlockResult {
                                number,
                                timestamp: 1000,
                            })
                            .ok_or(HealthError::Timeout),
                    ),
                    cl: None,
                }),
                reference: Some(Arc::new(ReferenceProbe {
                    state,
                    errors: Vec::new(),
                })),
                retained: None,
            };
            let policy = HealthPolicy {
                el_max_reference_lag: max_lag,
                readyz_error_threshold: NonZeroU32::MIN,
                strict: None,
                slot_clock: None,
            };
            evaluate_readiness(policy, &probe)
                .el_reference_lag
                .expect("reference lag eval")
        };

        let within = eval_lag(
            ReferenceState::Active(ReferenceSample {
                block_number: 101,
                block_lag: 1,
            }),
            None,
            1,
        );
        assert_eval(
            within.is_ok(),
            within,
            true,
            "lag 1 (reference block 101, max 1)",
        );

        let lagging = eval_lag(
            ReferenceState::Retained(ReferenceSample {
                block_number: 102,
                block_lag: 2,
            }),
            Some(100),
            1,
        );
        assert_eval(
            lagging.is_ok(),
            lagging,
            false,
            "lag 2 exceeds max 1 (reference block 102)",
        );

        // A later local block must not shrink the paired lag: the reference head it was
        // measured against has moved on too, so `102 - 101` is only a lower bound.
        let later_local = eval_lag(
            ReferenceState::Active(ReferenceSample {
                block_number: 102,
                block_lag: 2,
            }),
            Some(101),
            1,
        );
        assert_eval(
            later_local.is_ok(),
            later_local,
            false,
            "lag 2 exceeds max 1 (reference block 102)",
        );

        let unavail = eval_lag(ReferenceState::Unavailable, None, 1);
        assert_eval(
            unavail.is_ok(),
            unavail,
            true,
            "reference unavailable (fail-open)",
        );
    }

    #[test]
    fn el_block_fresh_within_threshold_is_ok() {
        let r = batch(
            Ok(ElSyncingResult::Synced),
            Ok(ElBlockResult {
                number: 5,
                timestamp: 0x3e2,
            }),
        );
        let e = eval_el_block_fresh(&r, None, 60, Some(1000));
        assert_eval(e.is_ok(), e, true, "block 5, age 6s");
    }

    #[test]
    fn el_block_fresh_past_threshold_is_stale() {
        let r = batch(
            Ok(ElSyncingResult::Synced),
            Ok(ElBlockResult {
                number: 5,
                timestamp: 0x384,
            }),
        );
        let e = eval_el_block_fresh(&r, None, 60, Some(1000));
        assert_eval(e.is_ok(), e, false, "block 5 stale: 100s (max 60)");
    }

    #[test]
    fn cl_slot_fresh_disabled_when_genesis_zero() {
        let r = Ok(ClStatus {
            head_slot: 7,
            sync_distance: 0,
            is_syncing: false,
            is_optimistic: false,
            el_offline: false,
        });
        let e = eval_cl_slot_fresh(&r, None, SlotClock::new(0, 12), 60, Some(9_999_999));
        assert_eval(e.is_ok(), e, true, "slot 7 (age check disabled)");
    }

    #[test]
    fn cl_slot_fresh_past_threshold_is_stale() {
        let r = Ok(ClStatus {
            head_slot: 10,
            sync_distance: 0,
            is_syncing: false,
            is_optimistic: false,
            el_offline: false,
        });
        let e = eval_cl_slot_fresh(&r, None, SlotClock::new(1000, 12), 60, Some(1300));
        assert_eval(e.is_ok(), e, false, "slot 10 stale: 180s (max 60)");
    }

    #[test]
    fn probe_errors_and_disabled_slot_clock_take_precedence_when_clock_unavailable() {
        let el_err = batch(
            Ok(ElSyncingResult::Synced),
            Err(HealthError::Rpc("rpc timeout".into())),
        );
        let e = eval_el_block_fresh(&el_err, None, 60, None);
        assert_eval(
            e.is_ok(),
            e,
            false,
            "eth_getBlockByNumber: rpc error: rpc timeout",
        );

        let el_ok = batch(
            Ok(ElSyncingResult::Synced),
            Ok(ElBlockResult {
                number: 5,
                timestamp: 0x3e2,
            }),
        );
        let e = eval_el_block_fresh(&el_ok, None, 60, None);
        assert_eval(e.is_ok(), e, false, "system clock before unix epoch");

        let cl_err: Result<ClStatus, HealthError> = Err(HealthError::decode_msg("beacon down"));
        for slot_clock in [None, SlotClock::new(1000, 12)] {
            let e = eval_cl_slot_fresh(&cl_err, None, slot_clock, 60, None);
            assert_eval(e.is_ok(), e, false, "node/syncing: decode: beacon down");
        }

        let cl_ok = Ok(ClStatus {
            head_slot: 7,
            sync_distance: 0,
            is_syncing: false,
            is_optimistic: false,
            el_offline: false,
        });
        let disabled = eval_cl_slot_fresh(&cl_ok, None, None, 60, None);
        assert_eval(
            disabled.is_ok(),
            disabled,
            true,
            "slot 7 (age check disabled)",
        );
        let unavail = eval_cl_slot_fresh(&cl_ok, None, SlotClock::new(1000, 12), 60, None);
        assert_eval(
            unavail.is_ok(),
            unavail,
            false,
            "system clock before unix epoch",
        );
    }

    #[test]
    fn slot_age_computes_wall_clock_age() {
        let clock = SlotClock::new(1000, 12).unwrap();
        assert_eq!(clock.slot_age(10, 1300), 180);
    }

    #[test]
    fn slot_age_saturates_on_garbage_head_slot() {
        let clock = SlotClock::new(1_606_824_023, 12).unwrap();
        assert_eq!(clock.slot_age(u64::MAX, 2_000_000_000), 0);
    }

    fn policy_with(threshold: u32) -> HealthPolicy {
        HealthPolicy {
            el_max_reference_lag: 1,
            readyz_error_threshold: NonZeroU32::new(threshold).unwrap(),
            strict: None,
            slot_clock: None,
        }
    }

    fn local_el(
        syncing: Result<ElSyncingResult, HealthError>,
        block: Result<ElBlockResult, HealthError>,
    ) -> LocalProbe {
        LocalProbe {
            el: batch(syncing, block),
            cl: None,
        }
    }

    fn local_dual(
        el: Result<ElBatchResult, HealthError>,
        cl_status: Result<ClStatus, HealthError>,
    ) -> LocalProbe {
        LocalProbe {
            el,
            cl: Some(ClProbe {
                status: cl_status,
                peers: Ok(10),
            }),
        }
    }

    const fn cl_synced(head_slot: u64) -> ClStatus {
        ClStatus {
            head_slot,
            sync_distance: 0,
            is_syncing: false,
            is_optimistic: false,
            el_offline: false,
        }
    }

    #[test]
    fn local_error_gate_retains_transient_el_errors_until_threshold_and_fails_closed_on_cold_start()
    {
        let policy = policy_with(2);
        let mut gate = LocalErrorGate::new();
        let blk = |number| ElBlockResult {
            number,
            timestamp: 1_000,
        };
        let rpc_err = || {
            local_el(
                Ok(ElSyncingResult::Synced),
                Err(HealthError::Rpc("tx not found".into())),
            )
        };

        // Cold start fails closed immediately even with threshold = 2.
        let cold = rpc_err();
        let ret = gate.on_local_poll(&cold, None, policy, None);
        assert!(ret.is_none());
        assert!(!evaluate_parts(policy, &cold, None, ret, || None).is_ready());

        // Healthy poll arms retention.
        let ok100 = local_el(Ok(ElSyncingResult::Synced), Ok(blk(100)));
        assert!(gate.on_local_poll(&ok100, None, policy, None).is_none());

        // 1st transient error retains block 100 (`error 1/2`).
        let err1 = rpc_err();
        let ret1 = gate.on_local_poll(&err1, None, policy, None);
        assert!(ret1.is_some());
        let eval1 = evaluate_parts(policy, &err1, None, ret1, || None);
        assert!(eval1.is_ready());
        assert_eq!(
            eval1.el_sync.to_string(),
            "synced (block 100; retained, error 1/2)"
        );

        // Recovery resets streak; a later single error is retained again.
        let ok101 = local_el(Ok(ElSyncingResult::Synced), Ok(blk(101)));
        assert!(gate.on_local_poll(&ok101, None, policy, None).is_none());

        let timeout = LocalProbe {
            el: Err(HealthError::Timeout),
            cl: None,
        };
        let ret_t = gate.on_local_poll(&timeout, None, policy, None);
        let eval_t = evaluate_parts(policy, &timeout, None, ret_t, || None);
        assert!(eval_t.is_ready());
        assert_eq!(
            eval_t.el_sync.to_string(),
            "synced (block 101; retained, error 1/2)"
        );

        // 2nd consecutive error (even a different HealthError variant) reaches threshold and disarms.
        let err2 = rpc_err();
        let ret2 = gate.on_local_poll(&err2, None, policy, None);
        assert!(ret2.is_none());
        let eval2 = evaluate_parts(policy, &err2, None, ret2, || None);
        assert!(!eval2.is_ready());
        assert_eq!(
            eval2.el_sync.to_string(),
            "eth_getBlockByNumber: rpc error: tx not found"
        );

        // Subsequent errors remain disarmed until a fresh synced poll recovers.
        assert!(gate.on_local_poll(&err2, None, policy, None).is_none());
    }

    #[test]
    fn local_error_gate_disarms_on_explicit_unhealthy_and_never_promotes_not_ready() {
        let blk = |number| ElBlockResult {
            number,
            timestamp: 1_000,
        };

        // 1. Explicit `eth_syncing: true` immediately disarms even mid-retention (`threshold = 3`).
        let policy3 = policy_with(3);
        let mut gate = LocalErrorGate::new();
        let ok = local_el(Ok(ElSyncingResult::Synced), Ok(blk(100)));
        gate.on_local_poll(&ok, None, policy3, None);
        let err = local_el(Ok(ElSyncingResult::Synced), Err(HealthError::Timeout));
        assert!(gate.on_local_poll(&err, None, policy3, None).is_some());
        let syncing = local_el(Ok(ElSyncingResult::SyncingBool), Ok(blk(100)));
        assert!(gate.on_local_poll(&syncing, None, policy3, None).is_none());
        // Follow-up error must NOT reuse pre-syncing cached block.
        assert!(gate.on_local_poll(&err, None, policy3, None).is_none());

        // 2. While overall state is `not_ready` (CL syncing), a failing EL poll must NEVER
        //    promote `not_ready (503)` -> `ready (200)` when CL finishes syncing.
        let policy2 = policy_with(2);
        let mut dual_gate = LocalErrorGate::new();
        let cl_syncing = ClStatus {
            is_syncing: true,
            ..cl_synced(50)
        };
        let p0 = local_dual(
            batch(Ok(ElSyncingResult::Synced), Ok(blk(100))),
            Ok(cl_syncing),
        );
        assert!(dual_gate.on_local_poll(&p0, None, policy2, None).is_none());
        let p1 = local_dual(Err(HealthError::Timeout), Ok(cl_synced(51)));
        let ret1 = dual_gate.on_local_poll(&p1, None, policy2, None);
        assert!(ret1.is_none());
        assert!(!evaluate_parts(policy2, &p1, None, ret1, || None).is_ready());

        // 3. Alternating EL error -> CL error increments one combined local streak (`2/2` -> 503).
        let both_ok = local_dual(
            batch(Ok(ElSyncingResult::Synced), Ok(blk(100))),
            Ok(cl_synced(50)),
        );
        dual_gate.on_local_poll(&both_ok, None, policy2, None);
        let el_err_cl_ok = local_dual(Err(HealthError::Timeout), Ok(cl_synced(51)));
        let ret_el = dual_gate.on_local_poll(&el_err_cl_ok, None, policy2, None);
        let eval_el = evaluate_parts(policy2, &el_err_cl_ok, None, ret_el, || None);
        assert!(eval_el.is_ready());
        assert_eq!(
            eval_el.el_sync.to_string(),
            "synced (block 100; retained, error 1/2)"
        );
        assert_eq!(
            eval_el.cl_sync.unwrap().to_string(),
            "synced (slot 51, distance 0)"
        );
        let el_ok_cl_err = local_dual(
            batch(Ok(ElSyncingResult::Synced), Ok(blk(101))),
            Err(HealthError::Timeout),
        );
        let ret_cl = dual_gate.on_local_poll(&el_ok_cl_err, None, policy2, None);
        assert!(ret_cl.is_none());
        assert!(!evaluate_parts(policy2, &el_ok_cl_err, None, ret_cl, || None).is_ready());

        // 4. With `threshold = 3`, a fresh CL sample collected during an EL error is carried
        //    forward if both layers fail on the next poll (`slot 51`, not stale `slot 50`).
        let mut gate3 = LocalErrorGate::new();
        gate3.on_local_poll(&both_ok, None, policy3, None);
        assert!(
            gate3
                .on_local_poll(&el_err_cl_ok, None, policy3, None)
                .is_some()
        );
        let both_err = local_dual(Err(HealthError::Timeout), Err(HealthError::Timeout));
        let ret_both = gate3.on_local_poll(&both_err, None, policy3, None);
        let eval_both = evaluate_parts(policy3, &both_err, None, ret_both, || None);
        assert!(eval_both.is_ready());
        assert_eq!(
            eval_both.el_sync.to_string(),
            "synced (block 100; retained, error 2/3)"
        );
        assert_eq!(
            eval_both.cl_sync.unwrap().to_string(),
            "synced (slot 51, distance 0; retained, error 2/3)"
        );
    }

    #[test]
    fn local_error_gate_reference_ticks_preserve_streak_and_lag_disarms() {
        use super::super::reference::ReferenceState;

        // Use `threshold = 3` so post-disarm checks prove `self.state` actually disarmed
        // (rather than merely hitting `streak == threshold`).
        let policy = policy_with(3);
        let mut gate = LocalErrorGate::new();
        let ref_probe = |block_lag| ReferenceProbe {
            state: ReferenceState::Active(ReferenceSample {
                block_number: 100 + block_lag,
                block_lag,
            }),
            errors: Vec::new(),
        };
        let ok = local_el(
            Ok(ElSyncingResult::Synced),
            Ok(ElBlockResult {
                number: 100,
                timestamp: 1_000,
            }),
        );
        let err = local_el(Ok(ElSyncingResult::Synced), Err(HealthError::Timeout));
        let ref_ok = ref_probe(0);
        let ref_lag = ref_probe(5);

        gate.on_local_poll(&ok, Some(&ref_ok), policy, None);
        let ret1 = gate.on_local_poll(&err, Some(&ref_ok), policy, None);
        assert_eq!(ret1.unwrap().streak.get(), 1);

        // Multiple healthy reference ticks must NOT advance local streak.
        let ret_after_ref = gate.on_reference_poll(&err, &ref_ok, policy, None);
        assert_eq!(ret_after_ref.unwrap().streak.get(), 1);
        let ret_after_ref2 = gate.on_reference_poll(&err, &ref_ok, policy, None);
        assert_eq!(ret_after_ref2.unwrap().streak.get(), 1);

        // Reference lag exceeding max disarms retention immediately.
        let ret_lag = gate.on_reference_poll(&err, &ref_lag, policy, None);
        assert!(ret_lag.is_none());

        // Reference recovering while EL is still erroring must NOT flip back to ready,
        // and a subsequent failing local poll must remain disarmed (not `2/3`).
        let ret_recover_while_err = gate.on_reference_poll(&err, &ref_ok, policy, None);
        assert!(ret_recover_while_err.is_none());
        assert!(
            !evaluate_parts(policy, &err, Some(&ref_ok), ret_recover_while_err, || None).is_ready()
        );
        assert!(
            gate.on_local_poll(&err, Some(&ref_ok), policy, None)
                .is_none(),
            "reference lag disarm must prevent a subsequent failing local poll from retaining 2/3"
        );

        // Fresh synced local while reference lags -> reference recovers -> retention re-arms.
        assert!(
            gate.on_local_poll(&ok, Some(&ref_lag), policy, None)
                .is_none()
        );
        assert!(gate.on_reference_poll(&ok, &ref_ok, policy, None).is_none());
        let ret_rearmed = gate.on_local_poll(&err, Some(&ref_ok), policy, None);
        assert_eq!(ret_rearmed.unwrap().streak.get(), 1);

        // Partial EL batch (`eth_syncing` errors while `eth_getBlockByNumber` returns a newer block)
        // retains the prior synced block (`100`) rather than adopting the unverified newer block.
        let partial_sync_err = local_el(
            Err(HealthError::Rpc("syncing failed".into())),
            Ok(ElBlockResult {
                number: 200,
                timestamp: 2_000,
            }),
        );
        let ret_partial = gate.on_local_poll(&partial_sync_err, Some(&ref_ok), policy, None);
        assert_eq!(ret_partial.unwrap().el.unwrap().number, 100);
        assert_eq!(ret_partial.unwrap().streak.get(), 2);
    }

    #[test]
    fn local_error_gate_strict_freshness_evaluates_retained_block_age_live() {
        const TS: u64 = 1_700_000_000;
        let policy = HealthPolicy {
            strict: Some(crate::config::StrictFreshness {
                el_max_block_age_secs: 60,
                cl_max_slot_age_secs: 60,
            }),
            ..policy_with(3)
        };
        let mut gate = LocalErrorGate::new();
        let ok = local_el(
            Ok(ElSyncingResult::Synced),
            Ok(ElBlockResult {
                number: 100,
                timestamp: TS,
            }),
        );
        let err = local_el(Ok(ElSyncingResult::Synced), Err(HealthError::Timeout));

        // Armed at age 59s.
        assert!(
            gate.on_local_poll(&ok, None, policy, Some(TS + 59))
                .is_none()
        );

        // 1st error at age 60s retains block 100 and remains fresh.
        let ret1 = gate.on_local_poll(&err, None, policy, Some(TS + 60));
        assert!(ret1.is_some());
        let eval_at_60 = evaluate_parts(policy, &err, None, ret1, || Some(TS + 60));
        assert!(eval_at_60.is_ready());
        assert_eq!(
            eval_at_60.el_block_fresh.unwrap().to_string(),
            "block 100, age 60s"
        );

        // Live `/readyz` read 1 second later sees age 61s > 60s -> immediately not ready.
        let eval_at_61 = evaluate_parts(policy, &err, None, ret1, || Some(TS + 61));
        assert!(!eval_at_61.is_ready());
        assert_eq!(
            eval_at_61.el_block_fresh.unwrap().to_string(),
            "block 100 stale: 61s (max 60)"
        );

        // Next local poll at age 61s disarms even though streak (2) < threshold (3).
        let ret2 = gate.on_local_poll(&err, None, policy, Some(TS + 61));
        assert!(ret2.is_none());
    }

    #[test]
    fn local_error_gate_threshold_one_cl_unhealthy_and_peer_errors_behave_strictly() {
        let blk = |number| ElBlockResult {
            number,
            timestamp: 1_000,
        };

        // 1. Default `threshold = 1` never retains EL or CL errors.
        let p1 = policy_with(1);
        let mut g1 = LocalErrorGate::new();
        let ok = local_dual(
            batch(Ok(ElSyncingResult::Synced), Ok(blk(10))),
            Ok(cl_synced(5)),
        );
        let el_err = local_dual(Err(HealthError::Timeout), Ok(cl_synced(6)));
        assert!(g1.on_local_poll(&ok, None, p1, None).is_none());
        assert!(g1.on_local_poll(&el_err, None, p1, None).is_none());
        assert!(!evaluate_parts(p1, &el_err, None, None, || None).is_ready());

        // 2. CL `is_optimistic` or `el_offline` paired with an EL error disarms immediately.
        let p3 = policy_with(3);
        for cl_bad in [
            ClStatus {
                is_optimistic: true,
                ..cl_synced(6)
            },
            ClStatus {
                el_offline: true,
                ..cl_synced(6)
            },
        ] {
            let mut g = LocalErrorGate::new();
            g.on_local_poll(&ok, None, p3, None);
            let bad = local_dual(Err(HealthError::Timeout), Ok(cl_bad));
            assert!(g.on_local_poll(&bad, None, p3, None).is_none());
            assert!(g.on_local_poll(&el_err, None, p3, None).is_none());
        }

        // 3. Peer-count errors (`net_peerCount`, `node/peer_count`) never trigger retention or streak.
        let p2 = policy_with(2);
        let mut g2 = LocalErrorGate::new();
        let peer_err = LocalProbe {
            el: Ok(ElBatchResult {
                syncing: Ok(ElSyncingResult::Synced),
                peers: Err(HealthError::Timeout),
                block: Ok(blk(10)),
            }),
            cl: Some(ClProbe {
                status: Ok(cl_synced(5)),
                peers: Err(HealthError::Timeout),
            }),
        };
        assert!(g2.on_local_poll(&peer_err, None, p2, None).is_none());
        assert!(evaluate_parts(p2, &peer_err, None, None, || None).is_ready());
        // Gate was armed by the peer-error poll, so a subsequent readiness error is retained `1/2`.
        assert_eq!(
            g2.on_local_poll(&el_err, None, p2, None)
                .unwrap()
                .streak
                .get(),
            1
        );
    }

    #[test]
    fn local_error_gate_strict_dual_layer_expiration_and_clock_unavailable_never_promote() {
        use super::super::reference::ReferenceState;

        const GENESIS: u64 = 1_700_000_000;
        const SPS: u64 = 12;
        // Slot 10 expected time = GENESIS + 120.
        const SLOT10_TS: u64 = GENESIS + 10 * SPS;
        let strict_policy = |threshold: u32, slot_clock: Option<SlotClock>| HealthPolicy {
            strict: Some(crate::config::StrictFreshness {
                el_max_block_age_secs: 60,
                cl_max_slot_age_secs: 60,
            }),
            slot_clock,
            ..policy_with(threshold)
        };
        let clock = SlotClock::new(GENESIS, SPS);
        let policy2 = strict_policy(2, clock);

        // 1. EL expires live at `SLOT10_TS + 61` -> Poll 1 has fresh EL + failing CL:
        //    must disarm and stay `503` (never promote `503 -> 200` on a failing CL poll).
        let mut gate = LocalErrorGate::new();
        let p0 = local_dual(
            batch(
                Ok(ElSyncingResult::Synced),
                Ok(ElBlockResult {
                    number: 100,
                    timestamp: SLOT10_TS,
                }),
            ),
            Ok(cl_synced(14)), // slot 14 ts = SLOT10_TS + 48 -> age 12s at +60
        );
        assert!(
            gate.on_local_poll(&p0, None, policy2, Some(SLOT10_TS + 60))
                .is_none()
        );
        let p1_fresh_el_cl_err = local_dual(
            batch(
                Ok(ElSyncingResult::Synced),
                Ok(ElBlockResult {
                    number: 101,
                    timestamp: SLOT10_TS + 61,
                }),
            ),
            Err(HealthError::Timeout),
        );
        let ret = gate.on_local_poll(&p1_fresh_el_cl_err, None, policy2, Some(SLOT10_TS + 61));
        assert!(
            ret.is_none(),
            "expired EL must disarm before retaining a failing CL sibling"
        );
        assert!(
            !evaluate_parts(policy2, &p1_fresh_el_cl_err, None, ret, || Some(
                SLOT10_TS + 61
            ))
            .is_ready()
        );

        // 2. Symmetric: CL expires live at `SLOT10_TS + 61` -> Poll 1 has fresh CL + failing EL:
        //    must disarm and stay `503`.
        let mut gate_cl = LocalErrorGate::new();
        let p0_cl_old = local_dual(
            batch(
                Ok(ElSyncingResult::Synced),
                Ok(ElBlockResult {
                    number: 100,
                    timestamp: SLOT10_TS + 50,
                }),
            ),
            Ok(cl_synced(10)), // slot 10 ts = SLOT10_TS -> age 60s at +60, 61s at +61
        );
        assert!(
            gate_cl
                .on_local_poll(&p0_cl_old, None, policy2, Some(SLOT10_TS + 60))
                .is_none()
        );
        let p1_el_err_fresh_cl = local_dual(Err(HealthError::Timeout), Ok(cl_synced(15)));
        let ret_cl =
            gate_cl.on_local_poll(&p1_el_err_fresh_cl, None, policy2, Some(SLOT10_TS + 61));
        assert!(
            ret_cl.is_none(),
            "expired CL must disarm before retaining a failing EL sibling"
        );

        // 3. Mid-retention (`threshold = 3`): Poll 1 retains EL (age 60s) with fresh CL;
        //    at +61s EL expires live -> Poll 2 fresh EL + failing CL must disarm.
        let policy3 = strict_policy(3, clock);
        let mut gate3 = LocalErrorGate::new();
        gate3.on_local_poll(&p0, None, policy3, Some(SLOT10_TS + 59));
        let mid_el_err = local_dual(Err(HealthError::Timeout), Ok(cl_synced(15)));
        assert_eq!(
            gate3
                .on_local_poll(&mid_el_err, None, policy3, Some(SLOT10_TS + 60))
                .unwrap()
                .streak
                .get(),
            1
        );
        assert!(
            gate3
                .on_local_poll(&p1_fresh_el_cl_err, None, policy3, Some(SLOT10_TS + 61))
                .is_none()
        );

        // 4. Legitimate full recovery (both layers fresh) still recovers `503 -> 200` and re-arms.
        let both_fresh = local_dual(
            batch(
                Ok(ElSyncingResult::Synced),
                Ok(ElBlockResult {
                    number: 102,
                    timestamp: SLOT10_TS + 61,
                }),
            ),
            Ok(cl_synced(15)),
        );
        assert!(
            gate3
                .on_local_poll(&both_fresh, None, policy3, Some(SLOT10_TS + 61))
                .is_none()
        );
        assert_eq!(
            gate3
                .on_local_poll(&mid_el_err, None, policy3, Some(SLOT10_TS + 62))
                .unwrap()
                .streak
                .get(),
            1
        );

        // 5. Retained CL `head_slot` is evaluated live against `SlotClock` (60s ok, 61s stale,
        //    disabled when `slot_clock == None`, fail-closed when `now == None`).
        let mut gate_slot = LocalErrorGate::new();
        gate_slot.on_local_poll(&p0_cl_old, None, policy3, Some(SLOT10_TS + 59));
        let cl_err = local_dual(
            batch(
                Ok(ElSyncingResult::Synced),
                Ok(ElBlockResult {
                    number: 101,
                    timestamp: SLOT10_TS + 60,
                }),
            ),
            Err(HealthError::Timeout),
        );
        let ret_slot = gate_slot.on_local_poll(&cl_err, None, policy3, Some(SLOT10_TS + 60));
        assert!(ret_slot.is_some());
        let eval_60 = evaluate_parts(policy3, &cl_err, None, ret_slot, || Some(SLOT10_TS + 60));
        assert!(eval_60.is_ready());
        assert_eq!(
            eval_60.cl_slot_fresh.unwrap().to_string(),
            "slot 10, age 60s"
        );
        let eval_61 = evaluate_parts(policy3, &cl_err, None, ret_slot, || Some(SLOT10_TS + 61));
        assert!(!eval_61.is_ready());
        assert_eq!(
            eval_61.cl_slot_fresh.unwrap().to_string(),
            "slot 10 stale: 61s (max 60)"
        );
        let eval_disabled = evaluate_parts(strict_policy(3, None), &cl_err, None, ret_slot, || {
            Some(SLOT10_TS + 61)
        });
        assert!(eval_disabled.is_ready());
        assert_eq!(
            eval_disabled.cl_slot_fresh.unwrap().to_string(),
            "slot 10 (age check disabled)"
        );
        let eval_no_clock = evaluate_parts(policy3, &cl_err, None, ret_slot, || None);
        assert!(!eval_no_clock.is_ready());
        assert_eq!(
            eval_no_clock.cl_slot_fresh.unwrap().to_string(),
            "system clock before unix epoch"
        );

        // 6. `ClockUnavailable` (`now == None`) and strict expiry on `on_reference_poll` disarm
        //    (verified with follow-up failing local polls under `threshold = 3` so disarm is proved).
        let ref_ok = ReferenceProbe {
            state: ReferenceState::Active(ReferenceSample {
                block_number: 101,
                block_lag: 0,
            }),
            errors: Vec::new(),
        };
        assert!(
            gate_slot
                .on_reference_poll(&cl_err, &ref_ok, policy3, Some(SLOT10_TS + 61))
                .is_none()
        );
        assert!(
            gate_slot
                .on_local_poll(&cl_err, Some(&ref_ok), policy3, Some(SLOT10_TS + 60))
                .is_none(),
            "strict expiry on reference tick must disarm gate"
        );
        // Re-arm then verify `now == None` disarms on both local and reference polls.
        gate_slot.on_local_poll(&both_fresh, Some(&ref_ok), policy3, Some(SLOT10_TS + 61));
        assert!(
            gate_slot
                .on_local_poll(&cl_err, Some(&ref_ok), policy3, None)
                .is_none()
        );
        assert!(
            gate_slot
                .on_local_poll(&cl_err, Some(&ref_ok), policy3, Some(SLOT10_TS + 62))
                .is_none(),
            "ClockUnavailable on local poll must disarm gate"
        );
        gate_slot.on_local_poll(&both_fresh, Some(&ref_ok), policy3, Some(SLOT10_TS + 61));
        let armed_ret =
            gate_slot.on_local_poll(&cl_err, Some(&ref_ok), policy3, Some(SLOT10_TS + 62));
        assert!(armed_ret.is_some());
        assert!(
            gate_slot
                .on_reference_poll(&cl_err, &ref_ok, policy3, None)
                .is_none()
        );
        assert!(
            gate_slot
                .on_local_poll(&cl_err, Some(&ref_ok), policy3, Some(SLOT10_TS + 62))
                .is_none(),
            "ClockUnavailable on reference tick must disarm gate"
        );

        // 7. Armed `prev` is still fresh, one layer hits `HealthError`, and the sibling returns
        //    a fresh-format response whose timestamp/slot is already stale (> max_age):
        //    post-candidate `evaluate_parts` check disarms and fails closed immediately.
        let mut gate_sibling_stale = LocalErrorGate::new();
        gate_sibling_stale.on_local_poll(&both_fresh, Some(&ref_ok), policy3, Some(SLOT10_TS + 61));
        let stale_el_cl_err = local_dual(
            batch(
                Ok(ElSyncingResult::Synced),
                Ok(ElBlockResult {
                    number: 102,
                    timestamp: SLOT10_TS, // age 62s > 60s at +62, even though prev EL (ts=+61) is fresh
                }),
            ),
            Err(HealthError::Timeout),
        );
        assert!(
            gate_sibling_stale
                .on_local_poll(
                    &stale_el_cl_err,
                    Some(&ref_ok),
                    policy3,
                    Some(SLOT10_TS + 62)
                )
                .is_none()
        );
        assert!(
            gate_sibling_stale
                .on_local_poll(&cl_err, Some(&ref_ok), policy3, Some(SLOT10_TS + 62))
                .is_none(),
            "stale sibling must disarm gate"
        );
    }
}
