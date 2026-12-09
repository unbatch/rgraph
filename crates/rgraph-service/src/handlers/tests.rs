//! Unit tests for HTTP handler helpers and cooperative `CancelOnDrop` cancellation.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use rgraph_core::ingest::{SynthConfig, generate_synthetic};

use crate::{AuditSink, Client, Config, State};

use super::query::{percent_decode, query_param};
use super::{
    CancelOnDrop, SparseAttempt, run_blocking_cancellable_with_timeout, run_with_sparse_or_dense, validate_cost_cap,
    validate_hops,
};

fn test_state() -> Arc<State> {
    let snap = generate_synthetic(&SynthConfig {
        node_count: 16,
        avg_degree: 2.0,
        hub_count: 0,
        seed: 7,
        include_attrs: false,
        dataset: "handlers-unit".into(),
        schema: None,
    });
    let client = Client {
        name: "solo".into(),
        token: "solo-test-token-1234567890".into(),
        admin: false,
        max_searches: Some(1),
        interactive: true,
        allowed_graphs: None,
    };
    let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), PathBuf::from("handlers-unit.rgraph"), vec![client]);
    cfg.audit = AuditSink::Discard;
    State::from_snapshot(cfg, snap, None).expect("test state")
}

#[tokio::test]
async fn cancel_on_drop_sets_flag_and_exits_worker_promptly_before_timeout() {
    let state = test_state();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (exited_tx, exited_rx) = tokio::sync::oneshot::channel();

    let mut fut =
        Box::pin(run_blocking_cancellable_with_timeout(&state, Duration::from_secs(30), move |cancel, _dl| {
            let _ = started_tx.send(Arc::clone(&cancel));
            let t0 = Instant::now();
            while !cancel.load(Ordering::Relaxed) && t0.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(2));
            }
            let saw_cancel = cancel.load(Ordering::Relaxed);
            let _ = exited_tx.send(saw_cancel);
            Ok(((), saw_cancel))
        }));

    let cancel_flag = tokio::select! {
        res = &mut fut => panic!("worker should still be waiting on cancel before drop: {res:?}"),
        started = started_rx => started.expect("worker must send started signal"),
    };

    assert!(!cancel_flag.load(Ordering::Relaxed), "cancel must remain false while future is alive");

    let dropped_at = Instant::now();
    drop(fut);

    assert!(
        cancel_flag.load(Ordering::Relaxed),
        "CancelOnDrop must set cancel=true immediately when the handler future is dropped"
    );

    let worker_saw_cancel = tokio::time::timeout(Duration::from_secs(2), exited_rx)
        .await
        .expect("blocking worker must exit promptly well before 30s timeout")
        .expect("worker exit channel");
    assert!(worker_saw_cancel, "blocking worker must observe cancel=true");
    assert!(
        dropped_at.elapsed() < Duration::from_secs(2),
        "blocking worker took too long to exit after drop: {:?}",
        dropped_at.elapsed()
    );
}

#[tokio::test]
async fn run_blocking_cancellable_normal_completion_succeeds() {
    let state = test_state();
    let val = run_blocking_cancellable_with_timeout(&state, Duration::from_secs(5), |cancel, _dl| {
        assert!(!cancel.load(Ordering::Relaxed));
        Ok((42usize, false))
    })
    .await
    .expect("normal completion must return Ok");
    assert_eq!(val, 42);
}

#[tokio::test]
async fn run_blocking_cancellable_timeout_cancels_worker_and_returns_504() {
    let state = test_state();
    let (flag_tx, flag_rx) = tokio::sync::oneshot::channel();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();

    let err = run_blocking_cancellable_with_timeout(&state, Duration::from_millis(40), move |cancel, _dl| {
        let _ = flag_tx.send(Arc::clone(&cancel));
        let t0 = Instant::now();
        while !cancel.load(Ordering::Relaxed) && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(2));
        }
        let _ = done_tx.send(cancel.load(Ordering::Relaxed));
        Ok(((), cancel.load(Ordering::Relaxed)))
    })
    .await
    .expect_err("must time out");

    assert_eq!(err.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(err.error, "request_timeout");

    let flag = flag_rx.await.expect("flag");
    assert!(flag.load(Ordering::Relaxed), "timeout must set cancel=true");
    let saw_cancel = tokio::time::timeout(Duration::from_secs(2), done_rx).await.expect("worker exit").expect("done");
    assert!(saw_cancel);
}

#[test]
fn cancel_on_drop_guard_sets_flag_on_drop() {
    let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let _guard = CancelOnDrop(Arc::clone(&flag));
        assert!(!flag.load(Ordering::Relaxed));
    }
    assert!(flag.load(Ordering::Relaxed));
}

#[test]
fn validate_hops_and_cost_cap_boundaries() {
    assert!(validate_hops(0).is_err());
    assert_eq!(validate_hops(1).unwrap(), 1);
    assert_eq!(validate_hops(16).unwrap(), 16);
    assert!(validate_hops(17).is_err());

    assert!(validate_cost_cap(0.0).is_err());
    assert!(validate_cost_cap(-0.1).is_err());
    assert!(validate_cost_cap(f64::NAN).is_err());
    assert!(validate_cost_cap(f64::INFINITY).is_err());
    assert!(validate_cost_cap(f64::NEG_INFINITY).is_err());
    assert!((validate_cost_cap(0.25).unwrap() - 0.25).abs() < f64::EPSILON);
}

#[test]
fn query_param_and_percent_decode_edge_cases() {
    assert_eq!(percent_decode(""), "");
    assert_eq!(percent_decode("hello+world%20%2F%3A"), "hello world /:");
    assert_eq!(percent_decode("%2"), "%2");
    assert_eq!(percent_decode("%ZZ"), "%ZZ");

    assert_eq!(query_param(None, "ref"), None);
    assert_eq!(query_param(Some("a=1&ref=Person%3AAlice+Smith&b=2"), "ref").as_deref(), Some("Person:Alice Smith"));
    assert_eq!(query_param(Some("a=1&b=2"), "ref"), None);
}

#[tokio::test]
async fn run_with_sparse_or_dense_drop_in_sparse_phase_releases_arena_and_client_slot() {
    let state = test_state();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (exited_tx, exited_rx) = tokio::sync::oneshot::channel();

    let mut fut = Box::pin(run_with_sparse_or_dense(
        &state,
        "solo",
        16,
        move |_lease, cancel, _dl| {
            let _ = started_tx.send(Arc::clone(&cancel));
            let t0 = Instant::now();
            while !cancel.load(Ordering::Relaxed) && t0.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(2));
            }
            let saw = cancel.load(Ordering::Relaxed);
            let _ = exited_tx.send(saw);
            Ok((SparseAttempt::<(), ()>::Done(()), saw))
        },
        |_lease, (), _cancel, _dl| unreachable!("dense phase must not run"),
    ));

    let cancel_flag = tokio::select! {
        res = &mut fut => panic!("sparse worker should be blocked until drop: {res:?}"),
        started = started_rx => started.expect("sparse worker started"),
    };

    assert_eq!(state.arenas.sparse_in_use(), 1, "sparse arena must be leased while worker runs");
    assert!(state.client_limits.try_acquire("solo").is_err(), "solo client slot (max_searches=1) must be occupied");

    drop(fut);
    assert!(cancel_flag.load(Ordering::Relaxed), "CancelOnDrop must set cancel=true immediately on drop");

    let saw_cancel = tokio::time::timeout(Duration::from_secs(2), exited_rx)
        .await
        .expect("sparse worker must exit promptly after drop")
        .expect("sparse exit signal");
    assert!(saw_cancel);

    // Wait briefly for the blocking closure stack frame (`_lease`, `_slot_guard`) to finish dropping
    // after sending on `exited_tx`.
    let wait_start = Instant::now();
    while (state.arenas.sparse_in_use() != 0 || state.client_limits.try_acquire("solo").is_err())
        && wait_start.elapsed() < Duration::from_secs(2)
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(state.arenas.sparse_in_use(), 0, "sparse arena must be returned after cancelled worker exits");
    assert!(
        state.client_limits.try_acquire("solo").is_ok(),
        "client slot must be released after cancelled worker exits"
    );
}

#[tokio::test]
async fn run_with_sparse_or_dense_drop_in_dense_phase_releases_arena_and_client_slot() {
    let state = test_state();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (exited_tx, exited_rx) = tokio::sync::oneshot::channel();

    let mut fut = Box::pin(run_with_sparse_or_dense(
        &state,
        "solo",
        16,
        |_lease, _cancel, _dl| Ok((SparseAttempt::<(), usize>::NeedsDense(7), false)),
        move |_lease, ctx, cancel, _dl| {
            assert_eq!(ctx, 7);
            let _ = started_tx.send(Arc::clone(&cancel));
            let t0 = Instant::now();
            while !cancel.load(Ordering::Relaxed) && t0.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(2));
            }
            let saw = cancel.load(Ordering::Relaxed);
            let _ = exited_tx.send(saw);
            Ok(((), saw))
        },
    ));

    let cancel_flag = tokio::select! {
        res = &mut fut => panic!("dense worker should be blocked until drop: {res:?}"),
        started = started_rx => started.expect("dense worker started"),
    };

    assert_eq!(state.arenas.sparse_in_use(), 0, "sparse arena must already be released before dense phase");
    assert_eq!(state.arenas.dense_in_use(), 1, "dense arena must be leased during dense phase");
    assert!(state.client_limits.try_acquire("solo").is_err(), "solo client slot must remain occupied during dense");

    drop(fut);
    assert!(cancel_flag.load(Ordering::Relaxed), "CancelOnDrop must set cancel=true immediately on drop");

    let saw_cancel = tokio::time::timeout(Duration::from_secs(2), exited_rx)
        .await
        .expect("dense worker must exit promptly after drop")
        .expect("dense exit signal");
    assert!(saw_cancel);

    let wait_start = Instant::now();
    while (state.arenas.dense_in_use() != 0 || state.client_limits.try_acquire("solo").is_err())
        && wait_start.elapsed() < Duration::from_secs(2)
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(state.arenas.dense_in_use(), 0, "dense arena must be returned after cancelled worker exits");
    assert!(
        state.client_limits.try_acquire("solo").is_ok(),
        "client slot must be released after cancelled dense worker exits"
    );
}
