//! Prometheus text-format metrics for `rgraphd`.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// HTTP endpoints tracked by metrics and audit logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub enum Endpoint {
    Pair = 0,
    Yens = 1,
    Shortest = 2,
    Pattern = 3,
    Expand = 4,
    JobsSubmit = 5,
    JobsGet = 6,
    JobsList = 7,
    JobsDelete = 8,
    Schema = 9,
    Reload = 10,
    NodeGet = 11,
    Components = 12,
    Reach = 13,
    Meet = 14,
    Cycles = 15,
    Ppr = 16,
    NodeSearch = 17,
    Delta = 18,
    Graphs = 19,
    Mcp = 20,
    Sync = 21,
}

impl Endpoint {
    pub const ALL: [Self; 22] = [
        Self::Pair,
        Self::Yens,
        Self::Shortest,
        Self::Pattern,
        Self::Expand,
        Self::JobsSubmit,
        Self::JobsGet,
        Self::JobsList,
        Self::JobsDelete,
        Self::Schema,
        Self::Reload,
        Self::NodeGet,
        Self::Components,
        Self::Reach,
        Self::Meet,
        Self::Cycles,
        Self::Ppr,
        Self::NodeSearch,
        Self::Delta,
        Self::Graphs,
        Self::Mcp,
        Self::Sync,
    ];

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Pair => "/paths/pair",
            Self::Yens => "/paths/yens",
            Self::Shortest => "/paths/shortest",
            Self::Pattern => "/paths/pattern",
            Self::Expand => "/paths/expand",
            Self::JobsSubmit => "POST /jobs/cross",
            Self::JobsGet => "GET /jobs/{id}",
            Self::JobsList => "GET /jobs",
            Self::JobsDelete => "DELETE /jobs/{id}",
            Self::Schema => "/schema",
            Self::Reload => "/admin/reload",
            Self::NodeGet => "/nodes/{ref}",
            Self::Components => "/components",
            Self::Reach => "/paths/reach",
            Self::Meet => "/paths/meet",
            Self::Cycles => "/paths/cycles",
            Self::Ppr => "/paths/ppr",
            Self::NodeSearch => "/nodes/search",
            Self::Delta => "/admin/delta",
            Self::Graphs => "/v1/graphs",
            Self::Mcp => "/mcp",
            Self::Sync => "/admin/sync",
        }
    }
}

/// Request rejection reason categories.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub enum Reject {
    BadRequest = 0,
    Unauthorized = 1,
    Forbidden = 2,
    NotFound = 3,
    Conflict = 4,
    PayloadTooLarge = 5,
    QueueTimeout = 6,
    ClientLimit = 7,
    RequestTimeout = 8,
    Internal = 9,
}

impl Reject {
    pub const ALL: [Self; 10] = [
        Self::BadRequest,
        Self::Unauthorized,
        Self::Forbidden,
        Self::NotFound,
        Self::Conflict,
        Self::PayloadTooLarge,
        Self::QueueTimeout,
        Self::ClientLimit,
        Self::RequestTimeout,
        Self::Internal,
    ];

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::BadRequest => "bad_request",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::PayloadTooLarge => "payload_too_large",
            Self::QueueTimeout => "queue_timeout",
            Self::ClientLimit => "client_limit",
            Self::RequestTimeout => "request_timeout",
            Self::Internal => "internal",
        }
    }
}

/// Latency bucket upper bounds in milliseconds.
const BUCKETS_MS: [f64; 10] = [1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 1000.0, 5000.0, 30_000.0];

/// Live gauges sampled at `/metrics` scrape time.
#[derive(Debug, Default, Clone, Copy)]
pub struct Gauges {
    pub snapshot_nodes: u64,
    pub snapshot_edges: u64,
    pub snapshot_created_at: i64,
    pub snapshot_hot_bytes: u64,
    pub accelerator_bytes: u64,
    pub arenas_total: usize,
    pub arenas_in_use: usize,
    pub sparse_arenas_total: usize,
    pub sparse_arenas_in_use: usize,
    pub dense_arenas_total: usize,
    pub dense_arenas_in_use: usize,
    pub jobs_running: usize,
    pub jobs_queued: usize,
    pub jobs_stored: usize,
    pub jobs_result_bytes: u64,
}

#[derive(Debug, Default)]
struct LatencyHist {
    buckets: [AtomicU64; 11],
    sum_us: AtomicU64,
    count: AtomicU64,
}

impl LatencyHist {
    fn observe(&self, dur: Duration) {
        let ms = dur.as_secs_f64() * 1000.0;
        let us = u64::try_from(dur.as_micros()).unwrap_or(u64::MAX);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        let idx = BUCKETS_MS.iter().position(|&b| ms <= b).unwrap_or(BUCKETS_MS.len());
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
    }
}

/// Lock-free atomic metrics registry rendered in Prometheus exposition format.
#[derive(Debug)]
pub struct Metrics {
    ok_requests: [AtomicU64; 22],
    err_requests: [AtomicU64; 22],
    rejects: [AtomicU64; 10],
    latency: [LatencyHist; 22],
    searches_cancelled: AtomicU64,
    reloads_total: AtomicU64,
    dense_spills_total: AtomicU64,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    #[must_use]
    pub fn new() -> Self {
        Self {
            ok_requests: std::array::from_fn(|_| AtomicU64::new(0)),
            err_requests: std::array::from_fn(|_| AtomicU64::new(0)),
            rejects: std::array::from_fn(|_| AtomicU64::new(0)),
            latency: std::array::from_fn(|_| LatencyHist::default()),
            searches_cancelled: AtomicU64::new(0),
            reloads_total: AtomicU64::new(0),
            dense_spills_total: AtomicU64::new(0),
        }
    }

    pub fn record_ok(&self, ep: Endpoint, dur: Duration) {
        self.ok_requests[ep as usize].fetch_add(1, Ordering::Relaxed);
        self.latency[ep as usize].observe(dur);
    }

    pub fn record_err(&self, ep: Endpoint, reason: Reject, dur: Duration) {
        self.err_requests[ep as usize].fetch_add(1, Ordering::Relaxed);
        self.rejects[reason as usize].fetch_add(1, Ordering::Relaxed);
        self.latency[ep as usize].observe(dur);
    }

    pub fn record_cancelled(&self) {
        self.searches_cancelled.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_reload(&self) {
        self.reloads_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_dense_spill(&self) {
        self.dense_spills_total.fetch_add(1, Ordering::Relaxed);
    }

    #[must_use]
    pub fn dense_spills(&self) -> u64 {
        self.dense_spills_total.load(Ordering::Relaxed)
    }

    /// Render all counters, histograms, and gauges in Prometheus text format.
    #[must_use]
    pub fn render(&self, g: Gauges) -> String {
        let mut out = String::with_capacity(4096);
        out.push_str("# HELP rgraph_requests_total Total HTTP requests by endpoint and outcome.\n");
        out.push_str("# TYPE rgraph_requests_total counter\n");
        for ep in Endpoint::ALL {
            let ok = self.ok_requests[ep as usize].load(Ordering::Relaxed);
            let err = self.err_requests[ep as usize].load(Ordering::Relaxed);
            let lbl = ep.label();
            let _ = writeln!(out, "rgraph_requests_total{{endpoint=\"{lbl}\",status=\"ok\"}} {ok}");
            let _ = writeln!(out, "rgraph_requests_total{{endpoint=\"{lbl}\",status=\"error\"}} {err}");
        }

        out.push_str("# HELP rgraph_rejects_total Total rejected requests by reason.\n");
        out.push_str("# TYPE rgraph_rejects_total counter\n");
        for r in Reject::ALL {
            let n = self.rejects[r as usize].load(Ordering::Relaxed);
            let _ = writeln!(out, "rgraph_rejects_total{{reason=\"{}\"}} {n}", r.label());
        }

        out.push_str("# HELP rgraph_searches_cancelled_total Cooperative search cancellations.\n");
        out.push_str("# TYPE rgraph_searches_cancelled_total counter\n");
        let _ = writeln!(out, "rgraph_searches_cancelled_total {}", self.searches_cancelled.load(Ordering::Relaxed));

        out.push_str("# HELP rgraph_reloads_total Successful snapshot reloads.\n");
        out.push_str("# TYPE rgraph_reloads_total counter\n");
        let _ = writeln!(out, "rgraph_reloads_total {}", self.reloads_total.load(Ordering::Relaxed));

        out.push_str("# HELP rgraph_dense_spills_total Queries promoted from sparse arena to dense spill arena.\n");
        out.push_str("# TYPE rgraph_dense_spills_total counter\n");
        let _ = writeln!(out, "rgraph_dense_spills_total {}", self.dense_spills_total.load(Ordering::Relaxed));

        out.push_str("# HELP rgraph_request_duration_seconds Request latency histogram.\n");
        out.push_str("# TYPE rgraph_request_duration_seconds histogram\n");
        for ep in Endpoint::ALL {
            let hist = &self.latency[ep as usize];
            let mut bucket_vals = [0u64; 11];
            let mut total = 0u64;
            for (i, slot) in bucket_vals.iter_mut().enumerate() {
                let v = hist.buckets[i].load(Ordering::Relaxed);
                *slot = v;
                total += v;
            }
            if total == 0 {
                continue;
            }
            let lbl = ep.label();
            let mut cum = 0u64;
            for (i, &le_ms) in BUCKETS_MS.iter().enumerate() {
                cum += bucket_vals[i];
                let _ = writeln!(
                    out,
                    "rgraph_request_duration_seconds_bucket{{endpoint=\"{lbl}\",le=\"{:.3}\"}} {cum}",
                    le_ms / 1000.0
                );
            }
            cum += bucket_vals[BUCKETS_MS.len()];
            let _ = writeln!(out, "rgraph_request_duration_seconds_bucket{{endpoint=\"{lbl}\",le=\"+Inf\"}} {cum}");
            #[expect(
                clippy::cast_precision_loss,
                reason = "Prometheus duration sum is formatted as floating-point seconds"
            )]
            let sum_s = hist.sum_us.load(Ordering::Relaxed) as f64 / 1_000_000.0;
            let _ = writeln!(out, "rgraph_request_duration_seconds_sum{{endpoint=\"{lbl}\"}} {sum_s:.6}");
            // Emit `_count` equal to `le="+Inf"` from the same snapshot to uphold Prometheus invariants.
            let _ = writeln!(out, "rgraph_request_duration_seconds_count{{endpoint=\"{lbl}\"}} {cum}");
        }

        out.push_str("# TYPE rgraph_snapshot_nodes gauge\n");
        let _ = writeln!(out, "rgraph_snapshot_nodes {}", g.snapshot_nodes);
        out.push_str("# TYPE rgraph_snapshot_edges gauge\n");
        let _ = writeln!(out, "rgraph_snapshot_edges {}", g.snapshot_edges);
        out.push_str("# TYPE rgraph_snapshot_created_at gauge\n");
        let _ = writeln!(out, "rgraph_snapshot_created_at {}", g.snapshot_created_at);
        out.push_str("# TYPE rgraph_snapshot_hot_bytes gauge\n");
        let _ = writeln!(out, "rgraph_snapshot_hot_bytes {}", g.snapshot_hot_bytes);
        out.push_str("# HELP rgraph_accelerator_bytes Total resident RAM bytes of profile accelerators.\n");
        out.push_str("# TYPE rgraph_accelerator_bytes gauge\n");
        let _ = writeln!(out, "rgraph_accelerator_bytes {}", g.accelerator_bytes);
        out.push_str("# TYPE rgraph_arenas_total gauge\n");
        let _ = writeln!(out, "rgraph_arenas_total {}", g.arenas_total);
        out.push_str("# TYPE rgraph_arenas_in_use gauge\n");
        let _ = writeln!(out, "rgraph_arenas_in_use {}", g.arenas_in_use);
        out.push_str("# TYPE rgraph_sparse_arenas_total gauge\n");
        let _ = writeln!(out, "rgraph_sparse_arenas_total {}", g.sparse_arenas_total);
        out.push_str("# TYPE rgraph_sparse_arenas_in_use gauge\n");
        let _ = writeln!(out, "rgraph_sparse_arenas_in_use {}", g.sparse_arenas_in_use);
        out.push_str("# TYPE rgraph_dense_arenas_total gauge\n");
        let _ = writeln!(out, "rgraph_dense_arenas_total {}", g.dense_arenas_total);
        out.push_str("# TYPE rgraph_dense_arenas_in_use gauge\n");
        let _ = writeln!(out, "rgraph_dense_arenas_in_use {}", g.dense_arenas_in_use);
        out.push_str("# TYPE rgraph_jobs_running gauge\n");
        let _ = writeln!(out, "rgraph_jobs_running {}", g.jobs_running);
        out.push_str("# TYPE rgraph_jobs_queued gauge\n");
        let _ = writeln!(out, "rgraph_jobs_queued {}", g.jobs_queued);
        out.push_str("# TYPE rgraph_jobs_stored gauge\n");
        let _ = writeln!(out, "rgraph_jobs_stored {}", g.jobs_stored);
        out.push_str("# TYPE rgraph_jobs_result_bytes gauge\n");
        let _ = writeln!(out, "rgraph_jobs_result_bytes {}", g.jobs_result_bytes);
        out
    }
}
