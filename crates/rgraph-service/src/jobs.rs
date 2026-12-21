//! Async cross-product jobs (`left x right`) with `batch_workers` parallel chunking,
//! cooperative cancellation, background expiration sweeping, and optional disk persistence (`jobs_dir`).

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path as AxumPath, State as AxumState};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio::task::JoinSet;

use super::dto::{
    CrossMatchOut, CrossRequest, PathOut, parse_direction, parse_edge_predicate_with_named, parse_edge_types,
    parse_label_filter,
};
use super::handlers::{Audit, Failure, resolve_graph_slot, validate_cost_cap, validate_hops};
use super::metrics::{Endpoint, Reject};
use super::{State, select_accelerator};
use rgraph_core::engine::QueryEngine;
use rgraph_core::graph::{CancelToken, NodeId};
use rgraph_core::hash::FastSet;
use rgraph_core::search::{Potential, Terminals};
use rgraph_core::temporal::TemporalBounds;

mod arc_vec_serde {
    use super::{Arc, Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<T: Serialize, S: Serializer>(v: &Arc<Vec<T>>, s: S) -> Result<S::Ok, S::Error> {
        v.as_slice().serialize(s)
    }

    pub fn deserialize<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Arc<Vec<T>>, D::Error> {
        Vec::<T>::deserialize(d).map(Arc::new)
    }

    pub fn is_empty<T>(v: &Arc<Vec<T>>) -> bool {
        v.is_empty()
    }
}

enum PersistOp {
    Write(JobRecord),
    Remove(Vec<String>),
}

/// Lifecycle state of an async cross-product job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}

/// Summary view returned by `GET /jobs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobSummaryOut {
    pub id: String,
    pub client: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset: Option<String>,
    pub status: JobStatus,
    pub created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    pub pairs_total: u64,
    pub matches_count: usize,
    pub result_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Full view returned by `GET /jobs/{id}` and persisted to `<jobs_dir>/<id>.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobRecord {
    pub id: String,
    pub client: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset: Option<String>,
    pub status: JobStatus,
    pub created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    pub pairs_total: u64,
    pub settled: u64,
    pub relaxed: u64,
    pub result_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, with = "arc_vec_serde", skip_serializing_if = "arc_vec_serde::is_empty")]
    pub matches: Arc<Vec<CrossMatchOut>>,
}

impl JobRecord {
    #[must_use]
    pub fn summary(&self) -> JobSummaryOut {
        JobSummaryOut {
            id: self.id.clone(),
            client: self.client.clone(),
            dataset: self.dataset.clone(),
            status: self.status,
            created_at: self.created_at,
            finished_at: self.finished_at,
            pairs_total: self.pairs_total,
            matches_count: self.matches.len(),
            result_bytes: self.result_bytes,
            error: self.error.clone(),
        }
    }
}

struct JobEntry {
    record: JobRecord,
    cancel: Arc<AtomicBool>,
    finished_instant: Option<Instant>,
}

struct QueuedTask {
    id: String,
    dataset: String,
    req: CrossRequest,
    cancel: Arc<AtomicBool>,
}

struct JobsInner {
    entries: HashMap<String, JobEntry>,
    queue: VecDeque<QueuedTask>,
    running: usize,
    stored_bytes: u64,
}

/// Async cross-product job manager with bounded queue, cooperative cancellation, and optional
/// ordered on-disk persistence in `jobs_dir`.
pub struct Jobs {
    inner: Mutex<JobsInner>,
    next_seq: AtomicU64,
    max_running: usize,
    max_queued: usize,
    max_job_result_bytes: u64,
    max_results_bytes: u64,
    ttl: Duration,
    persist_tx: Mutex<Option<mpsc::Sender<PersistOp>>>,
    persist_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl std::fmt::Debug for Jobs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Jobs")
            .field("max_running", &self.max_running)
            .field("max_queued", &self.max_queued)
            .field("persistent", &self.persist_tx.lock().unwrap_or_else(PoisonError::into_inner).is_some())
            .finish_non_exhaustive()
    }
}

/// Validate a persisted job identifier before constructing a filename inside `jobs_dir`.
fn is_safe_job_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

impl Jobs {
    /// Initialize the job store, reloading any persisted job records from `jobs_dir`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `jobs_dir` cannot be created or read.
    pub fn new(
        max_running: usize,
        max_queued: usize,
        max_job_result_bytes: u64,
        max_results_bytes: u64,
        ttl: Duration,
        jobs_dir: Option<PathBuf>,
    ) -> std::io::Result<Self> {
        let mut entries = HashMap::new();
        let mut stored_bytes = 0u64;
        let mut max_seq = 0u64;

        if let Some(ref dir) = jobs_dir {
            fs::create_dir_all(dir)?;
            let mut rewrite_failed = Vec::new();
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("json") {
                    continue;
                }
                if let Ok(text) = fs::read_to_string(&path)
                    && let Ok(mut rec) = serde_json::from_str::<JobRecord>(&text)
                {
                    if !is_safe_job_id(&rec.id) {
                        continue;
                    }
                    if let Some(seq_str) = rec.id.rsplit('-').next()
                        && let Ok(seq) = seq_str.parse::<u64>()
                    {
                        max_seq = max_seq.max(seq);
                    }
                    if matches!(rec.status, JobStatus::Queued | JobStatus::Running) {
                        rec.status = JobStatus::Failed;
                        rec.error = Some("service restarted before job completed".to_string());
                        rec.finished_at = Some(now_unix());
                        rewrite_failed.push(rec.clone());
                    }
                    stored_bytes = stored_bytes.saturating_add(rec.result_bytes);
                    entries.insert(
                        rec.id.clone(),
                        JobEntry {
                            record: rec,
                            cancel: Arc::new(AtomicBool::new(false)),
                            finished_instant: Some(Instant::now()),
                        },
                    );
                }
            }
            for rec in &rewrite_failed {
                write_record_sync(dir, rec);
            }
            if stored_bytes > max_results_bytes {
                let mut order: Vec<(i64, String)> = entries
                    .values()
                    .map(|e| (e.record.finished_at.unwrap_or(e.record.created_at), e.record.id.clone()))
                    .collect();
                order.sort();
                for (_, id) in order {
                    if stored_bytes <= max_results_bytes {
                        break;
                    }
                    if let Some(removed) = entries.remove(&id) {
                        stored_bytes = stored_bytes.saturating_sub(removed.record.result_bytes);
                        let _ = fs::remove_file(dir.join(format!("{id}.json")));
                    }
                }
            }
        }

        let (persist_tx, persist_handle) = match jobs_dir {
            Some(dir) => {
                let (tx, rx) = mpsc::channel::<PersistOp>();
                let handle = std::thread::Builder::new().name("rgraphd-jobs-io".into()).spawn(move || {
                    while let Ok(op) = rx.recv() {
                        match op {
                            PersistOp::Write(rec) => write_record_sync(&dir, &rec),
                            PersistOp::Remove(ids) => {
                                for id in ids {
                                    if is_safe_job_id(&id) {
                                        let _ = fs::remove_file(dir.join(format!("{id}.json")));
                                    }
                                }
                            }
                        }
                    }
                });
                match handle {
                    Ok(h) => (Some(tx), Some(h)),
                    Err(_) => (None, None),
                }
            }
            None => (None, None),
        };

        Ok(Self {
            inner: Mutex::new(JobsInner { entries, queue: VecDeque::new(), running: 0, stored_bytes }),
            next_seq: AtomicU64::new(max_seq + 1),
            max_running: max_running.max(1),
            max_queued,
            max_job_result_bytes,
            max_results_bytes,
            ttl,
            persist_tx: Mutex::new(persist_tx),
            persist_handle: Mutex::new(persist_handle),
        })
    }

    pub fn counts(&self) -> (usize, usize, usize, u64) {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        (g.running, g.queue.len(), g.entries.len(), g.stored_bytes)
    }

    /// Cancel all running/queued jobs during graceful shutdown and persist cancelled queued jobs.
    pub fn cancel_all(&self) {
        let to_persist: Vec<JobRecord> = {
            let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            let now = now_unix();
            let mut cancelled_queued = Vec::new();
            for entry in g.entries.values_mut() {
                entry.cancel.store(true, Ordering::Relaxed);
                if entry.record.status == JobStatus::Queued {
                    entry.record.status = JobStatus::Cancelled;
                    entry.record.finished_at = Some(now);
                    entry.finished_instant = Some(Instant::now());
                    cancelled_queued.push(entry.record.clone());
                }
            }
            g.queue.clear();
            cancelled_queued
        };
        for rec in to_persist {
            self.spawn_persist(rec);
        }
    }

    /// Close the persistence channel and wait for all queued disk writes to flush on shutdown.
    pub fn shutdown_persist(&self) {
        let _ = self.persist_tx.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(h) = self.persist_handle.lock().unwrap_or_else(PoisonError::into_inner).take() {
            let _ = h.join();
        }
    }

    /// Evict expired finished jobs from memory and return their IDs so disk cleanup happens
    /// outside the mutex on a blocking thread.
    fn collect_expired(&self, inner: &mut JobsInner) -> Vec<String> {
        let now = Instant::now();
        let ttl = self.ttl;
        let expired: Vec<String> = inner
            .entries
            .iter()
            .filter_map(|(id, e)| {
                let fin = e.finished_instant?;
                (now.duration_since(fin) >= ttl).then(|| id.clone())
            })
            .collect();
        for id in &expired {
            if let Some(removed) = inner.entries.remove(id) {
                inner.stored_bytes = inner.stored_bytes.saturating_sub(removed.record.result_bytes);
            }
        }
        expired
    }

    /// Evict oldest finished jobs until `stored_bytes + incoming <= max_results_bytes`.
    fn evict_for_budget(&self, inner: &mut JobsInner, incoming: u64) -> Vec<String> {
        let mut evicted = Vec::new();
        if inner.stored_bytes.saturating_add(incoming) <= self.max_results_bytes {
            return evicted;
        }
        let mut finished: Vec<(i64, String)> = inner
            .entries
            .values()
            .filter(|e| matches!(e.record.status, JobStatus::Completed | JobStatus::Failed | JobStatus::Cancelled))
            .map(|e| (e.record.finished_at.unwrap_or(e.record.created_at), e.record.id.clone()))
            .collect();
        finished.sort();
        for (_, id) in finished {
            if inner.stored_bytes.saturating_add(incoming) <= self.max_results_bytes {
                break;
            }
            if let Some(removed) = inner.entries.remove(&id) {
                inner.stored_bytes = inner.stored_bytes.saturating_sub(removed.record.result_bytes);
                evicted.push(id);
            }
        }
        evicted
    }

    fn spawn_persist(&self, record: JobRecord) {
        if let Some(ref tx) = *self.persist_tx.lock().unwrap_or_else(PoisonError::into_inner) {
            let _ = tx.send(PersistOp::Write(record));
        }
    }

    fn spawn_remove_many(&self, ids: Vec<String>) {
        if ids.is_empty() {
            return;
        }
        if let Some(ref tx) = *self.persist_tx.lock().unwrap_or_else(PoisonError::into_inner) {
            let _ = tx.send(PersistOp::Remove(ids));
        }
    }

    fn generate_id(&self) -> String {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let ts = now_unix();
        format!("job-{ts}-{seq:04}")
    }
}

fn write_record_sync(dir: &Path, rec: &JobRecord) {
    if !is_safe_job_id(&rec.id) {
        return;
    }
    if let Ok(bytes) = serde_json::to_vec(rec) {
        let final_path = dir.join(format!("{}.json", rec.id));
        let tmp_path = dir.join(format!(".{}.json.tmp", rec.id));
        if fs::write(&tmp_path, &bytes).is_ok() {
            let _ = fs::rename(&tmp_path, &final_path);
        }
    }
}

/// Periodic background task that evicts expired finished jobs from RAM and disk.
pub(crate) async fn sweeper(state: Arc<State>) {
    let mut interval = tokio::time::interval(Duration::from_secs(60));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        if state.is_shutting_down() {
            break;
        }
        let expired = {
            let mut inner = state.jobs.inner.lock().unwrap_or_else(PoisonError::into_inner);
            state.jobs.collect_expired(&mut inner)
        };
        state.jobs.spawn_remove_many(expired);
    }
}

fn now_unix() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// `POST /jobs/cross`
pub(super) async fn submit_cross(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    body: Result<Json<CrossRequest>, JsonRejection>,
) -> Response {
    submit_cross_impl(state, headers, None, body).await
}

/// `POST /v1/graphs/{dataset}/jobs/cross`
pub(super) async fn submit_cross_graph(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(dataset): AxumPath<String>,
    body: Result<Json<CrossRequest>, JsonRejection>,
) -> Response {
    submit_cross_impl(state, headers, Some(dataset), body).await
}

async fn submit_cross_impl(
    state: Arc<State>,
    headers: HeaderMap,
    dataset: Option<String>,
    body: Result<Json<CrossRequest>, JsonRejection>,
) -> Response {
    let mut audit = match Audit::begin(&state, &headers, Endpoint::JobsSubmit).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let res = async {
        if state.is_shutting_down() {
            return Err(Failure::shutting_down());
        }
        let slot_graph = resolve_graph_slot(&state, &audit, dataset.as_deref())?;
        let dataset_name = slot_graph.name.clone();
        audit.set("dataset", serde_json::Value::String(dataset_name.clone()));

        let Json(req) = body.map_err(|r| Failure::from_json(&r))?;
        if req.left.is_empty() || req.right.is_empty() {
            return Err(Failure::bad_request("both 'left' and 'right' lists must be non-empty"));
        }
        let pairs_total = (req.left.len() as u64).saturating_mul(req.right.len() as u64);
        if pairs_total > state.config.max_cross_pairs {
            return Err(Failure::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "too_many_pairs",
                Reject::PayloadTooLarge,
                format!("cross product ({pairs_total} pairs) exceeds limit ({})", state.config.max_cross_pairs),
            ));
        }

        // Validate profile / direction / edgeTypes / hops / costCap upfront before accepting 202.
        {
            let snap = &slot_graph.loaded().snapshot;
            QueryEngine::new(snap)
                .with_default_profile(&slot_graph.config.default_profile)
                .resolve_profile(req.profile.as_deref())
                .map_err(|e| Failure::bad_request(e.to_string()))?;
            parse_direction(req.direction.as_deref()).map_err(Failure::bad_request)?;
            parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(Failure::bad_request)?;
            parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
                .map_err(Failure::bad_request)?;
            parse_edge_predicate_with_named(
                req.min_ts,
                req.max_ts,
                req.min_amount,
                req.max_amount,
                req.named_predicates.as_deref(),
            )
            .map_err(Failure::bad_request)?;
            if let Some(h) = req.max_hops {
                validate_hops(h)?;
            }
            if let Some(c) = req.cost_cap {
                validate_cost_cap(c)?;
            }
        }

        let id = state.jobs.generate_id();
        let cancel = Arc::new(AtomicBool::new(false));
        let record = JobRecord {
            id: id.clone(),
            client: audit.client_name().to_string(),
            dataset: Some(dataset_name.clone()),
            status: JobStatus::Queued,
            created_at: now_unix(),
            finished_at: None,
            pairs_total,
            settled: 0,
            relaxed: 0,
            result_bytes: 0,
            error: None,
            matches: Arc::new(Vec::new()),
        };
        let summary = record.summary();
        let persist_queued = record.clone();

        let expired = {
            let mut inner = state.jobs.inner.lock().unwrap_or_else(PoisonError::into_inner);
            let exp = state.jobs.collect_expired(&mut inner);
            if inner.queue.len() >= state.jobs.max_queued {
                state.jobs.spawn_remove_many(exp);
                return Err(Failure::new(
                    StatusCode::CONFLICT,
                    "job_queue_full",
                    Reject::Conflict,
                    format!("job queue is full ({})", state.jobs.max_queued),
                ));
            }
            inner.entries.insert(id.clone(), JobEntry { record, cancel: Arc::clone(&cancel), finished_instant: None });
            inner.queue.push_back(QueuedTask { id, dataset: dataset_name, req, cancel });
            exp
        };
        state.jobs.spawn_remove_many(expired);
        state.jobs.spawn_persist(persist_queued);

        kick_scheduler(&state);
        Ok((StatusCode::ACCEPTED, Json(summary)).into_response())
    }
    .await;

    audit.finish(res)
}

fn can_access_job_dataset(audit: &Audit<'_>, state: &State, rec: &JobRecord) -> bool {
    let dataset = rec.dataset.as_deref().unwrap_or(&state.default_graph);
    audit.can_access_graph(dataset)
}

/// `GET /jobs`
pub(super) async fn list_jobs(AxumState(state): AxumState<Arc<State>>, headers: HeaderMap) -> Response {
    let audit = match Audit::begin(&state, &headers, Endpoint::JobsList).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let is_admin = audit.is_admin();
    let client = audit.client_name().to_string();
    let (mut list, expired) = {
        let mut inner = state.jobs.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let exp = state.jobs.collect_expired(&mut inner);
        let items: Vec<JobSummaryOut> = inner
            .entries
            .values()
            .filter(|e| (is_admin || e.record.client == client) && can_access_job_dataset(&audit, &state, &e.record))
            .map(|e| e.record.summary())
            .collect();
        (items, exp)
    };
    state.jobs.spawn_remove_many(expired);
    list.sort_by(|a, b| b.created_at.cmp(&a.created_at).then_with(|| b.id.cmp(&a.id)));
    audit.finish(Ok(Json(list).into_response()))
}

/// `GET /jobs/{id}`
pub(super) async fn get_job(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let audit = match Audit::begin(&state, &headers, Endpoint::JobsGet).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let is_admin = audit.is_admin();
    let client = audit.client_name().to_string();
    let (res, expired) = {
        let mut inner = state.jobs.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let exp = state.jobs.collect_expired(&mut inner);
        let out = match inner.entries.get(&id) {
            Some(entry) if !can_access_job_dataset(&audit, &state, &entry.record) => Err(Failure::new(
                StatusCode::FORBIDDEN,
                "forbidden",
                Reject::Forbidden,
                "client is not permitted to access this job's dataset",
            )),
            Some(entry) if is_admin || entry.record.client == client => Ok(entry.record.clone()),
            Some(_) => Err(Failure::new(
                StatusCode::FORBIDDEN,
                "forbidden",
                Reject::Forbidden,
                "job belongs to another client",
            )),
            None => Err(Failure::not_found("job_not_found", format!("job '{id}' not found"))),
        };
        (out, exp)
    };
    state.jobs.spawn_remove_many(expired);
    audit.finish(res.map(|rec| Json(rec).into_response()))
}

/// `DELETE /jobs/{id}` — cancels a running/queued job immediately or deletes a finished job.
pub(super) async fn delete_job(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let audit = match Audit::begin(&state, &headers, Endpoint::JobsDelete).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let is_admin = audit.is_admin();
    let client = audit.client_name().to_string();
    let mut persist_rec: Option<JobRecord> = None;
    let mut remove_ids: Vec<String> = Vec::new();
    let res = {
        let mut inner = state.jobs.inner.lock().unwrap_or_else(PoisonError::into_inner);
        remove_ids.extend(state.jobs.collect_expired(&mut inner));
        let Some(entry) = inner.entries.get_mut(&id) else {
            state.jobs.spawn_remove_many(remove_ids);
            return audit.finish(Err(Failure::not_found("job_not_found", format!("job '{id}' not found"))));
        };
        if !can_access_job_dataset(&audit, &state, &entry.record) {
            state.jobs.spawn_remove_many(remove_ids);
            return audit.finish(Err(Failure::new(
                StatusCode::FORBIDDEN,
                "forbidden",
                Reject::Forbidden,
                "client is not permitted to access this job's dataset",
            )));
        }
        if !is_admin && entry.record.client != client {
            state.jobs.spawn_remove_many(remove_ids);
            return audit.finish(Err(Failure::new(
                StatusCode::FORBIDDEN,
                "forbidden",
                Reject::Forbidden,
                "job belongs to another client",
            )));
        }
        match entry.record.status {
            JobStatus::Queued => {
                entry.cancel.store(true, Ordering::Relaxed);
                entry.record.status = JobStatus::Cancelled;
                entry.record.finished_at = Some(now_unix());
                entry.finished_instant = Some(Instant::now());
                let rec_clone = entry.record.clone();
                let summary = rec_clone.summary();
                inner.queue.retain(|q| q.id != id);
                persist_rec = Some(rec_clone);
                Ok(Json(summary).into_response())
            }
            JobStatus::Running => {
                if !entry.cancel.swap(true, Ordering::Relaxed) {
                    state.metrics.record_cancelled();
                }
                let summary = entry.record.summary();
                Ok((StatusCode::ACCEPTED, Json(summary)).into_response())
            }
            JobStatus::Completed | JobStatus::Failed | JobStatus::Cancelled => {
                let Some(removed) = inner.entries.remove(&id) else {
                    state.jobs.spawn_remove_many(remove_ids);
                    return audit.finish(Err(Failure::not_found("job_not_found", format!("job '{id}' not found"))));
                };
                inner.stored_bytes = inner.stored_bytes.saturating_sub(removed.record.result_bytes);
                remove_ids.push(id);
                Ok(Json(removed.record.summary()).into_response())
            }
        }
    };
    if let Some(rec) = persist_rec {
        state.jobs.spawn_persist(rec);
    }
    state.jobs.spawn_remove_many(remove_ids);
    audit.finish(res)
}

fn kick_scheduler(state: &Arc<State>) {
    loop {
        let mut persist_running: Option<JobRecord> = None;
        let mut to_remove: Vec<String> = Vec::new();
        let task = {
            let mut inner = state.jobs.inner.lock().unwrap_or_else(PoisonError::into_inner);
            to_remove.extend(state.jobs.collect_expired(&mut inner));
            if inner.running >= state.jobs.max_running {
                None
            } else {
                // Evict oldest finished jobs if stored_bytes is already near the aggregate cap.
                let reserved = (inner.running as u64 + 1).saturating_mul(state.jobs.max_job_result_bytes);
                if inner.stored_bytes.saturating_add(reserved) > state.jobs.max_results_bytes {
                    to_remove.extend(state.jobs.evict_for_budget(&mut inner, reserved));
                }
                let mut popped = None;
                while let Some(t) = inner.queue.pop_front() {
                    if t.cancel.load(Ordering::Relaxed) {
                        continue;
                    }
                    inner.running += 1;
                    if let Some(e) = inner.entries.get_mut(&t.id) {
                        e.record.status = JobStatus::Running;
                        persist_running = Some(e.record.clone());
                    }
                    popped = Some(t);
                    break;
                }
                popped
            }
        };
        state.jobs.spawn_remove_many(to_remove);
        if let Some(rec) = persist_running {
            state.jobs.spawn_persist(rec);
        }
        let Some(task) = task else {
            break;
        };
        let st = Arc::clone(state);
        tokio::spawn(async move {
            run_cross_job(st, task).await;
        });
    }
}

type CrossOutcome = Result<(Vec<CrossMatchOut>, u64, u64, u64), (JobStatus, String)>;
type ChunkOutcome = Result<(usize, Vec<CrossMatchOut>, u64, u64), (JobStatus, String)>;

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn run_cross_job(state: Arc<State>, task: QueuedTask) {
    let slot_graph = state.graph(&task.dataset).unwrap_or_else(|| state.default_slot());
    let default_profile_name = slot_graph.config.default_profile.clone();
    let (loaded, delta) = slot_graph.loaded_with_delta();
    let snap = Arc::clone(&loaded.snapshot);
    let cancel = Arc::clone(&task.cancel);
    let req = task.req;

    let outcome: CrossOutcome = async {
        let profile = QueryEngine::new(&snap)
            .with_default_profile(&default_profile_name)
            .resolve_profile(req.profile.as_deref())
            .map_err(|e| (JobStatus::Failed, e.to_string()))?;
        let dir_override = parse_direction(req.direction.as_deref()).map_err(|e| (JobStatus::Failed, e))?;
        let et_override =
            parse_edge_types(&snap.schema, req.edge_types.as_deref()).map_err(|e| (JobStatus::Failed, e))?;
        let label_mask = parse_label_filter(&snap.schema, req.allowed_labels.as_deref(), req.exclude_labels.as_deref())
            .map_err(|e| (JobStatus::Failed, e))?;
        let pred = Arc::new(
            parse_edge_predicate_with_named(
                req.min_ts,
                req.max_ts,
                req.min_amount,
                req.max_amount,
                req.named_predicates.as_deref(),
            )
            .map_err(|e| (JobStatus::Failed, e))?,
        );
        let pred_is_empty = pred.is_empty();

        // Resolve node refs off the async runtime thread.
        let (left_nodes, right_nodes, reversible) = {
            let s_clone = Arc::clone(&snap);
            let d_clone = Arc::clone(&delta);
            let p_clone = profile.clone();
            let left_in = req.left;
            let right_in = req.right;
            tokio::task::spawn_blocking(move || {
                let left: Vec<(String, NodeId)> =
                    left_in.iter().filter_map(|s| s_clone.resolve_ref(s).map(|id| (s.clone(), id))).collect();
                let right: Vec<(String, NodeId)> =
                    right_in.iter().filter_map(|s| s_clone.resolve_ref(s).map(|id| (s.clone(), id))).collect();
                let rules = s_clone.profile_rules(&p_clone);
                let mut view = s_clone.view_with_rules(&p_clone, &rules).with_delta(&d_clone);
                if let Some(d) = dir_override {
                    view = view.with_direction(d);
                }
                if let Some(et) = et_override {
                    view = view.with_allowed_types(et);
                }
                if let Some(lm) = label_mask {
                    view = view.with_allowed_labels(lm);
                }
                (left, right, pred_is_empty && view.is_reversible())
            })
            .await
            .map_err(|e| (JobStatus::Failed, format!("resolve worker panic: {e}")))?
        };
        if left_nodes.is_empty() || right_nodes.is_empty() {
            return Ok((Vec::new(), 0, 0, 0));
        }

        let max_hops = req.max_hops.unwrap_or(profile.max_hops);
        let cost_cap = req.cost_cap.unwrap_or(profile.default_cost_cap);
        let hub_override = req.hub_degree;
        let include_attrs = req.include_attrs;
        let max_result_bytes = state.jobs.max_job_result_bytes;

        let accel = {
            let named_b = pred.borrowed_named();
            let ep = pred.as_edge_predicate(&named_b);
            select_accelerator(
                &loaded,
                &delta,
                &profile,
                dir_override,
                hub_override,
                et_override,
                label_mask,
                &ep,
                TemporalBounds::none(),
                None,
            )
        };
        if let Some(accel) = accel {
            let _batch_permit = loop {
                if cancel.load(Ordering::Relaxed) {
                    return Err((JobStatus::Cancelled, "job cancelled".to_string()));
                }
                if let Ok(p) =
                    tokio::time::timeout(Duration::from_millis(50), state.client_limits.acquire_batch()).await
                {
                    break p;
                }
            };
            let s_clone = Arc::clone(&snap);
            let d_clone = Arc::clone(&delta);
            let c_clone = Arc::clone(&cancel);
            let threads = state.config.batch_workers.max(1);
            return tokio::task::spawn_blocking(move || -> CrossOutcome {
                let left_ids: Vec<NodeId> = left_nodes.iter().map(|(_, id)| *id).collect();
                let right_ids: Vec<NodeId> = right_nodes.iter().map(|(_, id)| *id).collect();
                let token = CancelToken::from_flag(&c_clone);
                let (hits, cancelled) =
                    accel.cross_with_cancel(&s_clone.graph, &left_ids, &right_ids, cost_cap, max_hops, threads, token);
                if cancelled || c_clone.load(Ordering::Relaxed) {
                    return Err((JobStatus::Cancelled, "job cancelled".to_string()));
                }
                let mut matches = Vec::with_capacity(hits.len());
                let mut approx_bytes = 0u64;
                let attr_est: u64 = if include_attrs { 256 } else { 0 };
                for (l_spec, l_id) in &left_nodes {
                    for (r_spec, r_id) in &right_nodes {
                        if l_id == r_id {
                            continue;
                        }
                        if let Ok(idx) = hits.binary_search_by_key(&(*l_id, *r_id), |&(u, v, _)| (u, v)) {
                            let path_out =
                                PathOut::from_path_with_delta(&s_clone, Some(&d_clone), &hits[idx].2, include_attrs);
                            approx_bytes =
                                approx_bytes.saturating_add(128 + (path_out.nodes.len() as u64) * (96 + attr_est));
                            if approx_bytes > max_result_bytes {
                                return Err((
                                    JobStatus::Failed,
                                    format!(
                                        "job result exceeded max_job_result_bytes ({max_result_bytes}); split request"
                                    ),
                                ));
                            }
                            matches.push(CrossMatchOut {
                                source: l_spec.clone(),
                                target: r_spec.clone(),
                                path: path_out,
                            });
                        }
                    }
                }
                let exact_bytes = serde_json::to_vec(&matches).map_or(0, |v| v.len() as u64);
                if exact_bytes > max_result_bytes {
                    return Err((
                        JobStatus::Failed,
                        format!(
                            "serialized job result ({exact_bytes} bytes) exceeds max_job_result_bytes ({max_result_bytes})"
                        ),
                    ));
                }
                Ok((matches, 0, 0, exact_bytes))
            })
            .await
            .map_err(|e| (JobStatus::Failed, format!("worker panic: {e}")))?;
        }

        // Flip search direction when the graph is reversible and |right| < |left|.
        let flipped = reversible && right_nodes.len() < left_nodes.len();
        let (src_side, dst_side) = if flipped { (right_nodes, left_nodes) } else { (left_nodes, right_nodes) };

        let dst_set: Arc<FastSet<NodeId>> = Arc::new(dst_side.iter().map(|(_, id)| *id).collect());
        let dst_ids: Vec<NodeId> = dst_set.iter().copied().collect();
        let dst_shared = Arc::new(dst_side);

        // Build shared reverse potential once for the target side.
        let pot = if max_hops > 1 {
            let s_clone = Arc::clone(&snap);
            let d_clone = Arc::clone(&delta);
            let p_clone = profile.clone();
            let c_clone = Arc::clone(&cancel);
            tokio::task::spawn_blocking(move || {
                let rules = s_clone.profile_rules(&p_clone);
                let mut view = s_clone.view_with_rules(&p_clone, &rules).with_delta(&d_clone);
                if let Some(d) = dir_override {
                    view = view.with_direction(d);
                }
                if let Some(h) = hub_override {
                    view = view.with_hub_threshold(h);
                }
                if let Some(et) = et_override {
                    view = view.with_allowed_types(et);
                }
                Potential::build_with_cancel(
                    view,
                    &dst_ids,
                    cost_cap * 0.5,
                    65_536,
                    500_000,
                    CancelToken::from_flag(&c_clone),
                )
            })
            .await
            .ok()
            .flatten()
            .map(Arc::new)
        } else {
            None
        };

        if cancel.load(Ordering::Relaxed) {
            return Err((JobStatus::Cancelled, "job cancelled".to_string()));
        }

        // Execute source chunks in parallel up to `config.batch_workers`, sharing `dst_shared`,
        // `dst_set`, and `pot` via `Arc` without cloning per chunk.
        let chunks: Vec<Vec<(String, NodeId)>> = src_side.chunks(4).map(<[_]>::to_vec).collect();
        let max_workers = state.config.batch_workers.max(1).min(chunks.len().max(1));
        let mut chunk_iter = chunks.into_iter().enumerate();
        let mut join_set: JoinSet<ChunkOutcome> = JoinSet::new();

        let spawn_chunk = |js: &mut JoinSet<ChunkOutcome>, chunk_idx: usize, chunk_owned: Vec<(String, NodeId)>| {
            let st = Arc::clone(&state);
            let s_clone = Arc::clone(&snap);
            let d_clone = Arc::clone(&delta);
            let p_clone = profile.clone();
            let c_clone = Arc::clone(&cancel);
            let dst_owned = Arc::clone(&dst_shared);
            let target_set_arc = Arc::clone(&dst_set);
            let pot_clone = pot.clone();
            let pred_chunk = Arc::clone(&pred);
            js.spawn(async move {
                let _batch_permit = loop {
                    if c_clone.load(Ordering::Relaxed) {
                        return Err((JobStatus::Cancelled, "job cancelled".to_string()));
                    }
                    if let Ok(p) =
                        tokio::time::timeout(Duration::from_millis(50), st.client_limits.acquire_batch()).await
                    {
                        break p;
                    }
                };
                let acquire_arena = |use_dense: bool| {
                    let st_a = Arc::clone(&st);
                    let c_a = Arc::clone(&c_clone);
                    let nodes = s_clone.graph.node_count();
                    async move {
                        let wait_started = Instant::now();
                        loop {
                            if c_a.load(Ordering::Relaxed) {
                                return Err((JobStatus::Cancelled, "job cancelled".to_string()));
                            }
                            let leased = if use_dense {
                                st_a.arenas.acquire_dense(Duration::from_millis(50), nodes).await
                            } else {
                                st_a.arenas.acquire_sparse(Duration::from_millis(50), nodes).await
                            };
                            match leased {
                                Ok(l) => return Ok(l),
                                Err(super::pool::AcquireError::Timeout) => {
                                    if wait_started.elapsed() >= Duration::from_secs(60) {
                                        return Err((JobStatus::Failed, "failed to acquire search arena".to_string()));
                                    }
                                }
                                Err(super::pool::AcquireError::Closed) => {
                                    return Err((JobStatus::Cancelled, "service shutting down".to_string()));
                                }
                                Err(super::pool::AcquireError::DenseDisabled) => {
                                    return Err((
                                        JobStatus::Failed,
                                        "cross-product search exceeded sparse arena capacity and dense arenas are disabled (dense_permits = 0)"
                                            .to_string(),
                                    ));
                                }
                            }
                        }
                    }
                };

                let mut sparse_lease = acquire_arena(false).await?;
                if c_clone.load(Ordering::Relaxed) {
                    return Err((JobStatus::Cancelled, "job cancelled".to_string()));
                }

                let s_sparse = Arc::clone(&s_clone);
                let d_sparse = Arc::clone(&d_clone);
                let p_sparse = p_clone.clone();
                let c_sparse = Arc::clone(&c_clone);
                let dst_sparse = Arc::clone(&dst_owned);
                let target_sparse = Arc::clone(&target_set_arc);
                let pot_sparse = pot_clone.clone();
                let pred_sparse = Arc::clone(&pred_chunk);
                let (mut out, mut settled, mut relaxed, cancelled, spill_idx, remaining_chunk) =
                    tokio::task::spawn_blocking(move || {
                        let rules = s_sparse.profile_rules(&p_sparse);
                        let mut view = s_sparse.view_with_rules(&p_sparse, &rules).with_delta(&d_sparse);
                        if let Some(d) = dir_override {
                            view = view.with_direction(d);
                        }
                        if let Some(h) = hub_override {
                            view = view.with_hub_threshold(h);
                        }
                        if let Some(et) = et_override {
                            view = view.with_allowed_types(et);
                        }
                        if let Some(lm) = label_mask {
                            view = view.with_allowed_labels(lm);
                        }
                        let named_b = pred_sparse.borrowed_named();
                        let ep = pred_sparse.as_edge_predicate(&named_b);
                        let token = CancelToken::from_flag(&c_sparse);
                        let mut out = Vec::new();
                        let mut settled_acc = 0u64;
                        let mut relaxed_acc = 0u64;

                        for (idx, (src_spec, src_id)) in chunk_owned.iter().enumerate() {
                            if token.is_cancelled() {
                                return (out, settled_acc, relaxed_acc, true, None, Vec::new());
                            }
                            let st_res = if ep.is_empty() {
                                sparse_lease.run_towards_with_cancel(
                                    view,
                                    *src_id,
                                    cost_cap,
                                    max_hops,
                                    Terminals::Set(&target_sparse),
                                    pot_sparse.as_deref(),
                                    token,
                                )
                            } else {
                                sparse_lease.run_towards_with_cancel(
                                    view.with_filter(ep),
                                    *src_id,
                                    cost_cap,
                                    max_hops,
                                    Terminals::Set(&target_sparse),
                                    pot_sparse.as_deref(),
                                    token,
                                )
                            };
                            if st_res.cancelled {
                                return (
                                    out,
                                    settled_acc + st_res.settled,
                                    relaxed_acc + st_res.relaxed,
                                    true,
                                    None,
                                    Vec::new(),
                                );
                            }
                            if st_res.spilled_blocked {
                                return (out, settled_acc, relaxed_acc, false, Some(idx), chunk_owned);
                            }
                            settled_acc += st_res.settled;
                            relaxed_acc += st_res.relaxed;
                            for (dst_spec, dst_id) in dst_sparse.iter() {
                                if *src_id == *dst_id {
                                    continue;
                                }
                                let found_path = if ep.is_empty() {
                                    sparse_lease.path(view, *dst_id)
                                } else {
                                    sparse_lease.path(view.with_filter(ep), *dst_id)
                                };
                                if let Some(path) = found_path {
                                    let (m_src, m_dst, oriented) = if flipped {
                                        (dst_spec.clone(), src_spec.clone(), path.reversed())
                                    } else {
                                        (src_spec.clone(), dst_spec.clone(), path)
                                    };
                                    out.push(CrossMatchOut {
                                        source: m_src,
                                        target: m_dst,
                                        path: PathOut::from_path_with_delta(
                                            &s_sparse,
                                            Some(&d_sparse),
                                            &oriented,
                                            include_attrs,
                                        ),
                                    });
                                }
                            }
                        }
                        (out, settled_acc, relaxed_acc, false, None, Vec::new())
                    })
                    .await
                    .map_err(|e| (JobStatus::Failed, format!("worker panic: {e}")))?;

                if cancelled {
                    return Err((JobStatus::Cancelled, "job cancelled".to_string()));
                }

                if let Some(start_idx) = spill_idx {
                    // Sparse lease was already dropped when Phase 1 finished; promote to dense.
                    st.metrics.record_dense_spill();
                    let mut dense_lease = acquire_arena(true).await?;
                    if c_clone.load(Ordering::Relaxed) {
                        return Err((JobStatus::Cancelled, "job cancelled".to_string()));
                    }
                    let (out2, s2, r2, c2, budget_hit) = tokio::task::spawn_blocking(move || {
                        let rules = s_clone.profile_rules(&p_clone);
                        let mut view = s_clone.view_with_rules(&p_clone, &rules).with_delta(&d_clone);
                        if let Some(d) = dir_override {
                            view = view.with_direction(d);
                        }
                        if let Some(h) = hub_override {
                            view = view.with_hub_threshold(h);
                        }
                        if let Some(et) = et_override {
                            view = view.with_allowed_types(et);
                        }
                        if let Some(lm) = label_mask {
                            view = view.with_allowed_labels(lm);
                        }
                        let named_b = pred_chunk.borrowed_named();
                        let ep = pred_chunk.as_edge_predicate(&named_b);
                        let token = CancelToken::from_flag(&c_clone);
                        let mut out_d = Vec::new();
                        let mut settled_d = 0u64;
                        let mut relaxed_d = 0u64;
                        for (src_spec, src_id) in remaining_chunk.into_iter().skip(start_idx) {
                            if token.is_cancelled() {
                                return (out_d, settled_d, relaxed_d, true, false);
                            }
                            let st_res = if ep.is_empty() {
                                dense_lease.run_towards_with_cancel(
                                    view,
                                    src_id,
                                    cost_cap,
                                    max_hops,
                                    Terminals::Set(&target_set_arc),
                                    pot_clone.as_deref(),
                                    token,
                                )
                            } else {
                                dense_lease.run_towards_with_cancel(
                                    view.with_filter(ep),
                                    src_id,
                                    cost_cap,
                                    max_hops,
                                    Terminals::Set(&target_set_arc),
                                    pot_clone.as_deref(),
                                    token,
                                )
                            };
                            settled_d += st_res.settled;
                            relaxed_d += st_res.relaxed;
                            if st_res.cancelled {
                                return (out_d, settled_d, relaxed_d, true, false);
                            }
                            if st_res.spilled_blocked {
                                return (out_d, settled_d, relaxed_d, false, true);
                            }
                            for (dst_spec, dst_id) in dst_owned.iter() {
                                if src_id == *dst_id {
                                    continue;
                                }
                                let found_path = if ep.is_empty() {
                                    dense_lease.path(view, *dst_id)
                                } else {
                                    dense_lease.path(view.with_filter(ep), *dst_id)
                                };
                                if let Some(path) = found_path {
                                    let (m_src, m_dst, oriented) = if flipped {
                                        (dst_spec.clone(), src_spec.clone(), path.reversed())
                                    } else {
                                        (src_spec.clone(), dst_spec.clone(), path)
                                    };
                                    out_d.push(CrossMatchOut {
                                        source: m_src,
                                        target: m_dst,
                                        path: PathOut::from_path_with_delta(
                                            &s_clone,
                                            Some(&d_clone),
                                            &oriented,
                                            include_attrs,
                                        ),
                                    });
                                }
                            }
                        }
                        (out_d, settled_d, relaxed_d, false, false)
                    })
                    .await
                    .map_err(|e| (JobStatus::Failed, format!("worker panic: {e}")))?;

                    if c2 {
                        return Err((JobStatus::Cancelled, "job cancelled".to_string()));
                    }
                    if budget_hit {
                        return Err((
                            JobStatus::Failed,
                            "cross-product search exceeded dense_arena_max_mb limit".to_string(),
                        ));
                    }
                    out.extend(out2);
                    settled += s2;
                    relaxed += r2;
                }
                Ok((chunk_idx, out, settled, relaxed))
            });
        };

        for _ in 0..max_workers {
            if let Some((idx, chunk)) = chunk_iter.next() {
                spawn_chunk(&mut join_set, idx, chunk);
            }
        }

        let mut ordered_chunks: Vec<(usize, Vec<CrossMatchOut>)> = Vec::new();
        let mut total_settled = 0u64;
        let mut total_relaxed = 0u64;
        let mut approx_bytes = 0u64;

        while let Some(joined) = join_set.join_next().await {
            let chunk_res = joined.map_err(|e| (JobStatus::Failed, format!("worker join error: {e}")))?;
            match chunk_res {
                Ok((idx, chunk_matches, settled, relaxed)) => {
                    total_settled += settled;
                    total_relaxed += relaxed;
                    for m in &chunk_matches {
                        let attr_est: u64 = if include_attrs { 256 } else { 0 };
                        approx_bytes = approx_bytes.saturating_add(128 + (m.path.nodes.len() as u64) * (96 + attr_est));
                    }
                    if approx_bytes > max_result_bytes {
                        cancel.store(true, Ordering::Relaxed);
                        join_set.abort_all();
                        return Err((
                            JobStatus::Failed,
                            format!("job result exceeded max_job_result_bytes ({max_result_bytes}); split request"),
                        ));
                    }
                    ordered_chunks.push((idx, chunk_matches));
                    if let Some((next_idx, next_chunk)) = chunk_iter.next() {
                        spawn_chunk(&mut join_set, next_idx, next_chunk);
                    }
                }
                Err(err) => {
                    cancel.store(true, Ordering::Relaxed);
                    join_set.abort_all();
                    return Err(err);
                }
            }
        }

        ordered_chunks.sort_by_key(|(idx, _)| *idx);
        let matches: Vec<CrossMatchOut> = ordered_chunks.into_iter().flat_map(|(_, v)| v).collect();

        // Measure exact serialized JSON size outside the mutex on a blocking thread.
        let (matches, exact_bytes) = tokio::task::spawn_blocking(move || {
            let bytes = serde_json::to_vec(&matches).map_or(0, |v| v.len() as u64);
            (matches, bytes)
        })
        .await
        .map_err(|e| (JobStatus::Failed, format!("serialize worker panic: {e}")))?;

        if exact_bytes > max_result_bytes {
            return Err((
                JobStatus::Failed,
                format!(
                    "serialized job result ({exact_bytes} bytes) exceeds max_job_result_bytes ({max_result_bytes})"
                ),
            ));
        }

        Ok((matches, total_settled, total_relaxed, exact_bytes))
    }
    .await;

    let mut to_remove: Vec<String> = Vec::new();
    let persisted = {
        let mut inner = state.jobs.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.running = inner.running.saturating_sub(1);
        let added_bytes = match &outcome {
            Ok((_, _, _, b)) => *b,
            Err(_) => 0,
        };
        if added_bytes > 0 {
            to_remove.extend(state.jobs.evict_for_budget(&mut inner, added_bytes));
        }
        let (record, committed_bytes) = if let Some(entry) = inner.entries.get_mut(&task.id) {
            entry.record.finished_at = Some(now_unix());
            entry.finished_instant = Some(Instant::now());
            let mut committed = 0u64;
            match outcome {
                Ok((matches, settled, relaxed, bytes)) => {
                    entry.record.status = JobStatus::Completed;
                    entry.record.settled = settled;
                    entry.record.relaxed = relaxed;
                    entry.record.result_bytes = bytes;
                    entry.record.matches = Arc::new(matches);
                    committed = bytes;
                }
                Err((status, msg)) => {
                    entry.record.status = status;
                    entry.record.error = Some(msg);
                }
            }
            (Some(entry.record.clone()), committed)
        } else {
            (None, 0)
        };
        inner.stored_bytes = inner.stored_bytes.saturating_add(committed_bytes);
        record
    };

    state.jobs.spawn_remove_many(to_remove);
    if let Some(record) = persisted {
        state.jobs.spawn_persist(record);
    }
    kick_scheduler(&state);
}

/// Resolve a reload target path and ensure it is strictly contained within `base_dir` (prevents
/// directory traversal). When `relative_to_base` is `false` (used for the configured default
/// `config.snapshot`), a relative path is checked against the current working directory first
/// (e.g. `snapshot = "data/graph.rgraph"` with `snapshot_dir = "data"`), and falls back to
/// `base_dir.join(candidate)` (e.g. `snapshot = "graph.rgraph"` with `snapshot_dir = "/var/lib/rgraph"`).
pub(crate) fn resolve_reload_path(
    base_dir: &Path,
    candidate: &Path,
    relative_to_base: bool,
) -> std::io::Result<PathBuf> {
    let canonical_base = fs::canonicalize(base_dir)?;
    let canonical_target = if candidate.is_absolute() {
        fs::canonicalize(candidate)?
    } else if relative_to_base {
        fs::canonicalize(canonical_base.join(candidate))?
    } else {
        match fs::canonicalize(candidate) {
            Ok(p) => p,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => fs::canonicalize(canonical_base.join(candidate))?,
            Err(e) => return Err(e),
        }
    };
    if !canonical_target.starts_with(&canonical_base) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("path '{}' escapes configured snapshot_dir '{}'", candidate.display(), base_dir.display()),
        ));
    }
    Ok(canonical_target)
}
