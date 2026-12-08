//! Flat, `purego`-ready C-ABI bindings over [`rgraph_core`].
//!
//! Design invariants:
//! - Only opaque pointers, integers, and UTF-8 JSON strings cross the FFI boundary (zero structs
//!   by value, zero floating-point register arguments, zero Rust-to-caller callbacks).
//! - Every returned `*mut c_char` string MUST be released with [`rgraph_free_string`].
//! - Any function that returns `NULL` (or `-1` for `rgraph_snapshot_resolve_ref` /
//!   `rgraph_snapshot_delta_clear`) records a thread-local UTF-8 error message retrievable via
//!   [`rgraph_last_error`].
//! - All query dispatch, profile resolution, view construction, predicate/temporal/hop-template
//!   evaluation, and delta-aware hydration delegate to [`rgraph_core::QueryEngine`].

#![allow(clippy::missing_safety_doc)]

use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use rgraph_core::delta::DeltaOverlay;
use rgraph_core::engine::{DeltaMutation, QueryEngine, QuerySpec, delta_stats_to_json};
use rgraph_core::graph::{CancelToken, NodeId};
use rgraph_core::pack::{
    OpenOptions, VerifyMode, open_snapshot_from_bytes, open_snapshot_verified, open_snapshot_with_options,
};
use rgraph_core::report;
use rgraph_core::search::Searcher;
use rgraph_core::snapshot::Snapshot;

/// ABI compatibility version returned by [`rgraph_abi_version`].
pub const RGRAPH_ABI_VERSION: u32 = 1;

/// Opaque handle owning a loaded [`Snapshot`] and a thread-safe CDC [`DeltaOverlay`].
/// Safe for concurrent read-only queries across OS threads.
#[derive(Debug)]
pub struct RgraphSnapshot {
    inner: Snapshot,
    delta: RwLock<Arc<DeltaOverlay>>,
}

impl RgraphSnapshot {
    fn new(snap: Snapshot) -> Self {
        Self { inner: snap, delta: RwLock::new(Arc::new(DeltaOverlay::new())) }
    }

    fn delta_snapshot(&self) -> Arc<DeltaOverlay> {
        Arc::clone(&self.delta.read().unwrap_or_else(std::sync::PoisonError::into_inner))
    }
}

/// Opaque handle owning a reusable [`Searcher`] arena. Must NOT be shared concurrently across
/// threads; pool instances per worker or with `sync.Pool`.
#[derive(Debug)]
pub struct RgraphSearcher {
    inner: Searcher,
    node_count: usize,
}

/// Opaque cooperative cancellation token. [`rgraph_cancel_trigger`] is lock-free and safe to call
/// from any thread while a query is running.
#[derive(Debug)]
pub struct RgraphCancelToken {
    flag: AtomicBool,
}

thread_local! {
    // On `windows-gnu`, `const { RefCell::new(None) }` with a `Drop` type (`Option<CString>`) expands
    // through the OS-TLS fallback path, triggering a Clippy false positive on `missing_const_for_thread_local`.
    #[allow(clippy::missing_const_for_thread_local)]
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

fn clear_error() {
    LAST_ERROR.with(|slot| *slot.borrow_mut() = None);
}

fn set_error(msg: impl Into<String>) {
    let raw = msg.into().replace('\0', " ");
    let cstr = CString::new(raw).unwrap_or_else(|_| CString::new("internal error").unwrap());
    LAST_ERROR.with(|slot| *slot.borrow_mut() = Some(cstr));
}

fn into_c_string(s: String) -> *mut c_char {
    match CString::new(s) {
        Ok(cs) => cs.into_raw(),
        Err(e) => {
            set_error(format!("interior NUL byte in output: {e}"));
            ptr::null_mut()
        }
    }
}

unsafe fn cstr_to_str<'a>(ptr: *const c_char, label: &str) -> Result<&'a str, String> {
    if ptr.is_null() {
        return Err(format!("{label} pointer is null"));
    }
    unsafe { CStr::from_ptr(ptr) }.to_str().map_err(|e| format!("{label} is not valid UTF-8: {e}"))
}

unsafe fn opt_cstr_to_str<'a>(ptr: *const c_char, label: &str) -> Result<Option<&'a str>, String> {
    if ptr.is_null() {
        return Ok(None);
    }
    let s = unsafe { CStr::from_ptr(ptr) }.to_str().map_err(|e| format!("{label} is not valid UTF-8: {e}"))?;
    if s.is_empty() { Ok(None) } else { Ok(Some(s)) }
}

unsafe fn handle_ref<'a>(snap: *const RgraphSnapshot) -> Result<&'a RgraphSnapshot, String> {
    unsafe { snap.as_ref() }.ok_or_else(|| "snapshot pointer is null".to_string())
}

unsafe fn searcher_mut_for<'a>(
    searcher: *mut RgraphSearcher,
    required_nodes: usize,
) -> Result<&'a mut Searcher, String> {
    let sc = unsafe { searcher.as_mut() }.ok_or_else(|| "searcher pointer is null".to_string())?;
    if sc.node_count < required_nodes {
        return Err(format!(
            "searcher capacity ({}) is smaller than snapshot node_count ({required_nodes})",
            sc.node_count
        ));
    }
    Ok(&mut sc.inner)
}

unsafe fn cancel_token<'a>(cancel: *const RgraphCancelToken) -> CancelToken<'a> {
    match unsafe { cancel.as_ref() } {
        Some(c) => CancelToken::from_flag(&c.flag),
        None => CancelToken::none(),
    }
}

unsafe fn checked_slice<'a, T>(ptr: *const T, len: usize, label: &str) -> Result<&'a [T], String> {
    if ptr.is_null() || len == 0 {
        return Err(format!("{label} is null or empty"));
    }
    let align = std::mem::align_of::<T>();
    if !(ptr as usize).is_multiple_of(align) {
        return Err(format!("{label} pointer is misaligned (required alignment: {align} bytes)"));
    }
    let max_len = (isize::MAX as usize) / std::mem::size_of::<T>();
    if len > max_len {
        return Err(format!("{label} length ({len}) exceeds maximum slice length ({max_len})"));
    }
    Ok(unsafe { std::slice::from_raw_parts(ptr, len) })
}

fn guard_json<F>(f: F) -> *mut c_char
where
    F: FnOnce() -> Result<String, String>,
{
    clear_error();
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(json)) => into_c_string(json),
        Ok(Err(err)) => {
            set_error(err);
            ptr::null_mut()
        }
        Err(_) => {
            set_error("panic across FFI boundary");
            ptr::null_mut()
        }
    }
}

/// Return the C-ABI version (`1`).
#[unsafe(no_mangle)]
pub extern "C" fn rgraph_abi_version() -> u32 {
    RGRAPH_ABI_VERSION
}

/// Return the last error message recorded on the current OS thread, or `NULL` if none.
///
/// The returned pointer is owned by thread-local storage and remains valid until the next
/// `rgraph_*` call on the same thread. Do NOT pass it to [`rgraph_free_string`].
#[unsafe(no_mangle)]
pub extern "C" fn rgraph_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| slot.borrow().as_ref().map_or(ptr::null(), |cs| cs.as_ptr()))
}

/// Free a UTF-8 string previously returned by an `rgraph_*_json` function. No-op on `NULL`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
            drop(CString::from_raw(ptr));
        }));
    }
}

/// Open an `RGRAPH01` snapshot file zero-copy from disk. Set `verify != 0` to verify
/// section checksums (CRC32C or legacy FNV-1a) and full structural integrity. Returns `NULL` on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_open(path: *const c_char, verify: u8) -> *mut RgraphSnapshot {
    clear_error();
    match catch_unwind(AssertUnwindSafe(|| -> Result<Snapshot, String> {
        let p = unsafe { cstr_to_str(path, "path") }?;
        open_snapshot_verified(Path::new(p), verify != 0).map_err(|e| e.to_string())
    })) {
        Ok(Ok(snap)) => Box::into_raw(Box::new(RgraphSnapshot::new(snap))),
        Ok(Err(err)) => {
            set_error(err);
            ptr::null_mut()
        }
        Err(_) => {
            set_error("panic in rgraph_snapshot_open");
            ptr::null_mut()
        }
    }
}

/// Open an `RGRAPH01` snapshot from a caller-provided byte buffer (copied into an
/// owned `Arc<[u8]>` so the caller may free `data` immediately after this call returns).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_open_bytes(data: *const u8, len: usize, verify: u8) -> *mut RgraphSnapshot {
    clear_error();
    match catch_unwind(AssertUnwindSafe(|| -> Result<Snapshot, String> {
        let slice = unsafe { checked_slice(data, len, "snapshot byte buffer") }?;
        let shared: Arc<[u8]> = Arc::from(slice);
        open_snapshot_from_bytes(shared, verify != 0).map_err(|e| e.to_string())
    })) {
        Ok(Ok(snap)) => Box::into_raw(Box::new(RgraphSnapshot::new(snap))),
        Ok(Err(err)) => {
            set_error(err);
            ptr::null_mut()
        }
        Err(_) => {
            set_error("panic in rgraph_snapshot_open_bytes");
            ptr::null_mut()
        }
    }
}

/// Open an `RGRAPH01` snapshot file zero-copy from disk with an explicit verification mode:
/// `0 = Structural`, `1 = Full`, `2 = HeaderOnly`. Returns `NULL` on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_open_with_mode(path: *const c_char, verify_mode: u8) -> *mut RgraphSnapshot {
    clear_error();
    match catch_unwind(AssertUnwindSafe(|| -> Result<Snapshot, String> {
        let p = unsafe { cstr_to_str(path, "path") }?;
        let verify = match verify_mode {
            0 => VerifyMode::Structural,
            1 => VerifyMode::Full,
            2 => VerifyMode::HeaderOnly,
            other => {
                return Err(format!(
                    "invalid verify_mode {other}: expected 0 (Structural), 1 (Full), or 2 (HeaderOnly)"
                ));
            }
        };
        open_snapshot_with_options(Path::new(p), OpenOptions { verify }).map_err(|e| e.to_string())
    })) {
        Ok(Ok(snap)) => Box::into_raw(Box::new(RgraphSnapshot::new(snap))),
        Ok(Err(err)) => {
            set_error(err);
            ptr::null_mut()
        }
        Err(_) => {
            set_error("panic in rgraph_snapshot_open_with_mode");
            ptr::null_mut()
        }
    }
}

/// Prefault hot CSR arrays into page cache and advise random access on cold sections.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_warm(snap: *const RgraphSnapshot) {
    if let Some(s) = unsafe { snap.as_ref() } {
        let _ = catch_unwind(AssertUnwindSafe(|| s.inner.warm()));
    }
}

/// Hybrid `NVMe`/RAM warmup: advise `MADV_RANDOM` on large CSR payloads and prefault only tiny
/// index metadata (`KeyRadixIndex` and `LabelIndex` headers).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_warm_hybrid(snap: *const RgraphSnapshot) {
    if let Some(s) = unsafe { snap.as_ref() } {
        let _ = catch_unwind(AssertUnwindSafe(|| s.inner.warm_hybrid()));
    }
}

/// Close and free a snapshot handle previously returned by `rgraph_snapshot_open*`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_close(snap: *mut RgraphSnapshot) {
    if !snap.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
            drop(Box::from_raw(snap));
        }));
    }
}

/// Return the number of nodes in the snapshot, or `0` if `snap` is `NULL`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_node_count(snap: *const RgraphSnapshot) -> u32 {
    unsafe { snap.as_ref() }.map_or(0, |s| s.inner.provenance.node_count)
}

/// Return the number of stored edges in the snapshot, or `0` if `snap` is `NULL`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_edge_count(snap: *const RgraphSnapshot) -> u64 {
    unsafe { snap.as_ref() }.map_or(0, |s| s.inner.provenance.edge_count)
}

/// Return snapshot provenance, memory footprint, and schema summary as a UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_info_json(snap: *const RgraphSnapshot) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        Ok(report::snapshot_summary_to_json(&h.inner))
    })
}

/// Return the snapshot schema as a UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_schema_json(snap: *const RgraphSnapshot) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        Ok(report::schema_to_json(&h.inner.schema))
    })
}

/// Resolve `"Label:key"`, a raw key, or `"#id"` to a dense `NodeId` (`>= 0`), or `-1` if not found.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_resolve_ref(snap: *const RgraphSnapshot, spec: *const c_char) -> i64 {
    clear_error();
    match catch_unwind(AssertUnwindSafe(|| -> Result<Option<NodeId>, String> {
        let h = unsafe { handle_ref(snap) }?;
        let text = unsafe { cstr_to_str(spec, "spec") }?;
        Ok(h.inner.resolve_ref(text))
    })) {
        Ok(Ok(Some(id))) => i64::from(id),
        Ok(Ok(None)) => -1,
        Ok(Err(err)) => {
            set_error(err);
            -1
        }
        Err(_) => {
            set_error("panic in rgraph_snapshot_resolve_ref");
            -1
        }
    }
}

/// Return a single node (and delta-merged attributes when `include_attrs != 0`) as a UTF-8 JSON object.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_node_json(
    snap: *const RgraphSnapshot,
    node_id: u32,
    include_attrs: u8,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let delta = h.delta_snapshot();
        QueryEngine::new(&h.inner).with_delta(&delta).node_json(node_id, include_attrs != 0).map_err(|e| e.to_string())
    })
}

/// Case-insensitive substring search over node keys and display names, returning a JSON array.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_search_nodes_json(
    snap: *const RgraphSnapshot,
    query: *const c_char,
    label: *const c_char,
    limit: u32,
    sort_by_degree: u8,
    include_attrs: u8,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let delta = h.delta_snapshot();
        let q = unsafe { opt_cstr_to_str(query, "query") }?.unwrap_or("");
        let lbl = unsafe { opt_cstr_to_str(label, "label") }?;
        let lim = if limit == 0 { 20 } else { limit as usize };
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner)
            .with_delta(&delta)
            .search_nodes_json(q, lbl, lim, sort_by_degree != 0, include_attrs != 0, tok)
            .map_err(|e| e.to_string())
    })
}

/// Transactionally apply a JSON [`DeltaOverlay`] mutation batch (`addEdges`, `deleteEdges`,
/// `patchNodes`) to `snap` and return updated [`rgraph_core::DeltaStats`] JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_delta_apply_json(
    snap: *const RgraphSnapshot,
    delta_json: *const c_char,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let raw = unsafe { cstr_to_str(delta_json, "delta_json") }?;
        let mutation = DeltaMutation::from_json(raw).map_err(|e| e.to_string())?;
        let mut guard = h.delta.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        let next = mutation.apply_to(&h.inner, &guard).map_err(|e| e.to_string())?;
        let stats = next.stats();
        *guard = Arc::new(next);
        Ok(delta_stats_to_json(&stats))
    })
}

/// Return current [`rgraph_core::DeltaStats`] for `snap`'s CDC overlay as a UTF-8 JSON object.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_delta_stats_json(snap: *const RgraphSnapshot) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let delta = h.delta_snapshot();
        Ok(delta_stats_to_json(&delta.stats()))
    })
}

/// Clear all edges, tombstones, and node attribute patches from `snap`'s CDC overlay.
/// Returns `0` on success or `-1` on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_snapshot_delta_clear(snap: *const RgraphSnapshot) -> i32 {
    clear_error();
    match catch_unwind(AssertUnwindSafe(|| -> Result<(), String> {
        let h = unsafe { handle_ref(snap) }?;
        let mut guard = h.delta.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut next = (**guard).clone();
        next.clear();
        *guard = Arc::new(next);
        Ok(())
    })) {
        Ok(Ok(())) => 0,
        Ok(Err(err)) => {
            set_error(err);
            -1
        }
        Err(_) => {
            set_error("panic in rgraph_snapshot_delta_clear");
            -1
        }
    }
}

/// Allocate a reusable search arena sized for `node_count` nodes.
#[unsafe(no_mangle)]
pub extern "C" fn rgraph_searcher_new(node_count: u32) -> *mut RgraphSearcher {
    if let Ok(ptr) = catch_unwind(AssertUnwindSafe(|| {
        let n = node_count as usize;
        Box::into_raw(Box::new(RgraphSearcher { inner: Searcher::new(n), node_count: n }))
    })) {
        ptr
    } else {
        set_error("panic in rgraph_searcher_new");
        ptr::null_mut()
    }
}

/// Free a searcher previously returned by [`rgraph_searcher_new`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_searcher_free(searcher: *mut RgraphSearcher) {
    if !searcher.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
            drop(Box::from_raw(searcher));
        }));
    }
}

/// Control whether `sc` may spill from its sparse table into paged dense storage (`allow != 0`).
/// No-op on `NULL`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_searcher_set_allow_dense_spill(sc: *mut RgraphSearcher, allow: u8) {
    if let Some(s) = unsafe { sc.as_mut() } {
        let _ = catch_unwind(AssertUnwindSafe(|| s.inner.set_allow_dense_spill(allow != 0)));
    }
}

/// Override the sparse table slot ceiling on `sc` (values `< 16` disable sparse mode; `>= 16`
/// rounded down to a power of two). No-op on `NULL`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_searcher_set_sparse_max_cap(sc: *mut RgraphSearcher, cap: usize) {
    if let Some(s) = unsafe { sc.as_mut() } {
        let _ = catch_unwind(AssertUnwindSafe(|| s.inner.set_sparse_max_cap(cap)));
    }
}

/// Bound total paged dense arena memory (`page_dir + page_pool`) on `sc` in bytes.
/// No-op on `NULL`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_searcher_set_max_dense_bytes(sc: *mut RgraphSearcher, max_bytes: usize) {
    if let Some(s) = unsafe { sc.as_mut() } {
        let _ = catch_unwind(AssertUnwindSafe(|| s.inner.set_max_dense_bytes(max_bytes)));
    }
}

/// Reset transient state, free paged dense allocations, and trim scratch buffers on `sc`.
/// No-op on `NULL`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_searcher_release(sc: *mut RgraphSearcher) {
    if let Some(s) = unsafe { sc.as_mut() } {
        let _ = catch_unwind(AssertUnwindSafe(|| s.inner.release()));
    }
}

/// Return current resident heap bytes held by `sc` (`0` if `sc` is `NULL`).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_searcher_resident_bytes(sc: *const RgraphSearcher) -> usize {
    match unsafe { sc.as_ref() } {
        Some(s) => catch_unwind(AssertUnwindSafe(|| s.inner.resident_bytes())).unwrap_or(0),
        None => 0,
    }
}

/// Allocate a cooperative cancellation token.
#[unsafe(no_mangle)]
pub extern "C" fn rgraph_cancel_new() -> *mut RgraphCancelToken {
    if let Ok(ptr) =
        catch_unwind(AssertUnwindSafe(|| Box::into_raw(Box::new(RgraphCancelToken { flag: AtomicBool::new(false) }))))
    {
        ptr
    } else {
        set_error("panic in rgraph_cancel_new");
        ptr::null_mut()
    }
}

/// Signal cancellation on `cancel`. Lock-free and safe to invoke from another thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_cancel_trigger(cancel: *const RgraphCancelToken) {
    if let Some(c) = unsafe { cancel.as_ref() } {
        c.flag.store(true, Ordering::Relaxed);
    }
}

/// Free a cancellation token previously returned by [`rgraph_cancel_new`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_cancel_free(cancel: *mut RgraphCancelToken) {
    if !cancel.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
            drop(Box::from_raw(cancel));
        }));
    }
}

/// Run a hop-constrained weighted shortest-path query (`source -> target`) and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_pair_json(
    snap: *const RgraphSnapshot,
    searcher: *mut RgraphSearcher,
    source: u32,
    target: u32,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let sc = unsafe { searcher_mut_for(searcher, h.inner.graph.node_count()) }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner)
            .with_delta(&delta)
            .pair_json(sc, source, target, &spec, tok)
            .map_err(|e| e.to_string())
    })
}

/// Run Yen's `k`-shortest simple paths query (`source -> target`) and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_yens_json(
    snap: *const RgraphSnapshot,
    searcher: *mut RgraphSearcher,
    source: u32,
    target: u32,
    k: u32,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let sc = unsafe { searcher_mut_for(searcher, h.inner.graph.node_count()) }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner)
            .with_delta(&delta)
            .yens_json(sc, source, target, k.max(1) as usize, &spec, tok)
            .map_err(|e| e.to_string())
    })
}

/// Enumerate all minimum-hop shortest simple paths (`shortest_only = true`) and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_shortest_json(
    snap: *const RgraphSnapshot,
    source: u32,
    target: u32,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner)
            .with_delta(&delta)
            .enumerate_json(source, target, true, &spec, tok)
            .map_err(|e| e.to_string())
    })
}

/// Enumerate simple paths within `[minHops..=maxHops]` (`shortest_only = false`) and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_pattern_json(
    snap: *const RgraphSnapshot,
    source: u32,
    target: u32,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner)
            .with_delta(&delta)
            .enumerate_json(source, target, false, &spec, tok)
            .map_err(|e| e.to_string())
    })
}

/// Expand the deterministic `depth`-hop induced neighbourhood around `source` and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_expand_json(
    snap: *const RgraphSnapshot,
    source: u32,
    depth: u8,
    limit: u32,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let mut spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        if limit > 0 {
            spec.limit = Some(limit as usize);
        }
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner).with_delta(&delta).expand_json(source, depth, &spec, tok).map_err(|e| e.to_string())
    })
}

/// Run bounded single-source shortest-path reachability from `source` and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_reach_json(
    snap: *const RgraphSnapshot,
    searcher: *mut RgraphSearcher,
    source: u32,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let sc = unsafe { searcher_mut_for(searcher, h.inner.graph.node_count()) }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner).with_delta(&delta).reach_json(sc, source, &spec, tok).map_err(|e| e.to_string())
    })
}

/// Run multi-source bridge / meeting-point discovery across `seeds[0..seed_len]` and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_meet_json(
    snap: *const RgraphSnapshot,
    searcher: *mut RgraphSearcher,
    seeds: *const u32,
    seed_len: usize,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let sc = unsafe { searcher_mut_for(searcher, h.inner.graph.node_count()) }?;
        let seed_slice = unsafe { checked_slice(seeds, seed_len, "seeds array") }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner).with_delta(&delta).meet_json(sc, seed_slice, &spec, tok).map_err(|e| e.to_string())
    })
}

/// Detect bounded simple cycles starting and ending at `seed` and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_cycles_json(
    snap: *const RgraphSnapshot,
    seed: u32,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner).with_delta(&delta).cycles_json(seed, &spec, tok).map_err(|e| e.to_string())
    })
}

/// Compute Local Push Personalized `PageRank` around `seeds[0..seed_len]` and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_ppr_json(
    snap: *const RgraphSnapshot,
    seeds: *const u32,
    seed_len: usize,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let seed_slice = unsafe { checked_slice(seeds, seed_len, "seeds array") }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let tok = unsafe { cancel_token(cancel) };
        QueryEngine::new(&h.inner).with_delta(&delta).ppr_json(seed_slice, &spec, tok).map_err(|e| e.to_string())
    })
}

/// Compute weakly connected components summary and return JSON.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rgraph_components_json(
    snap: *const RgraphSnapshot,
    top: u32,
    opts_json: *const c_char,
    cancel: *const RgraphCancelToken,
) -> *mut c_char {
    guard_json(|| {
        let h = unsafe { handle_ref(snap) }?;
        let spec =
            QuerySpec::from_json(unsafe { opt_cstr_to_str(opts_json, "opts_json") }?).map_err(|e| e.to_string())?;
        let delta = h.delta_snapshot();
        let cancel_tok = unsafe { cancel_token(cancel) };
        let t0 = Instant::now();
        let top_n = if top == 0 { 10 } else { top as usize };
        let engine = QueryEngine::new(&h.inner).with_delta(&delta);
        let Some(comp) = engine.components(&spec, cancel_tok).map_err(|e| e.to_string())? else {
            return Err("components computation cancelled".to_string());
        };
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        Ok(report::components_to_json(&h.inner, &comp, top_n, elapsed_ms))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rgraph_core::attrs::{AttrValue, EdgeAttrsBuilder, NodeAttrsBuilder};
    use rgraph_core::graph::{build_csr, build_csr_with_hot_cols};
    use rgraph_core::pack::{write_snapshot, write_snapshot_to_vec};
    use rgraph_core::schema::Schema;
    use rgraph_core::snapshot::Provenance;

    fn sample_snapshot() -> Snapshot {
        let mut s = Schema::new(0.0);
        let person = s.add_label("Person", false).unwrap();
        let company = s.add_label("Company", false).unwrap();
        let knows = s.add_edge_type("KNOWS", 1.0, false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.5, true).unwrap();

        let labels = vec![person, company, company, person, person];
        let edges =
            [(0, 1, owns, None), (1, 3, owns, None), (0, 2, knows, None), (2, 3, knows, None), (1, 2, knows, None)];
        let g = build_csr(&s, 5, labels, &edges, None);
        let mut nb = NodeAttrsBuilder::new();
        nb.push(0, "country", &AttrValue::String("DE".into()));
        let mut eb = EdgeAttrsBuilder::new();
        eb.push(0, 1, owns, "share", &AttrValue::Float(51.0));
        let prov = Provenance { node_count: 5, edge_count: 5, created_at: 1_700_000_000, dataset: "ffi-test".into() };
        Snapshot::from_parts(
            s,
            prov,
            g,
            nb.finish(),
            eb.finish(),
            &["p0".into(), "c1".into(), "c2".into(), "p3".into(), "iso".into()],
            &["Alice".into(), "Acme One".into(), "Acme Two".into(), "Bob".into(), "Lonely".into()],
        )
    }

    unsafe fn take_json(ptr: *mut c_char) -> String {
        assert!(!ptr.is_null(), "unexpected null JSON; last_error={:?}", unsafe {
            let e = rgraph_last_error();
            if e.is_null() { None } else { Some(CStr::from_ptr(e).to_string_lossy().into_owned()) }
        });
        let s = unsafe { CStr::from_ptr(ptr) }.to_str().expect("valid utf-8").to_owned();
        unsafe { rgraph_free_string(ptr) };
        s
    }

    #[test]
    fn ffi_all_exported_functions_end_to_end() {
        assert_eq!(rgraph_abi_version(), 1);
        let snap_obj = sample_snapshot();
        let bytes = write_snapshot_to_vec(&snap_obj).expect("serialize");

        let path = std::env::temp_dir().join(format!("rgraph_ffi_test_{}.rgraph", std::process::id()));
        write_snapshot(&snap_obj, &path).expect("write file");
        let c_path = CString::new(path.to_str().unwrap()).unwrap();

        unsafe {
            let disk_snap = rgraph_snapshot_open(c_path.as_ptr(), 1);
            assert!(!disk_snap.is_null());
            rgraph_snapshot_warm(disk_snap);
            assert_eq!(rgraph_snapshot_node_count(disk_snap), 5);
            assert_eq!(rgraph_snapshot_edge_count(disk_snap), 5);
            rgraph_snapshot_close(disk_snap);

            let snap = rgraph_snapshot_open_bytes(bytes.as_ptr(), bytes.len(), 1);
            assert!(!snap.is_null());
            rgraph_snapshot_warm(snap);

            let info = take_json(rgraph_snapshot_info_json(snap));
            assert!(info.contains("\"dataset\":\"ffi-test\""), "{info}");
            assert!(info.contains("\"nodeCount\":5"), "{info}");

            let schema = take_json(rgraph_snapshot_schema_json(snap));
            assert!(schema.contains("\"KNOWS\""), "{schema}");
            assert!(schema.contains("\"OWNS\""), "{schema}");

            let c_p0 = CString::new("Person:p0").unwrap();
            let c_p3 = CString::new("p3").unwrap();
            let c_missing = CString::new("does-not-exist").unwrap();
            assert_eq!(rgraph_snapshot_resolve_ref(snap, c_p0.as_ptr()), 0);
            assert_eq!(rgraph_snapshot_resolve_ref(snap, c_p3.as_ptr()), 3);
            assert_eq!(rgraph_snapshot_resolve_ref(snap, c_missing.as_ptr()), -1);

            let node0 = take_json(rgraph_snapshot_node_json(snap, 0, 1));
            assert!(node0.contains("\"country\":\"DE\""), "{node0}");

            let c_query = CString::new("acme").unwrap();
            let c_lbl = CString::new("Company").unwrap();
            let search = take_json(rgraph_snapshot_search_nodes_json(
                snap,
                c_query.as_ptr(),
                c_lbl.as_ptr(),
                10,
                0,
                0,
                ptr::null(),
            ));
            assert!(search.contains("\"key\":\"c1\"") && search.contains("\"key\":\"c2\""), "{search}");

            let sc = rgraph_searcher_new(rgraph_snapshot_node_count(snap));
            assert!(!sc.is_null());
            let opts = CString::new(r#"{"maxHops":4,"costCap":10.0,"includeAttrs":true}"#).unwrap();

            let pair = take_json(rgraph_pair_json(snap, sc, 0, 3, opts.as_ptr(), ptr::null()));
            assert!(pair.contains("\"found\":true"), "{pair}");

            let yens = take_json(rgraph_yens_json(snap, sc, 0, 3, 2, opts.as_ptr(), ptr::null()));
            assert!(yens.contains("\"paths\":["), "{yens}");
            assert!(yens.contains("\"share\":51"), "{yens}");

            let shortest = take_json(rgraph_shortest_json(snap, 0, 3, opts.as_ptr(), ptr::null()));
            assert!(shortest.contains("\"paths\":["), "{shortest}");

            let pattern = take_json(rgraph_pattern_json(snap, 0, 3, opts.as_ptr(), ptr::null()));
            assert!(pattern.contains("\"paths\":["), "{pattern}");

            let expand = take_json(rgraph_expand_json(snap, 0, 2, 20, opts.as_ptr(), ptr::null()));
            assert!(expand.contains("\"nodeCount\":4"), "{expand}");

            let reach = take_json(rgraph_reach_json(snap, sc, 0, opts.as_ptr(), ptr::null()));
            assert!(reach.contains("\"totalReached\":3"), "{reach}");

            let seeds = [0u32, 3u32];
            let meet = take_json(rgraph_meet_json(snap, sc, seeds.as_ptr(), seeds.len(), opts.as_ptr(), ptr::null()));
            assert!(meet.contains("\"bridges\":[{"), "{meet}");

            let cycles = take_json(rgraph_cycles_json(snap, 0, opts.as_ptr(), ptr::null()));
            assert!(cycles.contains("\"cycles\":[{"), "{cycles}");

            let ppr = take_json(rgraph_ppr_json(snap, seeds.as_ptr(), 1, opts.as_ptr(), ptr::null()));
            assert!(ppr.contains("\"scores\":[{"), "{ppr}");

            let comp = take_json(rgraph_components_json(snap, 5, opts.as_ptr(), ptr::null()));
            assert!(comp.contains("\"componentCount\":2") && comp.contains("\"isolated\":1"), "{comp}");

            // Cancellation token works cleanly.
            let tok = rgraph_cancel_new();
            rgraph_cancel_trigger(tok);
            let cancelled_pair = take_json(rgraph_pair_json(snap, sc, 0, 3, opts.as_ptr(), tok));
            assert!(cancelled_pair.contains("\"cancelled\":true"), "{cancelled_pair}");
            rgraph_cancel_free(tok);

            rgraph_searcher_free(sc);
            rgraph_snapshot_close(snap);
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn ffi_v04_parity_predicate_temporal_hop_template_and_delta_overlay() {
        let mut s = Schema::new(0.0);
        s.tie_break_eps = 0.0;
        let person = s.add_label("Person", false).unwrap();
        let acc = s.add_label("Account", false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.0, true).unwrap();
        let wire = s.add_edge_type("WIRE", 1.0, true).unwrap();

        let edges =
            [(0, 1, owns, Some(1.0)), (1, 3, wire, Some(1.0)), (0, 2, wire, Some(0.5)), (2, 3, wire, Some(0.5))];
        let ts = [100i64, 200, 300, 150];
        let amt = [50.0, 5000.0, 100.0, 100.0];
        let codes = vec![1u32, 10, 20, 10];
        let scores = vec![0.1f32, 0.85, 0.2, 0.9];
        let g = build_csr_with_hot_cols(
            &s,
            4,
            vec![person, acc, acc, acc],
            &edges,
            None,
            Some(&ts),
            Some(&amt),
            Some(codes),
            Some(scores),
        );
        let prov = Provenance { node_count: 4, edge_count: 4, created_at: 1_700_000_000, dataset: "v04-ffi".into() };
        let snap_obj = Snapshot::from_parts(
            s,
            prov,
            g,
            NodeAttrsBuilder::new().finish(),
            EdgeAttrsBuilder::new().finish(),
            &["p0".into(), "a1".into(), "a2".into(), "a3".into()],
            &[],
        );
        let bytes = write_snapshot_to_vec(&snap_obj).expect("serialize");

        unsafe {
            let snap = rgraph_snapshot_open_bytes(bytes.as_ptr(), bytes.len(), 1);
            let sc = rgraph_searcher_new(4);

            // 1. EdgePredicate (allowedNodeCodes + minNodeScore -> forces 0 -> 1 -> 3).
            let p_opts =
                CString::new(r#"{"direction":"outgoing","allowedNodeCodes":[1,10],"minNodeScore":0.5}"#).unwrap();
            let p_res = take_json(rgraph_pair_json(snap, sc, 0, 3, p_opts.as_ptr(), ptr::null()));
            assert!(p_res.contains("\"key\":\"a1\"") && !p_res.contains("\"key\":\"a2\""), "{p_res}");

            // 2. TemporalBounds (monotonic + maxGap -> forces 0 -> 1 -> 3).
            let t_opts =
                CString::new(r#"{"direction":"outgoing","temporal":{"monotonic":true,"minGap":50,"maxGap":150}}"#)
                    .unwrap();
            let t_res = take_json(rgraph_pair_json(snap, sc, 0, 3, t_opts.as_ptr(), ptr::null()));
            assert!(t_res.contains("\"key\":\"a1\""), "{t_res}");

            // 3. HopTemplate (array of stages -> forces 0 -> 1 -> 3).
            let tpl_opts = CString::new(
                r#"{"direction":"outgoing","hopTemplate":[{"edgeTypes":["OWNS"],"targetLabels":["Account"]},{"edgeTypes":["WIRE"]}]}"#,
            )
            .unwrap();
            let tpl_res = take_json(rgraph_yens_json(snap, sc, 0, 3, 5, tpl_opts.as_ptr(), ptr::null()));
            assert!(tpl_res.contains("\"key\":\"a1\"") && !tpl_res.contains("\"key\":\"a2\""), "{tpl_res}");

            // 4. DeltaOverlay apply, query, stats, and clear.
            let delta_mut = CString::new(
                r#"{"addEdges":[{"from":"p0","to":"a3","edgeType":"WIRE","weight":0.2,"timestamp":120,"amount":7777.0}],"deleteEdges":[{"from":"p0","to":"a2","edgeType":"WIRE"}],"patchNodes":[{"node":"p0","attrs":{"flag":"sanctioned"}}]}"#,
            )
            .unwrap();
            let st = take_json(rgraph_snapshot_delta_apply_json(snap, delta_mut.as_ptr()));
            assert!(
                st.contains("\"addedEdges\":1")
                    && st.contains("\"deletedEdges\":1")
                    && st.contains("\"patchedNodes\":1"),
                "{st}"
            );

            let d_opts = CString::new(r#"{"direction":"outgoing","includeAttrs":true}"#).unwrap();
            let d_res = take_json(rgraph_pair_json(snap, sc, 0, 3, d_opts.as_ptr(), ptr::null()));
            assert!(
                d_res.contains("\"hops\":1")
                    && d_res.contains("\"flag\":\"sanctioned\"")
                    && d_res.contains("\"amount\":7777"),
                "{d_res}"
            );

            assert_eq!(rgraph_snapshot_delta_clear(snap), 0);
            let cleared_st = take_json(rgraph_snapshot_delta_stats_json(snap));
            assert!(cleared_st.contains("\"addedEdges\":0"), "{cleared_st}");

            rgraph_searcher_free(sc);
            rgraph_snapshot_close(snap);
        }
    }

    #[test]
    fn ffi_milestone_1c_open_with_mode_warm_hybrid_and_searcher_controls() {
        let snap_obj = sample_snapshot();
        let path = std::env::temp_dir().join(format!("rgraph_ffi_m1c_{}.rgraph", std::process::id()));
        write_snapshot(&snap_obj, &path).expect("write file");
        let c_path = CString::new(path.to_str().unwrap()).unwrap();

        unsafe {
            // 1. All 3 valid verify modes (0=Structural, 1=Full, 2=HeaderOnly) succeed.
            for mode in [0u8, 1u8, 2u8] {
                let s = rgraph_snapshot_open_with_mode(c_path.as_ptr(), mode);
                assert!(!s.is_null(), "mode={mode} failed");
                rgraph_snapshot_warm_hybrid(s);
                assert_eq!(rgraph_snapshot_node_count(s), 5);
                assert_eq!(rgraph_snapshot_edge_count(s), 5);
                rgraph_snapshot_close(s);
            }

            // 2. Invalid verify mode returns NULL and records thread-local error.
            let bad = rgraph_snapshot_open_with_mode(c_path.as_ptr(), 9);
            assert!(bad.is_null());
            let err_ptr = rgraph_last_error();
            assert!(!err_ptr.is_null());
            let err_msg = CStr::from_ptr(err_ptr).to_string_lossy();
            assert!(err_msg.contains("invalid verify_mode"), "{err_msg}");

            // 3. Searcher tuning, resident_bytes, and release() free dense allocations.
            let snap = rgraph_snapshot_open_with_mode(c_path.as_ptr(), 2);
            assert!(!snap.is_null());
            let sc = rgraph_searcher_new(5);
            assert!(!sc.is_null());
            assert_eq!(rgraph_searcher_resident_bytes(ptr::null()), 0);
            assert_eq!(rgraph_searcher_resident_bytes(sc), 0);

            // Force dense mode (sparse_max_cap = 0), run query, observe resident_bytes > 0, then release().
            rgraph_searcher_set_sparse_max_cap(sc, 0);
            rgraph_searcher_set_allow_dense_spill(sc, 1);
            rgraph_searcher_set_max_dense_bytes(sc, 1 << 20);
            let opts = CString::new(r#"{"maxHops":4,"costCap":10.0}"#).unwrap();
            let pair = take_json(rgraph_pair_json(snap, sc, 0, 3, opts.as_ptr(), ptr::null()));
            assert!(pair.contains("\"found\":true"), "{pair}");
            let before_release = rgraph_searcher_resident_bytes(sc);
            assert!(before_release > 0, "expected resident bytes after dense search");

            rgraph_searcher_release(sc);
            let after_release = rgraph_searcher_resident_bytes(sc);
            assert!(
                after_release < before_release,
                "release() should free dense pages: before={before_release} after={after_release}"
            );

            // Null safety on all new void functions.
            rgraph_snapshot_warm_hybrid(ptr::null());
            rgraph_searcher_set_allow_dense_spill(ptr::null_mut(), 0);
            rgraph_searcher_set_sparse_max_cap(ptr::null_mut(), 64);
            rgraph_searcher_set_max_dense_bytes(ptr::null_mut(), 1024);
            rgraph_searcher_release(ptr::null_mut());

            rgraph_searcher_free(sc);
            rgraph_snapshot_close(snap);
        }
        let _ = std::fs::remove_file(&path);
    }
}
