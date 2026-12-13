//! Complete queryable graph snapshot: CSR graph, embedded schema, universal string keys,
//! display names, and columnar node/edge attributes.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
#[cfg(not(target_family = "wasm"))]
use std::time::{SystemTime, UNIX_EPOCH};

use crate::accel::ProfileAccelerator;
use crate::attrs::{EdgeAttrs, NodeAttrs};
use crate::graph::{CancelToken, Graph, HopRules, NodeId, NoopHopFilter, View};
use crate::hash::fnv1a_64;
use crate::label_index::{LabelIndex, LabelNodesIter};
use crate::region::Region;
use crate::schema::{LabelId, Profile, Schema};

/// Snapshot provenance metadata stored in the binary header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Provenance {
    pub node_count: u32,
    pub edge_count: u64,
    /// Snapshot creation timestamp in Unix seconds (UTC).
    pub created_at: i64,
    /// Optional free-form build tag / dataset label (e.g. `"demo"`, `"2026-01-15"`).
    pub dataset: String,
}

impl Provenance {
    #[must_use]
    pub fn now_unix() -> i64 {
        #[cfg(not(target_family = "wasm"))]
        {
            SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
        }
        #[cfg(target_family = "wasm")]
        {
            0
        }
    }
}

/// Page-fence stride for [`SectionKind::KeyRadixIndex`](crate::pack::SectionKind::KeyRadixIndex):
/// 512 × 8-byte `u64` hashes = 4 KiB (1 NVMe/OS page per fence interval).
pub(crate) const KEY_RADIX_STRIDE: usize = 512;

/// Minimum node count before automatically emitting a page-fence `KeyRadixIndex` section.
pub(crate) const KEY_RADIX_MIN_NODES: usize = 1024;

/// Build a 4 KiB page-fence index storing every 512th entry of sorted `key_hashes`.
#[must_use]
pub(crate) fn build_key_radix(key_hashes: &[u64]) -> Vec<u64> {
    if key_hashes.is_empty() {
        return Vec::new();
    }
    key_hashes.iter().step_by(KEY_RADIX_STRIDE).copied().collect()
}

/// Everything the search engine needs at query time.
///
/// All large arrays are zero-copy mapped regions so a packed `RGRAPH01` file is served straight from disk
/// with zero parsing and zero heap copies.
#[derive(Debug)]
pub struct Snapshot {
    pub schema: Schema,
    pub provenance: Provenance,
    pub graph: Graph,
    pub node_attrs: NodeAttrs,
    pub edge_attrs: EdgeAttrs,
    /// External UTF-8 keys for all nodes, packed in one contiguous blob (`key_off` length `n + 1`).
    key_blob: Region<u8>,
    key_off: Region<u64>,
    /// Lookup index sorted by `(fnv1a_64(key), node_id)` for `O(log N)` key resolution without
    /// touching `key_blob` until hash candidates match.
    key_hashes: Region<u64>,
    key_nodes: Region<NodeId>,
    /// Optional 4 KiB page-fence index (`key_hashes[0, 512, 1024, ...]`) narrowing `resolve()` to
    /// a single 512-entry page (`<= 1` `NVMe` I/O on cold page cache).
    key_radix: Region<u64>,
    /// Display names packed in one contiguous blob (`name_off` length `n + 1`, empty if absent).
    name_blob: Region<u8>,
    name_off: Region<u64>,
    /// Total file size when loaded via `mmap`, or `0` when built in memory.
    mapped_bytes: usize,
    /// Precompiled [`HopRules`] parallel to `schema.profiles`.
    compiled_rules: Vec<HopRules>,
    /// Optional compressed Roaring/bitpacked label index (`RGRAPH01` `SectionKind::LabelIndex`).
    label_index: LabelIndex,
}

impl Snapshot {
    /// Construct a snapshot from owned vectors (used by importers, generators, and tests).
    ///
    /// # Panics
    ///
    /// Panics if `keys.len() != graph.node_count()`, or if `names` is non-empty and
    /// `names.len() != graph.node_count()`.
    #[must_use]
    pub fn from_parts(
        schema: Schema,
        provenance: Provenance,
        graph: Graph,
        node_attrs: NodeAttrs,
        edge_attrs: EdgeAttrs,
        keys: &[String],
        names: &[String],
    ) -> Self {
        let n = graph.node_count();
        assert_eq!(keys.len(), n, "keys must cover every node");
        assert!(names.is_empty() || names.len() == n, "names must be empty or cover every node");

        let mut key_blob = Vec::new();
        let mut key_off = Vec::with_capacity(n + 1);
        key_off.push(0u64);
        let mut pairs: Vec<(u64, NodeId)> = Vec::with_capacity(n);
        for (i, k) in keys.iter().enumerate() {
            key_blob.extend_from_slice(k.as_bytes());
            key_off.push(key_blob.len() as u64);
            if !k.is_empty() {
                #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
                let id = i as NodeId;
                pairs.push((fnv1a_64(k.as_bytes()), id));
            }
        }
        pairs.sort_unstable();
        let mut key_hashes = Vec::with_capacity(pairs.len());
        let mut key_nodes = Vec::with_capacity(pairs.len());
        for (h, id) in pairs {
            key_hashes.push(h);
            key_nodes.push(id);
        }

        let (name_blob, name_off) = if names.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let mut blob = Vec::new();
            let mut off = Vec::with_capacity(n + 1);
            off.push(0u64);
            for s in names {
                blob.extend_from_slice(s.as_bytes());
                off.push(blob.len() as u64);
            }
            (blob, off)
        };

        Self::from_regions(
            schema,
            provenance,
            graph,
            node_attrs,
            edge_attrs,
            key_blob.into(),
            key_off.into(),
            key_hashes.into(),
            key_nodes.into(),
            name_blob.into(),
            name_off.into(),
            0,
        )
    }

    /// Construct a snapshot from contiguous UTF-8 key/name byte blobs and offset tables without
    /// allocating per-node [`String`] objects.
    ///
    /// Preferred over [`Snapshot::from_parts`] for large-scale custom builders (tens to hundreds
    /// of millions of nodes). `key_off` must have length `graph.node_count() + 1` with monotonic
    /// offsets ending at `key_blob.len()`; `name_off` must either be empty (with empty `name_blob`)
    /// or also have length `graph.node_count() + 1`.
    ///
    /// # Panics
    ///
    /// Panics if `key_off` or `name_off` lengths, monotonicity, or final offsets do not match
    /// `graph.node_count()` and their corresponding byte blobs.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub fn from_blobs(
        schema: Schema,
        provenance: Provenance,
        graph: Graph,
        node_attrs: NodeAttrs,
        edge_attrs: EdgeAttrs,
        key_blob: Vec<u8>,
        key_off: Vec<u64>,
        name_blob: Vec<u8>,
        name_off: Vec<u64>,
    ) -> Self {
        let n = graph.node_count();
        assert_eq!(key_off.len(), n + 1, "key_off must have length node_count + 1");
        assert!(
            key_off.last().copied().unwrap_or(0) == key_blob.len() as u64,
            "key_off last offset must equal key_blob.len()"
        );
        assert!(
            (name_off.is_empty() && name_blob.is_empty())
                || (name_off.len() == n + 1 && name_off.last().copied().unwrap_or(0) == name_blob.len() as u64),
            "name_off/name_blob must be both empty or cover every node"
        );

        let mut pairs: Vec<(u64, NodeId)> = Vec::with_capacity(n);
        for i in 0..n {
            let lo = usize::try_from(key_off[i]).unwrap_or(usize::MAX);
            let hi = usize::try_from(key_off[i + 1]).unwrap_or(usize::MAX);
            assert!(lo <= hi && hi <= key_blob.len(), "key_off must be monotonic and in bounds");
            if lo < hi {
                #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
                let id = i as NodeId;
                pairs.push((fnv1a_64(&key_blob[lo..hi]), id));
            }
        }
        pairs.sort_unstable();
        let mut key_hashes = Vec::with_capacity(pairs.len());
        let mut key_nodes = Vec::with_capacity(pairs.len());
        for (h, id) in pairs {
            key_hashes.push(h);
            key_nodes.push(id);
        }

        Self::from_regions(
            schema,
            provenance,
            graph,
            node_attrs,
            edge_attrs,
            key_blob.into(),
            key_off.into(),
            key_hashes.into(),
            key_nodes.into(),
            name_blob.into(),
            name_off.into(),
            0,
        )
    }

    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub(crate) fn from_regions(
        schema: Schema,
        provenance: Provenance,
        graph: Graph,
        node_attrs: NodeAttrs,
        edge_attrs: EdgeAttrs,
        key_blob: Region<u8>,
        key_off: Region<u64>,
        key_hashes: Region<u64>,
        key_nodes: Region<NodeId>,
        name_blob: Region<u8>,
        name_off: Region<u64>,
        mapped_bytes: usize,
    ) -> Self {
        assert_eq!(key_hashes.len(), key_nodes.len());
        let compiled_rules = schema.profiles.iter().map(HopRules::from_profile).collect();
        Self {
            schema,
            provenance,
            graph,
            node_attrs,
            edge_attrs,
            key_blob,
            key_off,
            key_hashes,
            key_nodes,
            key_radix: Region::default(),
            name_blob,
            name_off,
            mapped_bytes,
            compiled_rules,
            label_index: LabelIndex::default(),
        }
    }

    pub(crate) fn with_label_index(mut self, label_index: LabelIndex) -> Self {
        self.label_index = label_index;
        self
    }

    pub(crate) fn with_key_radix(mut self, key_radix: Region<u64>) -> Self {
        self.key_radix = key_radix;
        self
    }

    /// Returns `true` when this snapshot carries a 4 KiB page-fence `KeyRadixIndex`.
    #[must_use]
    #[inline]
    pub fn has_key_radix(&self) -> bool {
        !self.key_radix.is_empty()
    }

    /// Returns `true` when this snapshot carries a compressed Roaring/bitpacked [`LabelIndex`].
    #[must_use]
    #[inline]
    pub fn has_label_index(&self) -> bool {
        !self.label_index.is_empty()
    }

    /// Borrow the compressed [`LabelIndex`] (may be empty if built with `write_label_index = false`).
    #[must_use]
    #[inline]
    pub fn label_index(&self) -> &LabelIndex {
        &self.label_index
    }

    /// Build and attach a compressed [`LabelIndex`] in memory if not already present.
    pub fn build_label_index(&mut self) {
        if self.label_index.is_empty() {
            self.label_index = LabelIndex::build(self.graph.raw_label());
        }
    }

    /// Exact number of nodes having `label` (`O(1)` when `RGRAPH01` `LabelIndex` is present).
    #[must_use]
    #[expect(
        clippy::naive_bytecount,
        reason = "fallback scan when LabelIndex is absent in zero-dependency rgraph-core"
    )]
    pub fn label_node_count(&self, label: LabelId) -> u32 {
        if !self.label_index.is_empty() {
            return self.label_index.label_count(label);
        }
        #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in u32")]
        let count = self.graph.raw_label().iter().filter(|&&l| l == label).count() as u32;
        count
    }

    /// Zero-allocation ascending iterator over nodes with `label` when a compressed [`LabelIndex`]
    /// is loaded (`None` if built with `write_label_index = false`).
    #[must_use]
    pub fn iter_label_nodes(&self, label: LabelId) -> Option<LabelNodesIter<'_>> {
        (!self.label_index.is_empty()).then(|| self.label_index.iter_label(label))
    }

    /// Warm hot CSR arrays into page cache and advise `MADV_RANDOM` on cold sections.
    pub fn warm(&self) {
        self.graph.prefault();
        self.key_radix.advise_willneed();
        let _ = crate::region::prefault(&self.key_radix);
        self.key_hashes.advise_random();
        self.key_nodes.advise_random();
        self.key_blob.advise_random();
        self.key_off.advise_random();
        self.name_blob.advise_random();
        self.name_off.advise_random();
        self.node_attrs.advise_random();
        self.edge_attrs.advise_random();
        self.label_index.advise_random();
    }

    /// Hybrid NVMe/RAM warmup for billion-edge deployments where the full CSR exceeds host RAM:
    /// advises `MADV_RANDOM` on large CSR adjacency payloads and cold sections while prefaulting
    /// only tiny index headers (`KeyRadixIndex` and `LabelIndex` directory).
    ///
    /// Use [`Self::warm_hybrid_with_options`] to also pin per-node arrays (`off`/`label`/`degree`)
    /// when host RAM permits.
    pub fn warm_hybrid(&self) {
        self.warm_hybrid_with_options(false);
    }

    /// Configurable hybrid warmup: advises `MADV_RANDOM` on large CSR data and cold sections,
    /// prefaults `KeyRadixIndex` and `LabelIndex` headers, and optionally prefaults per-node arrays
    /// when `pin_node_arrays` is `true`.
    pub fn warm_hybrid_with_options(&self, pin_node_arrays: bool) {
        self.graph.advise_random_csr();
        if pin_node_arrays {
            self.graph.prefault_node_arrays();
        } else {
            self.graph.advise_random_node_arrays();
        }
        self.key_hashes.advise_random();
        self.key_nodes.advise_random();
        self.key_blob.advise_random();
        self.key_off.advise_random();
        self.name_blob.advise_random();
        self.name_off.advise_random();
        self.node_attrs.advise_random();
        self.edge_attrs.advise_random();
        self.label_index.advise_random();
        // Prefault only tiny metadata/index sections (`KeyRadixIndex`, `LabelIndex` directory).
        self.key_radix.advise_willneed();
        let _ = crate::region::prefault(&self.key_radix);
        self.label_index.prefault_header();
    }

    #[inline]
    fn key_hash_range(&self, h: u64) -> (usize, usize) {
        let lo = if self.key_radix.is_empty() {
            self.key_hashes.partition_point(|&x| x < h)
        } else {
            let p = self.key_radix.partition_point(|&x| x < h);
            if p == 0 {
                0
            } else {
                let start = ((p - 1) * KEY_RADIX_STRIDE).min(self.key_hashes.len());
                let end = (p * KEY_RADIX_STRIDE).min(self.key_hashes.len());
                start + self.key_hashes[start..end].partition_point(|&x| x < h)
            }
        };
        let mut hi = lo;
        while hi < self.key_hashes.len() && self.key_hashes[hi] == h {
            hi += 1;
        }
        (lo, hi)
    }

    /// Resolve a node by its external UTF-8 key, optionally restricted to a specific [`LabelId`].
    #[must_use]
    pub fn resolve(&self, label: Option<LabelId>, key: &str) -> Option<NodeId> {
        if key.is_empty() || self.key_hashes.is_empty() {
            return None;
        }
        let h = fnv1a_64(key.as_bytes());
        let (lo, hi) = self.key_hash_range(h);
        for i in lo..hi {
            let node = self.key_nodes[i];
            if let Some(req_label) = label
                && self.graph.label(node) != req_label
            {
                continue;
            }
            if self.key_of(node) == key {
                return Some(node);
            }
        }
        None
    }

    /// Resolve all nodes sharing external UTF-8 `key` (useful for detecting cross-label collisions).
    #[must_use]
    pub fn resolve_all(&self, key: &str) -> Vec<NodeId> {
        let mut out = Vec::new();
        if key.is_empty() || self.key_hashes.is_empty() {
            return out;
        }
        let h = fnv1a_64(key.as_bytes());
        let (lo, hi) = self.key_hash_range(h);
        for i in lo..hi {
            let node = self.key_nodes[i];
            if self.key_of(node) == key {
                out.push(node);
            }
        }
        out
    }

    /// Resolve a node by external key with an optional label name (e.g. `"Account"`).
    #[must_use]
    pub fn resolve_named(&self, label_name: Option<&str>, key: &str) -> Option<NodeId> {
        let label = match label_name {
            Some(name) => Some(self.schema.label_by_name(name)?),
            None => None,
        };
        self.resolve(label, key)
    }

    /// Resolve an identifier that may be either `"Label:key"`, a raw key, or `"#id"` (dense `NodeId`).
    #[must_use]
    pub fn resolve_ref(&self, spec: &str) -> Option<NodeId> {
        let s = spec.trim();
        if let Some(raw_id) = s.strip_prefix('#')
            && let Ok(id) = raw_id.parse::<NodeId>()
            && (id as usize) < self.graph.node_count()
        {
            return Some(id);
        }
        if let Some((lbl, key)) = s.split_once(':')
            && let Some(lid) = self.schema.label_by_name(lbl)
            && let Some(node) = self.resolve(Some(lid), key)
        {
            return Some(node);
        }
        self.resolve(None, s)
    }

    /// Return up to `limit` highest-degree nodes, optionally restricted to `label_filter`.
    ///
    /// Ordered by descending degree, tie-broken by ascending [`NodeId`]. Uses `O(limit)` memory.
    #[must_use]
    pub fn top_degree_nodes(&self, label_filter: Option<u8>, limit: usize) -> Vec<NodeId> {
        self.top_degree_nodes_with_cancel(label_filter, limit, CancelToken::none())
    }

    /// Cooperative-cancellation variant of [`Self::top_degree_nodes`].
    #[must_use]
    pub fn top_degree_nodes_with_cancel(
        &self,
        label_filter: Option<u8>,
        limit: usize,
        cancel: CancelToken<'_>,
    ) -> Vec<NodeId> {
        let n = self.graph.node_count();
        if n == 0 || limit == 0 {
            return Vec::new();
        }
        let cap = limit.min(n);
        let mut heap: BinaryHeap<(Reverse<u32>, NodeId)> = BinaryHeap::with_capacity(cap + 1);
        let has_cancel = cancel.is_enabled();
        if let Some(req) = label_filter
            && !self.label_index.is_empty()
        {
            for (step, id) in self.label_index.iter_label(req).enumerate() {
                if has_cancel && step.trailing_zeros() >= 12 && cancel.is_cancelled() {
                    break;
                }
                let entry = (Reverse(self.graph.degree(id)), id);
                if heap.len() < cap {
                    heap.push(entry);
                } else if let Some(&worst) = heap.peek()
                    && entry < worst
                {
                    let _ = heap.pop();
                    heap.push(entry);
                }
            }
            return heap.into_sorted_vec().into_iter().map(|(_, id)| id).collect();
        }
        for i in 0..n {
            if has_cancel && i.trailing_zeros() >= 12 && cancel.is_cancelled() {
                break;
            }
            #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
            let id = i as NodeId;
            if let Some(req) = label_filter
                && self.graph.label(id) != req
            {
                continue;
            }
            let entry = (Reverse(self.graph.degree(id)), id);
            if heap.len() < cap {
                heap.push(entry);
            } else if let Some(&worst) = heap.peek()
                && entry < worst
            {
                let _ = heap.pop();
                heap.push(entry);
            }
        }
        heap.into_sorted_vec().into_iter().map(|(_, id)| id).collect()
    }

    /// Case-insensitive substring search over node keys and display names, optionally restricted
    /// to `label_filter` and cooperatively bounded by `cancel`.
    ///
    /// Results are ranked with exact matches first, then prefix matches, then substring matches,
    /// tie-broken by descending degree and ascending [`NodeId`]. Uses `O(limit)` heap memory.
    /// An empty/whitespace query returns [`Self::top_degree_nodes_with_cancel`].
    #[must_use]
    pub fn search_nodes(
        &self,
        query: &str,
        label_filter: Option<u8>,
        limit: usize,
        cancel: CancelToken<'_>,
    ) -> Vec<NodeId> {
        self.search_nodes_ordered(query, label_filter, limit, false, cancel)
    }

    /// Case-insensitive substring search like [`Self::search_nodes`], but ranked globally by
    /// descending degree across all matching nodes (tie-broken by match tier, then [`NodeId`]).
    #[must_use]
    pub fn search_nodes_by_degree(
        &self,
        query: &str,
        label_filter: Option<u8>,
        limit: usize,
        cancel: CancelToken<'_>,
    ) -> Vec<NodeId> {
        self.search_nodes_ordered(query, label_filter, limit, true, cancel)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    fn search_nodes_ordered(
        &self,
        query: &str,
        label_filter: Option<u8>,
        limit: usize,
        sort_by_degree: bool,
        cancel: CancelToken<'_>,
    ) -> Vec<NodeId> {
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        enum RankKey {
            Relevance(u8, Reverse<u32>, NodeId),
            Degree(Reverse<u32>, u8, NodeId),
        }

        impl RankKey {
            const fn node(self) -> NodeId {
                match self {
                    Self::Relevance(_, _, id) | Self::Degree(_, _, id) => id,
                }
            }
        }

        let n = self.graph.node_count();
        if n == 0 || limit == 0 {
            return Vec::new();
        }
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return self.top_degree_nodes_with_cancel(label_filter, limit, cancel);
        }

        let cap = limit.min(n);
        let has_cancel = cancel.is_enabled();

        let mut heap: BinaryHeap<RankKey> = BinaryHeap::with_capacity(cap + 1);
        let push_hit = |heap: &mut BinaryHeap<RankKey>, tier: u8, deg: u32, id: NodeId| {
            let entry = if sort_by_degree {
                RankKey::Degree(Reverse(deg), tier, id)
            } else {
                RankKey::Relevance(tier, Reverse(deg), id)
            };
            if heap.len() < cap {
                heap.push(entry);
            } else if let Some(&worst) = heap.peek()
                && entry < worst
            {
                let _ = heap.pop();
                heap.push(entry);
            }
        };

        if trimmed.is_ascii() {
            let needle: Vec<u8> = trimmed.bytes().map(|b| b.to_ascii_lowercase()).collect();
            let mut visit_ascii = |id: NodeId| {
                let k_tier = match_ascii_ci(self.key_of(id).as_bytes(), &needle);
                let n_tier =
                    if k_tier == Some(0) { Some(0) } else { match_ascii_ci(self.name_of(id).as_bytes(), &needle) };
                let tier = match (k_tier, n_tier) {
                    (Some(a), Some(b)) => a.min(b),
                    (Some(a), None) | (None, Some(a)) => a,
                    (None, None) => return,
                };
                push_hit(&mut heap, tier, self.graph.degree(id), id);
            };
            if let Some(req) = label_filter
                && !self.label_index.is_empty()
            {
                for (step, id) in self.label_index.iter_label(req).enumerate() {
                    if has_cancel && step.trailing_zeros() >= 12 && cancel.is_cancelled() {
                        break;
                    }
                    visit_ascii(id);
                }
            } else {
                for i in 0..n {
                    if has_cancel && i.trailing_zeros() >= 12 && cancel.is_cancelled() {
                        break;
                    }
                    #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
                    let id = i as NodeId;
                    if let Some(req) = label_filter
                        && self.graph.label(id) != req
                    {
                        continue;
                    }
                    visit_ascii(id);
                }
            }
        } else {
            let needle = trimmed.to_lowercase();
            let mut visit_unicode = |id: NodeId| {
                let k_tier = match_unicode_ci(self.key_of(id), &needle);
                let n_tier = if k_tier == Some(0) { Some(0) } else { match_unicode_ci(self.name_of(id), &needle) };
                let tier = match (k_tier, n_tier) {
                    (Some(a), Some(b)) => a.min(b),
                    (Some(a), None) | (None, Some(a)) => a,
                    (None, None) => return,
                };
                push_hit(&mut heap, tier, self.graph.degree(id), id);
            };
            if let Some(req) = label_filter
                && !self.label_index.is_empty()
            {
                for (step, id) in self.label_index.iter_label(req).enumerate() {
                    if has_cancel && step.trailing_zeros() >= 12 && cancel.is_cancelled() {
                        break;
                    }
                    visit_unicode(id);
                }
            } else {
                for i in 0..n {
                    if has_cancel && i.trailing_zeros() >= 12 && cancel.is_cancelled() {
                        break;
                    }
                    #[expect(clippy::cast_possible_truncation, reason = "graph node count fits in NodeId (u32)")]
                    let id = i as NodeId;
                    if let Some(req) = label_filter
                        && self.graph.label(id) != req
                    {
                        continue;
                    }
                    visit_unicode(id);
                }
            }
        }

        heap.into_sorted_vec().into_iter().map(RankKey::node).collect()
    }

    /// External UTF-8 key of `node` (empty string if unset).
    #[must_use]
    pub fn key_of(&self, node: NodeId) -> &str {
        let i = node as usize;
        if i + 1 >= self.key_off.len() {
            return "";
        }
        let Ok(start) = usize::try_from(self.key_off[i]) else {
            return "";
        };
        let Ok(end) = usize::try_from(self.key_off[i + 1]) else {
            return "";
        };
        if end > self.key_blob.len() || start > end {
            return "";
        }
        std::str::from_utf8(&self.key_blob[start..end]).unwrap_or("")
    }

    /// Display name of `node`, or empty string when names are absent.
    #[must_use]
    pub fn name_of(&self, node: NodeId) -> &str {
        let i = node as usize;
        if i + 1 >= self.name_off.len() {
            return "";
        }
        let Ok(start) = usize::try_from(self.name_off[i]) else {
            return "";
        };
        let Ok(end) = usize::try_from(self.name_off[i + 1]) else {
            return "";
        };
        if end > self.name_blob.len() || start > end {
            return "";
        }
        std::str::from_utf8(&self.name_blob[start..end]).unwrap_or("")
    }

    /// Human-readable label for logs and CLI reports.
    #[must_use]
    pub fn display_node(&self, node: NodeId) -> String {
        let lbl = self.schema.label_name(self.graph.label(node));
        let key = self.key_of(node);
        let name = self.name_of(node);
        if !name.is_empty() && !key.is_empty() {
            format!("{lbl}:{key} ({name})")
        } else if !key.is_empty() {
            format!("{lbl}:{key}")
        } else {
            format!("{lbl}:#{node}")
        }
    }

    /// Build a [`View`] for a registered profile name with its precompiled [`HopRules`] attached.
    #[must_use]
    pub fn view_profile(&self, name: &str) -> Option<View<'_, NoopHopFilter>> {
        let idx = self.schema.profiles.iter().position(|p| p.name == name)?;
        Some(self.graph.view_for(&self.schema.profiles[idx]).with_rules(&self.compiled_rules[idx]))
    }

    /// Build a [`View`] and compiled [`HopRules`] for a named profile.
    #[must_use]
    pub fn profile_rules(&self, profile: &Profile) -> HopRules {
        HopRules::from_profile(profile)
    }

    /// Build a view with the profile's edge-type mask, hub threshold, direction, and rules.
    #[must_use]
    pub fn view_with_rules<'a>(&'a self, profile: &Profile, rules: &'a HopRules) -> View<'a, NoopHopFilter> {
        self.graph.view_for(profile).with_rules(rules)
    }

    /// Build a RAM-boosted [`ProfileAccelerator`] for a registered profile name.
    ///
    /// Returns `None` if no profile with `profile_name` exists in [`Self::schema`].
    #[must_use]
    pub fn build_profile_accelerator(&self, profile_name: &str) -> Option<ProfileAccelerator> {
        let profile = self.schema.profile_by_name(profile_name)?;
        Some(ProfileAccelerator::build_parallel(&self.graph, profile))
    }

    /// Estimate the resident RAM footprint (in bytes) of a [`ProfileAccelerator`] for
    /// `profile_name` without allocating CSR arrays.
    ///
    /// Returns `None` if no profile with `profile_name` exists in [`Self::schema`].
    #[must_use]
    pub fn estimate_profile_accelerator_bytes(&self, profile_name: &str) -> Option<usize> {
        let profile = self.schema.profile_by_name(profile_name)?;
        Some(ProfileAccelerator::estimate_bytes(&self.graph, profile))
    }

    /// Attempt to build a [`ProfileAccelerator`] for `profile_name` only if its projected RAM
    /// footprint fits within `max_bytes`.
    ///
    /// Returns `None` if `profile_name` is unknown OR if its projected footprint exceeds
    /// `max_bytes` (checked before allocating the CSR arc arrays).
    #[must_use]
    pub fn try_build_profile_accelerator_with_budget(
        &self,
        profile_name: &str,
        max_bytes: usize,
    ) -> Option<ProfileAccelerator> {
        let profile = self.schema.profile_by_name(profile_name)?;
        #[cfg(not(target_family = "wasm"))]
        let threads = if self.graph.node_count() >= 100_000 {
            std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get).min(16)
        } else {
            1
        };
        #[cfg(target_family = "wasm")]
        let threads = 1;
        ProfileAccelerator::try_build_with_budget(&self.graph, profile, NoopHopFilter, max_bytes, threads)
    }

    #[must_use]
    pub fn mapped_bytes(&self) -> usize {
        self.mapped_bytes
    }

    /// Working-set bytes of hot CSR arrays (approximate RSS after warmup).
    #[must_use]
    pub fn hot_bytes(&self) -> usize {
        self.graph.array_bytes()
    }

    /// Total logical bytes across all arrays (hot + cold).
    #[must_use]
    pub fn total_bytes(&self) -> usize {
        self.graph.array_bytes()
            + self.key_blob.byte_len()
            + self.key_off.byte_len()
            + self.key_hashes.byte_len()
            + self.key_nodes.byte_len()
            + self.key_radix.byte_len()
            + self.name_blob.byte_len()
            + self.name_off.byte_len()
            + self.node_attrs.array_bytes()
            + self.edge_attrs.array_bytes()
            + self.label_index.byte_len()
    }

    #[must_use]
    pub fn owned_bytes(&self) -> usize {
        self.graph.owned_bytes()
            + self.key_blob.owned_bytes()
            + self.key_off.owned_bytes()
            + self.key_hashes.owned_bytes()
            + self.key_nodes.owned_bytes()
            + self.key_radix.owned_bytes()
            + self.name_blob.owned_bytes()
            + self.name_off.owned_bytes()
            + self.node_attrs.owned_bytes()
            + self.edge_attrs.owned_bytes()
            + self.label_index.owned_bytes()
    }

    #[must_use]
    pub(crate) fn raw_key_radix(&self) -> &[u64] {
        &self.key_radix
    }

    #[must_use]
    pub(crate) fn clone_key_radix(&self) -> Region<u64> {
        self.key_radix.clone()
    }

    #[expect(clippy::type_complexity, reason = "internal tuple/generic signature avoids one-off wrapper types")]
    pub(crate) fn raw_key_and_name_parts(&self) -> (&[u8], &[u64], &[u64], &[NodeId], &[u8], &[u64]) {
        (&self.key_blob, &self.key_off, &self.key_hashes, &self.key_nodes, &self.name_blob, &self.name_off)
    }

    #[expect(clippy::type_complexity, reason = "internal tuple/generic signature avoids one-off wrapper types")]
    pub(crate) fn clone_key_and_name_regions(
        &self,
    ) -> (Region<u8>, Region<u64>, Region<u64>, Region<NodeId>, Region<u8>, Region<u64>) {
        (
            self.key_blob.clone(),
            self.key_off.clone(),
            self.key_hashes.clone(),
            self.key_nodes.clone(),
            self.name_blob.clone(),
            self.name_off.clone(),
        )
    }
}

fn match_ascii_ci(haystack: &[u8], needle_lower: &[u8]) -> Option<u8> {
    let nlen = needle_lower.len();
    let hlen = haystack.len();
    if nlen == 0 || hlen < nlen {
        return None;
    }
    if haystack[..nlen].iter().zip(needle_lower).all(|(&h, &n)| h.to_ascii_lowercase() == n) {
        return Some(u8::from(hlen != nlen));
    }
    let first = needle_lower[0];
    let last_start = hlen - nlen;
    for start in 1..=last_start {
        if haystack[start].to_ascii_lowercase() == first
            && haystack[start + 1..start + nlen]
                .iter()
                .zip(&needle_lower[1..])
                .all(|(&h, &n)| h.to_ascii_lowercase() == n)
        {
            return Some(2);
        }
    }
    None
}

fn match_unicode_ci(haystack: &str, needle_lower: &str) -> Option<u8> {
    if haystack.is_empty() || needle_lower.is_empty() {
        return None;
    }
    let lower = haystack.to_lowercase();
    if lower == needle_lower {
        Some(0)
    } else if lower.starts_with(needle_lower) {
        Some(1)
    } else if lower.contains(needle_lower) {
        Some(2)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::attrs::{EdgeAttrs, NodeAttrs};
    use crate::graph::build_csr;

    #[test]
    fn search_nodes_ranks_exact_prefix_substring_and_respects_label_and_cancel() {
        let mut s = Schema::new(0.0);
        let person = s.add_label("Person", false).unwrap();
        let company = s.add_label("Company", false).unwrap();
        let link = s.add_edge_type("LINK", 1.0, false).unwrap();

        let keys = vec![
            "mid-acme-0".to_string(),
            "acme-holdings".to_string(),
            "acme".to_string(),
            "p-1".to_string(),
            "p-2".to_string(),
        ];
        let names = vec![
            "Global ACME Parts".to_string(),
            "ACME Holdings Ltd".to_string(),
            "ACME".to_string(),
            "Acme Founder".to_string(),
            "Other Person".to_string(),
        ];
        let labels = vec![company, company, company, person, person];
        // Give node 0 highest degree (3) so we verify tier beats degree!
        let g = build_csr(
            &s,
            5,
            labels,
            &[(0, 1, link, None), (0, 2, link, None), (0, 3, link, None), (1, 4, link, None)],
            None,
        );
        let prov = Provenance { node_count: 5, edge_count: 4, created_at: 0, dataset: "test".into() };
        let snap = Snapshot::from_parts(s, prov, g, NodeAttrs::default(), EdgeAttrs::default(), &keys, &names);

        // Exact match (node 2) -> prefix matches (node 1 deg=2, node 3 deg=1) -> substring match (node 0 deg=3).
        let hits = snap.search_nodes("ACME", None, 10, CancelToken::none());
        assert_eq!(hits, vec![2, 1, 3, 0]);

        // Label filter restricts to Company only.
        let co_hits = snap.search_nodes("acme", Some(company), 10, CancelToken::none());
        assert_eq!(co_hits, vec![2, 1, 0]);

        // Limit bounds output.
        assert_eq!(snap.search_nodes("acme", None, 2, CancelToken::none()), vec![2, 1]);

        // Top degree nodes.
        assert_eq!(snap.top_degree_nodes(None, 2), vec![0, 1]);
        assert_eq!(snap.top_degree_nodes(Some(person), 5), vec![3, 4]);

        // Pre-cancelled token returns empty promptly.
        let cancelled = AtomicBool::new(true);
        assert_eq!(snap.search_nodes("acme", None, 10, CancelToken::from_flag(&cancelled)), Vec::new());
        assert_eq!(snap.top_degree_nodes_with_cancel(None, 10, CancelToken::from_flag(&cancelled)), Vec::new());

        // Global degree ranking returns highest-degree substring match (node 0, deg=3) even when limit=1
        // and exact/prefix matches (nodes 2, 1, 3) exist at lower degrees!
        assert_eq!(snap.search_nodes_by_degree("acme", None, 1, CancelToken::none()), vec![0]);
        assert_eq!(snap.search_nodes_by_degree("acme", None, 4, CancelToken::none()), vec![0, 1, 2, 3]);
    }

    #[test]
    fn search_nodes_unicode_case_folding() {
        let mut s = Schema::new(0.0);
        let org = s.add_label("Org", false).unwrap();
        let link = s.add_edge_type("LINK", 1.0, false).unwrap();
        let keys = vec!["k-1".into(), "k-2".into(), "k-3".into()];
        let names = vec!["Grand Caf\u{00E9} Bistro".into(), "Caf\u{00E9}".into(), "Z\u{00FC}rich Bank".into()];
        let g = build_csr(&s, 3, vec![org; 3], &[(0, 1, link, None), (0, 2, link, None)], None);
        let prov = Provenance { node_count: 3, edge_count: 2, created_at: 0, dataset: "unicode".into() };
        let snap = Snapshot::from_parts(s, prov, g, NodeAttrs::default(), EdgeAttrs::default(), &keys, &names);

        // Exact Unicode match (node 1) beats substring match (node 0) in relevance mode.
        assert_eq!(snap.search_nodes("CAF\u{00C9}", None, 5, CancelToken::none()), vec![1, 0]);
        // Degree mode puts node 0 (deg=2) ahead of node 1 (deg=1) even at limit=1.
        assert_eq!(snap.search_nodes_by_degree("CAF\u{00C9}", None, 1, CancelToken::none()), vec![0]);
        assert_eq!(snap.search_nodes("z\u{00FC}rich", None, 5, CancelToken::none()), vec![2]);
    }

    #[test]
    fn from_blobs_builds_resolvable_snapshot_without_per_node_strings() {
        let mut s = Schema::new(0.0);
        let dom = s.add_label("Domain", false).unwrap();
        let link = s.add_edge_type("LINKS_TO", 1.0, true).unwrap();
        let g = build_csr(&s, 3, vec![dom; 3], &[(0, 1, link, None), (1, 2, link, None)], None);
        let prov = Provenance { node_count: 3, edge_count: 2, created_at: 0, dataset: "blobs".into() };
        let key_blob = b"example.orgrust-lang.orggithub.com".to_vec();
        let key_off = vec![0, 11, 24, 34];
        let snap = Snapshot::from_blobs(
            s,
            prov,
            g,
            NodeAttrs::default(),
            EdgeAttrs::default(),
            key_blob,
            key_off,
            Vec::new(),
            Vec::new(),
        );
        assert_eq!(snap.resolve_ref("example.org"), Some(0));
        assert_eq!(snap.resolve_ref("Domain:rust-lang.org"), Some(1));
        assert_eq!(snap.resolve_ref("github.com"), Some(2));
        assert_eq!(snap.key_of(1), "rust-lang.org");
        assert_eq!(snap.name_of(1), "");
    }
}
