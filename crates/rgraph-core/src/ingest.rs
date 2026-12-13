//! Universal CSV / JSONL importers, incremental edge refresh loader, and built-in deterministic
//! synthetic graph generator.
//!
//! Zero external dependencies: ships an RFC-4180 CSV parser (including multiline quoted fields and
//! UTF-8 BOM handling), a hardened JSONL object parser (UTF-16 surrogate pairs, nested objects &
//! arrays, numeric IDs), and a `SplitMix64` heterogeneous scale-free graph generator.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, ErrorKind};
use std::path::Path;

use crate::attrs::{AttrValue, EdgeAttrsBuilder, NodeAttrsBuilder, parse_attr_auto};
use crate::graph::{NodeId, build_csr, build_csr_with_hot_cols};
use crate::hash::fnv1a_64;
use crate::hot_cols::{
    MISSING_AMOUNT, MISSING_TIMESTAMP, UNSET_NODE_CODE, UNSET_NODE_SCORE, attr_to_amount, attr_to_node_code,
    attr_to_node_score, attr_to_timestamp, is_amount_col, is_node_code_col, is_node_score_col, is_timestamp_col,
};
use crate::schema::{Direction, EdgeTypeId, LabelId, Profile, Schema};
use crate::snapshot::{Provenance, Snapshot};

/// Low-RAM streaming node arena that packs external keys and display names directly into flat
/// `RGRAPH01`-ready byte blobs (`Vec<u8>` + `Vec<u64>` offsets) with a single compact open-addressing
/// `Vec<NodeId>` hash index (~8 B/node, zero per-node `String` heap allocations).
pub struct NodeArena {
    key_blob: Vec<u8>,
    key_off: Vec<u64>,
    name_blob: Vec<u8>,
    name_off: Vec<u64>,
    labels: Vec<LabelId>,
    has_any_name: bool,
    hot_codes: Vec<u32>,
    has_hot_codes: bool,
    hot_scores: Vec<f32>,
    has_hot_scores: bool,
    slots: Vec<NodeId>,
}

impl std::fmt::Debug for NodeArena {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeArena")
            .field("len", &self.labels.len())
            .field("key_blob_bytes", &self.key_blob.len())
            .field("name_blob_bytes", &self.name_blob.len())
            .field("slots", &self.slots.len())
            .finish_non_exhaustive()
    }
}

impl Default for NodeArena {
    fn default() -> Self {
        Self::new()
    }
}

const ARENA_EMPTY: NodeId = NodeId::MAX;

impl NodeArena {
    /// Create an empty streaming [`NodeArena`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            key_blob: Vec::new(),
            key_off: vec![0],
            name_blob: Vec::new(),
            name_off: vec![0],
            labels: Vec::new(),
            has_any_name: false,
            hot_codes: Vec::new(),
            has_hot_codes: false,
            hot_scores: Vec::new(),
            has_hot_scores: false,
            slots: vec![ARENA_EMPTY; 256],
        }
    }

    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.labels.len()
    }

    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.labels.is_empty()
    }

    #[inline]
    fn key_bytes(&self, id: NodeId) -> &[u8] {
        let i = id as usize;
        #[expect(clippy::cast_possible_truncation, reason = "in-memory key_blob offsets fit in usize")]
        let (s, e) = (self.key_off[i] as usize, self.key_off[i + 1] as usize);
        &self.key_blob[s..e]
    }

    fn grow_slots(&mut self) {
        let new_cap = (self.slots.len() * 2).max(256);
        let mask = new_cap - 1;
        let mut next = vec![ARENA_EMPTY; new_cap];
        for &id in &self.slots {
            if id != ARENA_EMPTY {
                let h = fnv1a_64(self.key_bytes(id));
                let mut idx = usize::try_from(h & (mask as u64)).unwrap_or(0);
                while next[idx] != ARENA_EMPTY {
                    idx = (idx + 1) & mask;
                }
                next[idx] = id;
            }
        }
        self.slots = next;
    }

    /// Insert `(label, key, name)`. Returns `Ok(Some(id))` if newly inserted, or `Ok(None)` if
    /// `(label, key)` is already present in the arena.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if the node count exceeds `u32::MAX - 1`.
    pub fn insert_if_absent(&mut self, label: LabelId, key: &str, name: &str) -> io::Result<Option<NodeId>> {
        if self.len() >= (ARENA_EMPTY as usize) {
            return Err(io::Error::new(ErrorKind::InvalidData, "node count exceeds u32::MAX - 1 limit"));
        }
        if (self.len() + 1) * 2 >= self.slots.len() {
            self.grow_slots();
        }
        let kb = key.as_bytes();
        let h = fnv1a_64(kb);
        let mask = self.slots.len() - 1;
        let mut idx = usize::try_from(h & (mask as u64)).unwrap_or(0);
        loop {
            let cur = self.slots[idx];
            if cur == ARENA_EMPTY {
                let id = NodeId::try_from(self.labels.len())
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "node count exceeds u32::MAX - 1 limit"))?;
                self.key_blob.extend_from_slice(kb);
                self.key_off.push(self.key_blob.len() as u64);
                if !name.is_empty() {
                    self.has_any_name = true;
                    self.name_blob.extend_from_slice(name.as_bytes());
                }
                self.name_off.push(self.name_blob.len() as u64);
                self.labels.push(label);
                self.slots[idx] = id;
                return Ok(Some(id));
            }
            if self.labels[cur as usize] == label && self.key_bytes(cur) == kb {
                return Ok(None);
            }
            idx = (idx + 1) & mask;
        }
    }

    /// Insert `(label, key, name)`, failing if `(label, key)` already exists.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` on duplicate `(label, key)` or node-count overflow.
    pub fn insert(&mut self, label: LabelId, key: &str, name: &str) -> io::Result<NodeId> {
        self.insert_if_absent(label, key, name)?
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, format!("duplicate node key '{key}'")))
    }

    pub(crate) fn insert_dense_unchecked(&mut self, label: LabelId, key: &str, name: &str) -> io::Result<NodeId> {
        if self.len() >= (ARENA_EMPTY as usize) {
            return Err(io::Error::new(ErrorKind::InvalidData, "node count exceeds u32::MAX - 1 limit"));
        }
        let id = NodeId::try_from(self.labels.len())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "node count exceeds u32::MAX - 1 limit"))?;
        self.key_blob.extend_from_slice(key.as_bytes());
        self.key_off.push(self.key_blob.len() as u64);
        if !name.is_empty() {
            self.has_any_name = true;
            self.name_blob.extend_from_slice(name.as_bytes());
        }
        self.name_off.push(self.name_blob.len() as u64);
        self.labels.push(label);
        Ok(id)
    }

    #[must_use]
    pub fn find(&self, label: Option<LabelId>, key: &str) -> Option<NodeId> {
        if self.slots.is_empty() {
            return None;
        }
        let kb = key.as_bytes();
        let h = fnv1a_64(kb);
        let mask = self.slots.len() - 1;
        let mut idx = usize::try_from(h & (mask as u64)).unwrap_or(0);
        loop {
            let cur = self.slots[idx];
            if cur == ARENA_EMPTY {
                return None;
            }
            if self.key_bytes(cur) == kb && label.is_none_or(|l| self.labels[cur as usize] == l) {
                return Some(cur);
            }
            idx = (idx + 1) & mask;
        }
    }

    #[must_use]
    pub fn resolve(&self, spec: &str, schema: &Schema) -> Option<NodeId> {
        if let Some((lbl, key)) = spec.split_once(':')
            && let Some(lid) = schema.label_by_name(lbl)
            && let Some(id) = self.find(Some(lid), key)
        {
            return Some(id);
        }
        self.find(None, spec)
    }

    /// Resolve `spec` in the arena or insert a new node under its prefix label or `default_label`.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if `spec` is empty, label resolution fails, or node count overflows.
    pub fn resolve_or_insert(
        &mut self,
        spec: &str,
        schema: &mut Schema,
        infer: bool,
        default_label: &str,
    ) -> io::Result<NodeId> {
        if spec.is_empty() {
            return Err(io::Error::new(ErrorKind::InvalidData, "empty node reference in edge list"));
        }
        if let Some((lbl, key)) = spec.split_once(':')
            && !lbl.is_empty()
            && !key.is_empty()
            && let Some(lid) = schema.label_by_name(lbl)
        {
            return match self.find(Some(lid), key) {
                Some(id) => Ok(id),
                None => self.insert(lid, key, ""),
            };
        }
        if let Some(id) = self.find(None, spec) {
            return Ok(id);
        }
        let lid = resolve_or_add_label(schema, default_label, infer)?;
        self.insert(lid, spec, "")
    }

    pub fn drop_lookup_index(&mut self) {
        self.slots = Vec::new();
    }

    #[expect(clippy::type_complexity, reason = "internal tuple/generic signature avoids one-off wrapper types")]
    pub(crate) fn into_raw_parts(
        mut self,
    ) -> (Vec<u8>, Vec<u64>, Vec<u8>, Vec<u64>, Vec<LabelId>, Option<Vec<u32>>, Option<Vec<f32>>) {
        self.drop_lookup_index();
        let node_count = self.labels.len();
        let node_codes = if self.has_hot_codes {
            self.hot_codes.resize(node_count, UNSET_NODE_CODE);
            Some(self.hot_codes)
        } else {
            None
        };
        let node_scores = if self.has_hot_scores {
            self.hot_scores.resize(node_count, UNSET_NODE_SCORE);
            Some(self.hot_scores)
        } else {
            None
        };
        let (name_blob, name_off) =
            if self.has_any_name { (self.name_blob, self.name_off) } else { (Vec::new(), Vec::new()) };
        (self.key_blob, self.key_off, name_blob, name_off, self.labels, node_codes, node_scores)
    }

    /// Record a hot `u32` category/jurisdiction code for `node_id` (lazily allocates the column).
    pub fn set_hot_code(&mut self, node_id: NodeId, code: u32) {
        if code == UNSET_NODE_CODE {
            return;
        }
        let idx = node_id as usize;
        if self.hot_codes.len() <= idx {
            self.hot_codes.resize(self.labels.len().max(idx + 1), UNSET_NODE_CODE);
        }
        self.hot_codes[idx] = code;
        self.has_hot_codes = true;
    }

    /// Record a hot `f32` risk/relevance score for `node_id` (lazily allocates the column).
    pub fn set_hot_score(&mut self, node_id: NodeId, score: f32) {
        if !score.is_finite() {
            return;
        }
        let idx = node_id as usize;
        if self.hot_scores.len() <= idx {
            self.hot_scores.resize(self.labels.len().max(idx + 1), UNSET_NODE_SCORE);
        }
        self.hot_scores[idx] = score;
        self.has_hot_scores = true;
    }

    #[must_use]
    pub fn build_snapshot(
        self,
        schema: Schema,
        edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)>,
        node_attrs: NodeAttrsBuilder,
        edge_attrs: EdgeAttrsBuilder,
        dataset: String,
    ) -> Snapshot {
        self.build_snapshot_with_hot_cols(schema, edges, None, None, node_attrs, edge_attrs, dataset)
    }

    /// Build a [`Snapshot`] including optional edge-aligned hot timestamps/amounts and any node
    /// hot codes/scores recorded on this arena.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
    )]
    pub fn build_snapshot_with_hot_cols(
        mut self,
        schema: Schema,
        edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)>,
        edge_timestamps: Option<Vec<i64>>,
        edge_amounts: Option<Vec<f64>>,
        node_attrs: NodeAttrsBuilder,
        edge_attrs: EdgeAttrsBuilder,
        dataset: String,
    ) -> Snapshot {
        // Ensure lookup table is freed before CSR + hash index allocation.
        self.drop_lookup_index();
        let node_count = self.labels.len();
        let node_codes = if self.has_hot_codes {
            self.hot_codes.resize(node_count, UNSET_NODE_CODE);
            Some(self.hot_codes)
        } else {
            None
        };
        let node_scores = if self.has_hot_scores {
            self.hot_scores.resize(node_count, UNSET_NODE_SCORE);
            Some(self.hot_scores)
        } else {
            None
        };
        let graph = build_csr_with_hot_cols(
            &schema,
            node_count,
            self.labels,
            &edges,
            None,
            edge_timestamps.as_deref(),
            edge_amounts.as_deref(),
            node_codes,
            node_scores,
        );
        let edge_count = (graph.arc_count() / 2) as u64;
        drop(edges);
        drop(edge_timestamps);
        drop(edge_amounts);

        let mut pairs: Vec<(u64, NodeId)> = Vec::with_capacity(node_count);
        for i in 0..node_count {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "in-memory key_blob offsets and node IDs fit in usize/NodeId"
            )]
            let (s, e, id) = (self.key_off[i] as usize, self.key_off[i + 1] as usize, i as NodeId);
            if e > s {
                pairs.push((fnv1a_64(&self.key_blob[s..e]), id));
            }
        }
        pairs.sort_unstable();
        let mut key_hashes = Vec::with_capacity(pairs.len());
        let mut key_nodes = Vec::with_capacity(pairs.len());
        for (h, id) in pairs {
            key_hashes.push(h);
            key_nodes.push(id);
        }

        let (name_blob, name_off) =
            if self.has_any_name { (self.name_blob, self.name_off) } else { (Vec::new(), Vec::new()) };
        #[expect(clippy::cast_possible_truncation, reason = "NodeArena caps node_count below NodeId::MAX")]
        let provenance =
            Provenance { node_count: node_count as u32, edge_count, created_at: Provenance::now_unix(), dataset };
        Snapshot::from_regions(
            schema,
            provenance,
            graph,
            node_attrs.finish(),
            edge_attrs.finish(),
            self.key_blob.into(),
            self.key_off.into(),
            key_hashes.into(),
            key_nodes.into(),
            name_blob.into(),
            name_off.into(),
            0,
        )
    }
}

/// Node identifier resolution mode used by CSV/TSV/JSONL importers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IdMode {
    /// Resolve string keys (`"key"` or `"Label:key"`) against node definitions (default).
    #[default]
    Key,
    /// Pre-indexed dense `0..N-1` `u32` vertex IDs (e.g., Common Crawl `id\tkey` and `src_id\tdst_id`).
    /// Assigns `node_id = parsed_u32` directly and bypasses key hash-joins on edge ingestion.
    DenseU32,
}

/// Configuration for importing a graph from CSV or JSONL files.
#[derive(Debug, Clone)]
pub struct CsvImportConfig {
    pub delimiter: u8,
    pub dataset: String,
    pub default_label: String,
    pub default_edge_type: String,
    pub default_weight: f64,
    /// Attribute column names to always store as [`AttrValue::String`] instead of auto-parsing as
    /// numbers or booleans (prevents identifiers like account IDs, tax IDs, or phone numbers from splitting into
    /// mixed `String`/`Int` types).
    pub string_cols: Vec<String>,
    /// When `true`, edges referencing unknown source/target nodes are skipped instead of failing.
    pub skip_dangling: bool,
    /// When `true`, duplicate `(label, key)` rows in `nodes.csv`/`nodes.jsonl` are skipped
    /// (keeping the first occurrence) instead of failing.
    pub dedup_nodes: bool,
    /// When `true`, CSV/TSV inputs contain no header line (positional columns are assumed).
    pub no_header: bool,
    /// Node ID mode ([`IdMode::Key`] by default, or [`IdMode::DenseU32`] for pre-indexed `0..N-1` inputs).
    pub id_mode: IdMode,
}

impl Default for CsvImportConfig {
    fn default() -> Self {
        Self {
            delimiter: b',',
            dataset: "csv-import".to_string(),
            default_label: "Node".to_string(),
            default_edge_type: "LINK".to_string(),
            default_weight: 1.0,
            string_cols: Vec::new(),
            skip_dangling: false,
            dedup_nodes: false,
            no_header: false,
            id_mode: IdMode::Key,
        }
    }
}

pub(crate) fn is_string_col(cfg: &CsvImportConfig, col_name: &str) -> bool {
    let trimmed = col_name.trim();
    cfg.string_cols.iter().any(|c| c.trim().eq_ignore_ascii_case(trimmed))
}

pub(crate) fn coerce_attr_if_string(cfg: &CsvImportConfig, col_name: &str, av: &AttrValue) -> AttrValue {
    if !is_string_col(cfg, col_name) {
        return av.clone();
    }
    match av {
        AttrValue::String(s) => AttrValue::String(s.clone()),
        AttrValue::Int(i) => AttrValue::String(i.to_string()),
        AttrValue::Float(f) => AttrValue::String(f.to_string()),
        AttrValue::Bool(b) => AttrValue::String(b.to_string()),
    }
}

/// Import a graph snapshot from `nodes.csv` and `edges.csv`.
///
/// - `nodes.csv` header must contain `key` (`id`/`node_key`); optional `label` and `name`; extra
///   columns are imported as auto-typed columnar [`crate::attrs::NodeAttrs`] (unless listed in
///   [`CsvImportConfig::string_cols`]).
/// - `edges.csv` header must contain `src` (`from`/`source`) and `dst` (`to`/`target`); optional
///   `type` (`edge_type`/`rel`/`relation`) and `weight` (`cost`); extra columns become
///   [`crate::attrs::EdgeAttrs`].
/// - Duplicate `(label, key)` pairs are rejected unless [`CsvImportConfig::dedup_nodes`] is set.
/// - If `schema` is `None`, labels and edge types are inferred automatically from the files.
///
/// # Errors
///
/// Returns an I/O error if files cannot be opened or CSV records violate schema/format rules.
pub fn import_csv(
    nodes_path: &Path,
    edges_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let file = File::open(edges_path)?;
    let reader = BufReader::with_capacity(1 << 18, file);
    import_csv_with_edges_reader(nodes_path, reader, schema, cfg)
}

/// Import a graph snapshot from `nodes.csv` on disk and an edge CSV stream from any [`BufRead`]
/// (e.g. `stdin`).
///
/// # Errors
///
/// Returns an I/O error if reading inputs or parsing CSV records fails.
pub fn import_csv_with_edges_reader<R: BufRead>(
    nodes_path: &Path,
    edges_reader: R,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let file = File::open(nodes_path)?;
    let nodes_reader = BufReader::with_capacity(1 << 18, file);
    import_csv_with_readers(nodes_reader, edges_reader, schema, cfg)
}

/// Import a graph snapshot from any node CSV [`BufRead`] stream and edge CSV [`BufRead`] stream
/// (e.g., sharded/gzipped streams or `stdin`).
///
/// # Errors
///
/// Returns an I/O error if reading streams, parsing CSV records, or resolving nodes fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn import_csv_with_readers<RN: BufRead, RE: BufRead>(
    mut nodes_reader: RN,
    mut edges_reader: RE,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));

    let mut arena = NodeArena::new();
    let mut node_attrs = NodeAttrsBuilder::new();

    // 1. Stream nodes.csv into flat NodeArena (zero per-node String allocations)
    {
        let mut line_no = 0usize;
        let (col_dense_id, col_key, col_label, col_name, attr_cols) = if cfg.no_header {
            match cfg.id_mode {
                IdMode::DenseU32 => (Some(0usize), 1usize, Some(2usize), Some(3usize), Vec::new()),
                IdMode::Key => (None, 0usize, Some(1usize), Some(2usize), Vec::new()),
            }
        } else {
            let Some(mut headers) = read_csv_record(&mut nodes_reader, cfg.delimiter, &mut line_no)? else {
                return Err(io::Error::new(ErrorKind::InvalidData, "nodes.csv is empty"));
            };
            if let Some(first) = headers.first_mut() {
                *first = first.trim_start_matches('\u{FEFF}').to_string();
            }
            let (col_dense_id, col_key) = match cfg.id_mode {
                IdMode::DenseU32 => {
                    let cid = find_col(&headers, &["id", "node_id", "key", "node_key"]).ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidData, "nodes.csv missing required 'id'/'key' column")
                    })?;
                    let ckey = find_col(&headers, &["key", "node_key", "host", "domain"]).unwrap_or(cid);
                    (Some(cid), ckey)
                }
                IdMode::Key => {
                    let ckey = find_col(&headers, &["key", "id", "node_key"]).ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidData, "nodes.csv missing required 'key' column")
                    })?;
                    (None, ckey)
                }
            };
            let col_label = find_col(&headers, &["label", "type", "kind"]);
            let col_name = find_col(&headers, &["name", "display_name", "title"]);
            let attr_cols: Vec<(usize, String, bool)> = headers
                .iter()
                .enumerate()
                .filter(|&(i, _)| {
                    Some(i) != col_dense_id && Some(i) != Some(col_key) && Some(i) != col_label && Some(i) != col_name
                })
                .map(|(i, h)| {
                    let force_str = is_string_col(cfg, h);
                    (i, h.clone(), force_str)
                })
                .collect();
            (col_dense_id, col_key, col_label, col_name, attr_cols)
        };

        let mut is_first_row = cfg.no_header;
        while let Some(mut row) = read_csv_record(&mut nodes_reader, cfg.delimiter, &mut line_no)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: {e}")))?
        {
            if is_first_row {
                is_first_row = false;
                if let Some(first) = row.first_mut() {
                    *first = first.trim_start_matches('\u{FEFF}').to_string();
                }
            }
            if row.len() == 1 && row[0].trim().is_empty() {
                continue;
            }
            if let Some(cid) = col_dense_id {
                let id_raw = row.get(cid).map_or("", String::as_str).trim();
                let parsed_id: u32 = id_raw.parse().map_err(|e| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("nodes.csv:{line_no}: invalid dense u32 id '{id_raw}': {e}"),
                    )
                })?;
                let expected = u32::try_from(arena.len())
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "node count exceeds u32::MAX"))?;
                if parsed_id != expected {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "nodes.csv:{line_no}: dense-u32 node IDs must be sequential 0..N-1 (got {parsed_id}, expected {expected})"
                        ),
                    ));
                }
            }
            let key_raw = row.get(col_key).map_or("", String::as_str).trim();
            let key = if key_raw.is_empty()
                && let Some(cid) = col_dense_id
            {
                row.get(cid).map_or("", String::as_str).trim()
            } else {
                key_raw
            };
            if key.is_empty() {
                return Err(io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: empty key")));
            }
            let lbl_name = col_label
                .and_then(|c| row.get(c))
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or(cfg.default_label.as_str());
            let lid = resolve_or_add_label(&mut schema, lbl_name, infer)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: {e}")))?;
            let name = col_name.and_then(|c| row.get(c)).map_or("", String::as_str).trim();
            let node_id = if cfg.id_mode == IdMode::DenseU32 {
                arena
                    .insert_dense_unchecked(lid, key, name)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: {e}")))?
            } else {
                let Some(nid) = arena
                    .insert_if_absent(lid, key, name)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.csv:{line_no}: {e}")))?
                else {
                    if cfg.dedup_nodes {
                        continue;
                    }
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("nodes.csv:{line_no}: duplicate node '{lbl_name}:{key}'"),
                    ));
                };
                nid
            };

            for (col_idx, attr_name, force_str) in &attr_cols {
                if let Some(raw) = row.get(*col_idx) {
                    let v = raw.trim();
                    if !v.is_empty() {
                        let av = if *force_str { AttrValue::String(v.to_string()) } else { parse_attr_auto(v) };
                        if is_node_code_col(attr_name)
                            && let Some(code) = attr_to_node_code(&av)
                        {
                            arena.set_hot_code(node_id, code);
                        } else if is_node_score_col(attr_name)
                            && let Some(score) = attr_to_node_score(&av)
                        {
                            arena.set_hot_score(node_id, score);
                        }
                        node_attrs.push(node_id, attr_name, &av);
                    }
                }
            }
        }
    }

    // 2. Stream edges.csv
    let mut edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)> = Vec::new();
    let mut edge_ts: Vec<i64> = Vec::new();
    let mut edge_amt: Vec<f64> = Vec::new();
    let mut edge_attrs = EdgeAttrsBuilder::new();
    stream_csv_edges(
        &mut edges_reader,
        &mut arena,
        &mut schema,
        infer,
        cfg,
        false,
        &mut edges,
        &mut edge_ts,
        &mut edge_amt,
        &mut edge_attrs,
    )?;
    arena.drop_lookup_index();

    ensure_default_profile(&mut schema)?;
    Ok(arena.build_snapshot_with_hot_cols(
        schema,
        edges,
        (!edge_ts.is_empty()).then_some(edge_ts),
        (!edge_amt.is_empty()).then_some(edge_amt),
        node_attrs,
        edge_attrs,
        cfg.dataset.clone(),
    ))
}

/// Import a graph snapshot from an edge-list CSV alone (without a separate `nodes.csv`).
///
/// Nodes are auto-discovered from `src` and `dst` columns on first sight. References formatted as
/// `"Label:key"` (where `Label` exists in `schema`) adopt that label; bare keys use
/// `cfg.default_label`.
///
/// # Errors
///
/// Returns an I/O error if `edges_path` cannot be read or CSV records are invalid.
pub fn import_edges_only_csv(edges_path: &Path, schema: Option<Schema>, cfg: &CsvImportConfig) -> io::Result<Snapshot> {
    let file = File::open(edges_path)?;
    let reader = BufReader::with_capacity(1 << 18, file);
    import_edges_only_csv_reader(reader, schema, cfg)
}

/// Import a graph snapshot from an edge-list CSV stream from any [`BufRead`] (e.g. `stdin`).
///
/// # Errors
///
/// Returns an I/O error if reading the stream or parsing CSV records fails.
pub fn import_edges_only_csv_reader<R: BufRead>(
    mut edges_reader: R,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let mut arena = NodeArena::new();
    let mut edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)> = Vec::new();
    let mut edge_ts: Vec<i64> = Vec::new();
    let mut edge_amt: Vec<f64> = Vec::new();
    let mut edge_attrs = EdgeAttrsBuilder::new();

    stream_csv_edges(
        &mut edges_reader,
        &mut arena,
        &mut schema,
        infer,
        cfg,
        true,
        &mut edges,
        &mut edge_ts,
        &mut edge_amt,
        &mut edge_attrs,
    )?;
    arena.drop_lookup_index();

    ensure_default_profile(&mut schema)?;
    Ok(arena.build_snapshot_with_hot_cols(
        schema,
        edges,
        (!edge_ts.is_empty()).then_some(edge_ts),
        (!edge_amt.is_empty()).then_some(edge_amt),
        NodeAttrsBuilder::new(),
        edge_attrs,
        cfg.dataset.clone(),
    ))
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
fn stream_csv_edges<R: BufRead>(
    reader: &mut R,
    arena: &mut NodeArena,
    schema: &mut Schema,
    infer: bool,
    cfg: &CsvImportConfig,
    auto_create_nodes: bool,
    edges: &mut Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)>,
    edge_ts: &mut Vec<i64>,
    edge_amt: &mut Vec<f64>,
    edge_attrs: &mut EdgeAttrsBuilder,
) -> io::Result<()> {
    let mut line_no = 0usize;
    let (col_src, col_dst, col_type, col_weight, attr_cols) = if cfg.no_header {
        (0usize, 1usize, Some(2usize), Some(3usize), Vec::new())
    } else {
        let Some(mut headers) = read_csv_record(reader, cfg.delimiter, &mut line_no)? else {
            return Err(io::Error::new(ErrorKind::InvalidData, "edges.csv is empty"));
        };
        if let Some(first) = headers.first_mut() {
            *first = first.trim_start_matches('\u{FEFF}').to_string();
        }
        let col_src = find_col(&headers, &["src", "from", "source"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.csv missing required 'src' column"))?;
        let col_dst = find_col(&headers, &["dst", "to", "target"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.csv missing required 'dst' column"))?;
        let col_type = find_col(&headers, &["type", "edge_type", "rel", "relation"]);
        let col_weight = find_col(&headers, &["weight", "cost"]);
        let attr_cols: Vec<(usize, String, bool)> = headers
            .iter()
            .enumerate()
            .filter(|&(i, _)| {
                Some(i) != Some(col_src) && Some(i) != Some(col_dst) && Some(i) != col_type && Some(i) != col_weight
            })
            .map(|(i, h)| {
                let force_str = is_string_col(cfg, h);
                (i, h.clone(), force_str)
            })
            .collect();
        (col_src, col_dst, col_type, col_weight, attr_cols)
    };

    let mut is_first_row = cfg.no_header;
    while let Some(mut row) = read_csv_record(reader, cfg.delimiter, &mut line_no)
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
    {
        if is_first_row {
            is_first_row = false;
            if let Some(first) = row.first_mut() {
                *first = first.trim_start_matches('\u{FEFF}').to_string();
            }
        }
        if row.len() == 1 && row[0].trim().is_empty() {
            continue;
        }
        let src_raw = row.get(col_src).map_or("", String::as_str).trim();
        let dst_raw = row.get(col_dst).map_or("", String::as_str).trim();
        let (u, v) = if cfg.id_mode == IdMode::DenseU32 {
            let u: NodeId = src_raw.parse().map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: invalid dense u32 src '{src_raw}': {e}"),
                )
            })?;
            let v: NodeId = dst_raw.parse().map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: invalid dense u32 dst '{dst_raw}': {e}"),
                )
            })?;
            if auto_create_nodes {
                let need = (u.max(v) as usize).saturating_add(1);
                if need > arena.len() {
                    let def_lid = resolve_or_add_label(schema, &cfg.default_label, infer)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?;
                    while arena.len() < need {
                        let k = arena.len().to_string();
                        arena.insert_dense_unchecked(def_lid, &k, "")?;
                    }
                }
            } else if (u as usize) >= arena.len() || (v as usize) >= arena.len() {
                if cfg.skip_dangling {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: dense edge ({u}, {v}) out of bounds for node_count={}", arena.len()),
                ));
            }
            (u, v)
        } else {
            let u = if auto_create_nodes {
                arena
                    .resolve_or_insert(src_raw, schema, infer, &cfg.default_label)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
            } else if let Some(id) = arena.resolve(src_raw, schema) {
                id
            } else if cfg.skip_dangling {
                continue;
            } else {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: unknown source node '{src_raw}'"),
                ));
            };
            let v = if auto_create_nodes {
                arena
                    .resolve_or_insert(dst_raw, schema, infer, &cfg.default_label)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
            } else if let Some(id) = arena.resolve(dst_raw, schema) {
                id
            } else if cfg.skip_dangling {
                continue;
            } else {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: unknown target node '{dst_raw}'"),
                ));
            };
            (u, v)
        };
        if u == v {
            continue;
        }
        let et_name = col_type
            .and_then(|c| row.get(c))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or(cfg.default_edge_type.as_str());
        let et_id = resolve_or_add_edge_type(schema, et_name, infer, cfg.default_weight)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?;
        let weight = match col_weight.and_then(|c| row.get(c)).map(|s| s.trim()) {
            Some(s) if !s.is_empty() => {
                let w: f32 = s.parse().map_err(|e| {
                    io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: invalid weight '{s}': {e}"))
                })?;
                if !w.is_finite() || w <= 0.0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.csv:{line_no}: weight must be finite and > 0.0, got {w}"),
                    ));
                }
                Some(w)
            }
            _ => None,
        };
        edges.push((u, v, et_id, weight));
        let mut row_ts = MISSING_TIMESTAMP;
        let mut row_amt = MISSING_AMOUNT;

        for (col_idx, attr_name, force_str) in &attr_cols {
            if let Some(raw) = row.get(*col_idx) {
                let val = raw.trim();
                if !val.is_empty() {
                    let av = if *force_str { AttrValue::String(val.to_string()) } else { parse_attr_auto(val) };
                    if is_timestamp_col(attr_name)
                        && let Some(ts) = attr_to_timestamp(&av)
                    {
                        row_ts = ts;
                    } else if is_amount_col(attr_name)
                        && let Some(amt) = attr_to_amount(&av)
                    {
                        row_amt = amt;
                    }
                    edge_attrs.push(u, v, et_id, attr_name, &av);
                }
            }
        }
        if row_ts != MISSING_TIMESTAMP {
            if edge_ts.len() + 1 < edges.len() {
                edge_ts.resize(edges.len() - 1, MISSING_TIMESTAMP);
            }
            edge_ts.push(row_ts);
        } else if !edge_ts.is_empty() {
            edge_ts.push(MISSING_TIMESTAMP);
        }
        if row_amt.is_finite() {
            if edge_amt.len() + 1 < edges.len() {
                edge_amt.resize(edges.len() - 1, MISSING_AMOUNT);
            }
            edge_amt.push(row_amt);
        } else if !edge_amt.is_empty() {
            edge_amt.push(MISSING_AMOUNT);
        }
    }
    Ok(())
}

/// Import a graph snapshot from JSON Lines (`nodes.jsonl` and `edges.jsonl`).
///
/// # Errors
///
/// Returns an I/O error if files cannot be opened or JSONL records violate schema/format rules.
pub fn import_jsonl(
    nodes_path: &Path,
    edges_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let file = File::open(edges_path)?;
    let reader = BufReader::with_capacity(1 << 18, file);
    import_jsonl_with_edges_reader(nodes_path, reader, schema, cfg)
}

/// Import a graph snapshot from `nodes.jsonl` on disk and an edge JSONL stream from any [`BufRead`]
/// (e.g. `stdin`).
///
/// # Errors
///
/// Returns an I/O error if reading inputs or parsing JSONL records fails.
pub fn import_jsonl_with_edges_reader<R: BufRead>(
    nodes_path: &Path,
    edges_reader: R,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let file = File::open(nodes_path)?;
    let nodes_reader = BufReader::with_capacity(1 << 18, file);
    import_jsonl_with_readers(nodes_reader, edges_reader, schema, cfg)
}

/// Import a graph snapshot from any node JSONL [`BufRead`] stream and edge JSONL [`BufRead`] stream.
///
/// # Errors
///
/// Returns an I/O error if reading streams, parsing JSONL objects, or resolving nodes fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn import_jsonl_with_readers<RN: BufRead, RE: BufRead>(
    nodes_reader: RN,
    edges_reader: RE,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));

    let mut arena = NodeArena::new();
    let mut node_attrs = NodeAttrsBuilder::new();

    // 1. Stream nodes.jsonl into flat NodeArena
    {
        for (idx, line_res) in nodes_reader.lines().enumerate() {
            let line_no = idx + 1;
            let raw = line_res?;
            let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj = parse_json_object(trimmed)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?;
            if cfg.id_mode == IdMode::DenseU32 {
                let id_str = obj.get_key("id").or_else(|| obj.get_key("key")).ok_or_else(|| {
                    io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: missing 'id'"))
                })?;
                let parsed_id: u32 = id_str.trim().parse().map_err(|e| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("nodes.jsonl:{line_no}: invalid dense u32 id '{id_str}': {e}"),
                    )
                })?;
                let expected = u32::try_from(arena.len())
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "node count exceeds u32::MAX"))?;
                if parsed_id != expected {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "nodes.jsonl:{line_no}: dense-u32 node IDs must be sequential 0..N-1 (got {parsed_id}, expected {expected})"
                        ),
                    ));
                }
            }
            let key = obj.get_key("key").or_else(|| obj.get_key("id")).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: missing or empty 'key'"))
            })?;
            let lbl_name = obj.get_str("label").unwrap_or(cfg.default_label.as_str());
            let lid = resolve_or_add_label(&mut schema, lbl_name, infer)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?;
            let name = obj.get_str("name").unwrap_or("");
            let node_id = if cfg.id_mode == IdMode::DenseU32 {
                arena
                    .insert_dense_unchecked(lid, &key, name)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?
            } else {
                let Some(nid) = arena
                    .insert_if_absent(lid, &key, name)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("nodes.jsonl:{line_no}: {e}")))?
                else {
                    if cfg.dedup_nodes {
                        continue;
                    }
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("nodes.jsonl:{line_no}: duplicate node '{lbl_name}:{key}'"),
                    ));
                };
                nid
            };

            for (k, v) in &obj.fields {
                if matches!(k.as_str(), "key" | "id" | "label" | "name") {
                    continue;
                }
                match v {
                    JsonVal::Attr(av) => {
                        let av = coerce_attr_if_string(cfg, k, av);
                        if is_node_code_col(k)
                            && let Some(code) = attr_to_node_code(&av)
                        {
                            arena.set_hot_code(node_id, code);
                        } else if is_node_score_col(k)
                            && let Some(score) = attr_to_node_score(&av)
                        {
                            arena.set_hot_score(node_id, score);
                        }
                        node_attrs.push(node_id, k, &av);
                    }
                    JsonVal::Obj(nested) if k == "attrs" || k == "properties" => {
                        for (ak, av) in nested {
                            let av = coerce_attr_if_string(cfg, ak, av);
                            if is_node_code_col(ak)
                                && let Some(code) = attr_to_node_code(&av)
                            {
                                arena.set_hot_code(node_id, code);
                            } else if is_node_score_col(ak)
                                && let Some(score) = attr_to_node_score(&av)
                            {
                                arena.set_hot_score(node_id, score);
                            }
                            node_attrs.push(node_id, ak, &av);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    // 2. Stream edges.jsonl
    let mut edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)> = Vec::new();
    let mut edge_ts: Vec<i64> = Vec::new();
    let mut edge_amt: Vec<f64> = Vec::new();
    let mut edge_attrs = EdgeAttrsBuilder::new();
    stream_jsonl_edges(
        edges_reader,
        &mut arena,
        &mut schema,
        infer,
        cfg,
        false,
        &mut edges,
        &mut edge_ts,
        &mut edge_amt,
        &mut edge_attrs,
    )?;
    arena.drop_lookup_index();

    ensure_default_profile(&mut schema)?;
    Ok(arena.build_snapshot_with_hot_cols(
        schema,
        edges,
        (!edge_ts.is_empty()).then_some(edge_ts),
        (!edge_amt.is_empty()).then_some(edge_amt),
        node_attrs,
        edge_attrs,
        cfg.dataset.clone(),
    ))
}

/// Import a graph snapshot from an edge-list JSONL file alone (without a separate `nodes.jsonl`).
///
/// # Errors
///
/// Returns an I/O error if `edges_path` cannot be opened or JSONL records are invalid.
pub fn import_edges_only_jsonl(
    edges_path: &Path,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let file = File::open(edges_path)?;
    let reader = BufReader::with_capacity(1 << 18, file);
    import_edges_only_jsonl_reader(reader, schema, cfg)
}

/// Import a graph snapshot from an edge-list JSONL stream from any [`BufRead`] (e.g. `stdin`).
///
/// # Errors
///
/// Returns an I/O error if reading the stream or parsing JSONL records fails.
pub fn import_edges_only_jsonl_reader<R: BufRead>(
    edges_reader: R,
    schema: Option<Schema>,
    cfg: &CsvImportConfig,
) -> io::Result<Snapshot> {
    let infer = schema.is_none();
    let mut schema = schema.unwrap_or_else(|| Schema::new(0.5));
    let mut arena = NodeArena::new();
    let mut edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)> = Vec::new();
    let mut edge_ts: Vec<i64> = Vec::new();
    let mut edge_amt: Vec<f64> = Vec::new();
    let mut edge_attrs = EdgeAttrsBuilder::new();

    stream_jsonl_edges(
        edges_reader,
        &mut arena,
        &mut schema,
        infer,
        cfg,
        true,
        &mut edges,
        &mut edge_ts,
        &mut edge_amt,
        &mut edge_attrs,
    )?;
    arena.drop_lookup_index();

    ensure_default_profile(&mut schema)?;
    Ok(arena.build_snapshot_with_hot_cols(
        schema,
        edges,
        (!edge_ts.is_empty()).then_some(edge_ts),
        (!edge_amt.is_empty()).then_some(edge_amt),
        NodeAttrsBuilder::new(),
        edge_attrs,
        cfg.dataset.clone(),
    ))
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
#[expect(
    clippy::too_many_arguments,
    reason = "explicit algorithmic/construction parameters avoid wrapper structs on hot paths"
)]
fn stream_jsonl_edges<R: BufRead>(
    reader: R,
    arena: &mut NodeArena,
    schema: &mut Schema,
    infer: bool,
    cfg: &CsvImportConfig,
    auto_create_nodes: bool,
    edges: &mut Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)>,
    edge_ts: &mut Vec<i64>,
    edge_amt: &mut Vec<f64>,
    edge_attrs: &mut EdgeAttrsBuilder,
) -> io::Result<()> {
    for (idx, line_res) in reader.lines().enumerate() {
        let line_no = idx + 1;
        let raw = line_res?;
        let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let obj = parse_json_object(trimmed)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
        let src_raw =
            obj.get_key("src").or_else(|| obj.get_key("from")).or_else(|| obj.get_key("source")).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'src'"))
            })?;
        let dst_raw =
            obj.get_key("dst").or_else(|| obj.get_key("to")).or_else(|| obj.get_key("target")).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'dst'"))
            })?;
        let (u, v) = if cfg.id_mode == IdMode::DenseU32 {
            let u: NodeId = src_raw.trim().parse().map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: invalid dense u32 src '{src_raw}': {e}"),
                )
            })?;
            let v: NodeId = dst_raw.trim().parse().map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: invalid dense u32 dst '{dst_raw}': {e}"),
                )
            })?;
            if auto_create_nodes {
                let need =
                    (u.max(v) as usize).checked_add(1).filter(|&n| n < NodeId::MAX as usize).ok_or_else(|| {
                        io::Error::new(
                            ErrorKind::InvalidData,
                            format!("edges.jsonl:{line_no}: dense node_count exceeds u32::MAX - 1"),
                        )
                    })?;
                if need > arena.len() {
                    let def_lid = resolve_or_add_label(schema, &cfg.default_label, infer)
                        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
                    while arena.len() < need {
                        let k = arena.len().to_string();
                        arena.insert_dense_unchecked(def_lid, &k, "")?;
                    }
                }
            } else if (u as usize) >= arena.len() || (v as usize) >= arena.len() {
                if cfg.skip_dangling {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!(
                        "edges.jsonl:{line_no}: dense edge ({u}, {v}) out of bounds for node_count={}",
                        arena.len()
                    ),
                ));
            }
            (u, v)
        } else {
            let u = if auto_create_nodes {
                arena
                    .resolve_or_insert(&src_raw, schema, infer, &cfg.default_label)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?
            } else if let Some(id) = arena.resolve(&src_raw, schema) {
                id
            } else if cfg.skip_dangling {
                continue;
            } else {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: unknown source '{src_raw}'"),
                ));
            };
            let v = if auto_create_nodes {
                arena
                    .resolve_or_insert(&dst_raw, schema, infer, &cfg.default_label)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?
            } else if let Some(id) = arena.resolve(&dst_raw, schema) {
                id
            } else if cfg.skip_dangling {
                continue;
            } else {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: unknown target '{dst_raw}'"),
                ));
            };
            (u, v)
        };
        if u == v {
            continue;
        }
        let et_name =
            obj.get_str("type").or_else(|| obj.get_str("edge_type")).unwrap_or(cfg.default_edge_type.as_str());
        let et_id = resolve_or_add_edge_type(schema, et_name, infer, cfg.default_weight)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
        let weight = match obj.get_f64("weight").or_else(|| obj.get_f64("cost")) {
            Some(w) => {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "RGRAPH01 stores edge weights as IEEE-754 f32 with finiteness/positivity check"
                )]
                let w32 = w as f32;
                if !w.is_finite() || w <= 0.0 || !w32.is_finite() || w32 <= 0.0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("edges.jsonl:{line_no}: weight must be finite f32 > 0.0, got {w}"),
                    ));
                }
                Some(w32)
            }
            None => None,
        };
        edges.push((u, v, et_id, weight));
        let mut row_ts = MISSING_TIMESTAMP;
        let mut row_amt = MISSING_AMOUNT;

        for (k, val) in &obj.fields {
            if matches!(
                k.as_str(),
                "src" | "from" | "source" | "dst" | "to" | "target" | "type" | "edge_type" | "weight" | "cost"
            ) {
                continue;
            }
            match val {
                JsonVal::Attr(av) => {
                    let av = coerce_attr_if_string(cfg, k, av);
                    if is_timestamp_col(k)
                        && let Some(ts) = attr_to_timestamp(&av)
                    {
                        row_ts = ts;
                    } else if is_amount_col(k)
                        && let Some(amt) = attr_to_amount(&av)
                    {
                        row_amt = amt;
                    }
                    edge_attrs.push(u, v, et_id, k, &av);
                }
                JsonVal::Obj(nested) if k == "attrs" || k == "properties" => {
                    for (ak, av) in nested {
                        let av = coerce_attr_if_string(cfg, ak, av);
                        if is_timestamp_col(ak)
                            && let Some(ts) = attr_to_timestamp(&av)
                        {
                            row_ts = ts;
                        } else if is_amount_col(ak)
                            && let Some(amt) = attr_to_amount(&av)
                        {
                            row_amt = amt;
                        }
                        edge_attrs.push(u, v, et_id, ak, &av);
                    }
                }
                _ => {}
            }
        }
        if row_ts != MISSING_TIMESTAMP {
            if edge_ts.len() + 1 < edges.len() {
                edge_ts.resize(edges.len() - 1, MISSING_TIMESTAMP);
            }
            edge_ts.push(row_ts);
        } else if !edge_ts.is_empty() {
            edge_ts.push(MISSING_TIMESTAMP);
        }
        if row_amt.is_finite() {
            if edge_amt.len() + 1 < edges.len() {
                edge_amt.resize(edges.len() - 1, MISSING_AMOUNT);
            }
            edge_amt.push(row_amt);
        } else if !edge_amt.is_empty() {
            edge_amt.push(MISSING_AMOUNT);
        }
    }
    Ok(())
}

/// Parsed edge list and edge-attribute builder returned by [`import_edges_for_refresh`].
pub type RefreshEdges = (Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)>, EdgeAttrsBuilder);

/// Load replacement edges for a subset of edge types (`refresh_mask`) against an existing
/// [`Snapshot`] without rebuilding node lookup tables or touching unrelated edge types.
///
/// # Errors
///
/// Returns an I/O error if reading `edges_path`, parsing records, or resolving node references fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn import_edges_for_refresh(
    base: &Snapshot,
    edges_path: &Path,
    is_jsonl: bool,
    refresh_mask: u64,
    cfg: &CsvImportConfig,
) -> io::Result<RefreshEdges> {
    let mut new_edges = Vec::new();
    let mut edge_attrs = base.edge_attrs.builder_without(refresh_mask);

    if is_jsonl {
        let file = File::open(edges_path)?;
        let reader = BufReader::with_capacity(1 << 18, file);
        for (idx, line_res) in reader.lines().enumerate() {
            let line_no = idx + 1;
            let raw = line_res?;
            let line = if line_no == 1 { raw.trim_start_matches('\u{FEFF}') } else { raw.as_str() };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj = parse_json_object(trimmed)
                .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: {e}")))?;
            let et_name =
                obj.get_str("type").or_else(|| obj.get_str("edge_type")).unwrap_or(cfg.default_edge_type.as_str());
            let et_id = base.schema.edge_type_by_name(et_name).ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: edge type '{et_name}' not in snapshot schema"),
                )
            })?;
            if (refresh_mask & (1u64 << et_id)) == 0 {
                continue;
            }
            let src_raw =
                obj.get_key("src").or_else(|| obj.get_key("from")).or_else(|| obj.get_key("source")).ok_or_else(
                    || io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'src'")),
                )?;
            let dst_raw =
                obj.get_key("dst").or_else(|| obj.get_key("to")).or_else(|| obj.get_key("target")).ok_or_else(
                    || io::Error::new(ErrorKind::InvalidData, format!("edges.jsonl:{line_no}: missing 'dst'")),
                )?;
            let Some(u) = base.resolve_ref(&src_raw) else {
                if cfg.skip_dangling {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: unknown source '{src_raw}'"),
                ));
            };
            let Some(v) = base.resolve_ref(&dst_raw) else {
                if cfg.skip_dangling {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.jsonl:{line_no}: unknown target '{dst_raw}'"),
                ));
            };
            if u == v {
                continue;
            }
            let weight = match obj.get_f64("weight").or_else(|| obj.get_f64("cost")) {
                Some(w) => {
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "RGRAPH01 stores edge weights as IEEE-754 f32 with finiteness/positivity check"
                    )]
                    let w32 = w as f32;
                    if !w.is_finite() || w <= 0.0 || !w32.is_finite() || w32 <= 0.0 {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("edges.jsonl:{line_no}: invalid weight {w}"),
                        ));
                    }
                    Some(w32)
                }
                None => None,
            };
            new_edges.push((u, v, et_id, weight));
            for (k, val) in &obj.fields {
                if matches!(
                    k.as_str(),
                    "src" | "from" | "source" | "dst" | "to" | "target" | "type" | "edge_type" | "weight" | "cost"
                ) {
                    continue;
                }
                match val {
                    JsonVal::Attr(av) => {
                        let av = coerce_attr_if_string(cfg, k, av);
                        edge_attrs.push(u, v, et_id, k, &av);
                    }
                    JsonVal::Obj(nested) if k == "attrs" || k == "properties" => {
                        for (ak, av) in nested {
                            let av = coerce_attr_if_string(cfg, ak, av);
                            edge_attrs.push(u, v, et_id, ak, &av);
                        }
                    }
                    _ => {}
                }
            }
        }
    } else {
        let file = File::open(edges_path)?;
        let mut reader = BufReader::with_capacity(1 << 18, file);
        let mut line_no = 0usize;
        let Some(mut headers) = read_csv_record(&mut reader, cfg.delimiter, &mut line_no)? else {
            return Err(io::Error::new(ErrorKind::InvalidData, "edges.csv is empty"));
        };
        if let Some(first) = headers.first_mut() {
            *first = first.trim_start_matches('\u{FEFF}').to_string();
        }
        let col_src = find_col(&headers, &["src", "from", "source"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.csv missing required 'src' column"))?;
        let col_dst = find_col(&headers, &["dst", "to", "target"])
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "edges.csv missing required 'dst' column"))?;
        let col_type = find_col(&headers, &["type", "edge_type", "rel", "relation"]);
        let col_weight = find_col(&headers, &["weight", "cost"]);
        let attr_cols: Vec<(usize, String, bool)> = headers
            .iter()
            .enumerate()
            .filter(|&(i, _)| {
                Some(i) != Some(col_src) && Some(i) != Some(col_dst) && Some(i) != col_type && Some(i) != col_weight
            })
            .map(|(i, h)| {
                let force_str = is_string_col(cfg, h);
                (i, h.clone(), force_str)
            })
            .collect();

        while let Some(row) = read_csv_record(&mut reader, cfg.delimiter, &mut line_no)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("edges.csv:{line_no}: {e}")))?
        {
            if row.len() == 1 && row[0].trim().is_empty() {
                continue;
            }
            let et_name = col_type
                .and_then(|c| row.get(c))
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or(cfg.default_edge_type.as_str());
            let et_id = base.schema.edge_type_by_name(et_name).ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: edge type '{et_name}' not in snapshot schema"),
                )
            })?;
            if (refresh_mask & (1u64 << et_id)) == 0 {
                continue;
            }
            let src_raw = row.get(col_src).map_or("", String::as_str).trim();
            let dst_raw = row.get(col_dst).map_or("", String::as_str).trim();
            let Some(u) = base.resolve_ref(src_raw) else {
                if cfg.skip_dangling {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: unknown source '{src_raw}'"),
                ));
            };
            let Some(v) = base.resolve_ref(dst_raw) else {
                if cfg.skip_dangling {
                    continue;
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edges.csv:{line_no}: unknown target '{dst_raw}'"),
                ));
            };
            if u == v {
                continue;
            }
            let weight = match col_weight.and_then(|c| row.get(c)).map(|s| s.trim()) {
                Some(s) if !s.is_empty() => {
                    let w: f32 = s.parse().map_err(|e| {
                        io::Error::new(
                            ErrorKind::InvalidData,
                            format!("edges.csv:{line_no}: invalid weight '{s}': {e}"),
                        )
                    })?;
                    if !w.is_finite() || w <= 0.0 {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("edges.csv:{line_no}: weight must be finite > 0.0, got {w}"),
                        ));
                    }
                    Some(w)
                }
                _ => None,
            };
            new_edges.push((u, v, et_id, weight));
            for (col_idx, attr_name, force_str) in &attr_cols {
                if let Some(raw) = row.get(*col_idx) {
                    let val = raw.trim();
                    if !val.is_empty() {
                        let av = if *force_str { AttrValue::String(val.to_string()) } else { parse_attr_auto(val) };
                        edge_attrs.push(u, v, et_id, attr_name, &av);
                    }
                }
            }
        }
    }

    Ok((new_edges, edge_attrs))
}

/// Parameters for the built-in deterministic synthetic graph generator.
#[derive(Debug, Clone)]
pub struct SynthConfig {
    pub node_count: usize,
    pub avg_degree: f64,
    pub hub_count: usize,
    pub seed: u64,
    pub include_attrs: bool,
    pub dataset: String,
    pub schema: Option<Schema>,
}

impl Default for SynthConfig {
    fn default() -> Self {
        Self {
            node_count: 10_000,
            avg_degree: 6.0,
            hub_count: 8,
            seed: 42,
            include_attrs: true,
            dataset: "synthetic".to_string(),
            schema: None,
        }
    }
}

/// Build the default multi-label, multi-edge-type schema used by [`generate_synthetic`].
#[must_use]
pub fn default_synthetic_schema() -> Schema {
    let mut s = Schema::new(0.5);
    let _ = s.add_label("Person", false);
    let _ = s.add_label("Organization", true);
    let _ = s.add_label("Account", false);
    let _ = s.add_label("Address", false);
    let _ = s.add_label("Device", false);

    let e_knows = s.add_edge_type("KNOWS", 1.0, false).unwrap_or(0);
    let e_owns = s.add_edge_type("OWNS", 1.5, true).unwrap_or(1);
    let e_works = s.add_edge_type("WORKS_AT", 2.5, true).unwrap_or(2);
    let e_transfer = s.add_edge_type_with_reverse("TRANSFERS_TO", 2.0, true, Some(3.5)).unwrap_or(3);
    let e_account = s.add_edge_type("HAS_ACCOUNT", 1.2, true).unwrap_or(4);
    let e_addr = s.add_edge_type("REGISTERED_AT", 4.0, true).unwrap_or(5);
    let e_dev = s.add_edge_type("USES_DEVICE", 3.0, true).unwrap_or(6);

    let mut default_limits = BTreeMap::new();
    default_limits.insert(e_addr, 50);
    default_limits.insert(e_dev, 10);

    let _ = s.add_profile(Profile {
        name: "default".into(),
        allowed_types: s.all_edge_types_mask(),
        direction: Direction::Undirected,
        hub_threshold: 500,
        max_hops: 7,
        default_cost_cap: 18.0,
        exempt_endpoints: true,
        mass_limits: default_limits,
    });
    let _ = s.add_profile(Profile {
        name: "cashflow".into(),
        allowed_types: (1u64 << e_transfer) | (1u64 << e_account),
        direction: Direction::Outgoing,
        hub_threshold: 1_000,
        max_hops: 6,
        default_cost_cap: 20.0,
        exempt_endpoints: true,
        mass_limits: BTreeMap::new(),
    });
    let _ = s.add_profile(Profile {
        name: "corporate".into(),
        allowed_types: (1u64 << e_knows) | (1u64 << e_owns) | (1u64 << e_works),
        direction: Direction::Schema,
        hub_threshold: 500,
        max_hops: 5,
        default_cost_cap: 15.0,
        exempt_endpoints: true,
        mass_limits: BTreeMap::new(),
    });
    s
}

/// Generate a realistic deterministic heterogeneous graph snapshot for testing & benchmarking.
#[must_use]
#[expect(
    clippy::cast_possible_truncation,
    reason = "synthetic generator bounds node/edge/label counts to NodeId/EdgeTypeId/LabelId ranges"
)]
#[expect(
    clippy::cast_precision_loss,
    reason = "synthetic generator degree target and risk-score sampling tolerates f64 rounding"
)]
pub fn generate_synthetic(cfg: &SynthConfig) -> Snapshot {
    let mut schema = cfg.schema.clone().unwrap_or_else(default_synthetic_schema);
    if schema.edge_types.is_empty() {
        let _ = schema.add_edge_type("LINK", 1.0, false);
    }
    let _ = ensure_default_profile(&mut schema);

    let n = cfg.node_count.max(2);
    let label_count = schema.labels.len().max(1);
    let et_count = schema.edge_types.len();
    let avg_deg =
        if cfg.avg_degree.is_finite() && cfg.avg_degree > 0.0 { cfg.avg_degree.min((n as f64) * 2.0) } else { 2.0 };
    let mut rng = SplitMix64::new(cfg.seed);

    let mut keys = Vec::with_capacity(n);
    let mut names = Vec::with_capacity(n);
    let mut labels = Vec::with_capacity(n);
    let mut node_attrs = NodeAttrsBuilder::new();
    let regions = ["US-EAST", "US-WEST", "EU-CENTRAL", "AP-SOUTH", "UK-LON"];

    for i in 0..n {
        let lid = if schema.labels.is_empty() { 0u8 } else { ((i % label_count) + 1) as LabelId };
        let lname = schema.label_name(lid);
        keys.push(format!("{}-{i:07}", lname.to_ascii_lowercase()));
        names.push(format!("{lname} #{i}"));
        labels.push(lid);
        if cfg.include_attrs {
            let region = regions[(rng.next_u64() as usize) % regions.len()];
            node_attrs.push(i as NodeId, "region", &AttrValue::String(region.into()));
            let risk = ((rng.next_u64() % 100) as f64) / 100.0;
            node_attrs.push(i as NodeId, "risk_score", &AttrValue::Float(risk));
        }
    }

    let max_reasonable = n.saturating_mul(1000).max(n);
    #[expect(clippy::cast_sign_loss, reason = "value is clamped to >= 1.0 before cast")]
    let target_edges = (((n as f64 * avg_deg) / 2.0).round().max(1.0) as usize).min(max_reasonable);
    let mut edges: Vec<(NodeId, NodeId, EdgeTypeId, Option<f32>)> = Vec::with_capacity(target_edges);
    let mut edge_attrs = EdgeAttrsBuilder::new();
    let cluster_size = 64usize.min(n).max(2);

    // 1. Backbone ring/tree to ensure broad connectivity.
    for i in 1..n {
        let parent = if i < 4 {
            i - 1
        } else {
            let back = (rng.next_u64() as usize) % i.min(cluster_size);
            i - 1 - back
        };
        let et = (rng.next_u64() as usize % et_count) as EdgeTypeId;
        edges.push((parent as NodeId, i as NodeId, et, None));
    }

    // 2. Local community edges + long-range small-world shortcuts + hub attachments.
    let hubs = cfg.hub_count.min(n / 10);
    while edges.len() < target_edges {
        let r = rng.next_u64() % 100;
        let (u, v) = if hubs > 0 && r < 10 {
            let hub = (rng.next_u64() as usize) % hubs;
            let other = (rng.next_u64() as usize) % n;
            (other as NodeId, hub as NodeId)
        } else if r < 70 {
            let u = (rng.next_u64() as usize) % n;
            let base = (u / cluster_size) * cluster_size;
            let span = (n - base).min(cluster_size);
            let v = base + ((rng.next_u64() as usize) % span);
            (u as NodeId, v as NodeId)
        } else {
            let u = (rng.next_u64() as usize) % n;
            let v = (rng.next_u64() as usize) % n;
            (u as NodeId, v as NodeId)
        };
        if u == v {
            continue;
        }
        let et = (rng.next_u64() as usize % et_count) as EdgeTypeId;
        edges.push((u, v, et, None));
        if cfg.include_attrs && edges.len().trailing_zeros() >= 2 {
            let amount = ((rng.next_u64() % 50_000) + 100).cast_signed();
            edge_attrs.push(u, v, et, "amount", &AttrValue::Int(amount));
        }
    }

    let edge_count = edges.len() as u64;
    let graph = build_csr(&schema, n, labels, &edges, None);
    let provenance = Provenance {
        node_count: n as u32,
        edge_count,
        created_at: Provenance::now_unix(),
        dataset: cfg.dataset.clone(),
    };
    Snapshot::from_parts(schema, provenance, graph, node_attrs.finish(), edge_attrs.finish(), &keys, &names)
}

struct SplitMix64(u64);

impl SplitMix64 {
    const fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

pub(crate) fn find_col(headers: &[String], aliases: &[&str]) -> Option<usize> {
    headers.iter().position(|h| aliases.iter().any(|a| h.trim().eq_ignore_ascii_case(a)))
}

/// Look up `name` in `schema`, or add it when `infer` is `true`.
///
/// # Errors
///
/// Returns `io::ErrorKind::InvalidData` if the label is undefined and `infer` is `false`, or adding fails.
pub fn resolve_or_add_label(schema: &mut Schema, name: &str, infer: bool) -> io::Result<LabelId> {
    if let Some(id) = schema.label_by_name(name) {
        return Ok(id);
    }
    if infer {
        schema.add_label(name, false)
    } else {
        Err(io::Error::new(ErrorKind::InvalidData, format!("label '{name}' is not defined in schema")))
    }
}

/// Look up edge type `name` in `schema`, or add it with `default_weight` when `infer` is `true`.
///
/// # Errors
///
/// Returns `io::ErrorKind::InvalidData` if the edge type is undefined and `infer` is `false`, or adding fails.
pub fn resolve_or_add_edge_type(
    schema: &mut Schema,
    name: &str,
    infer: bool,
    default_weight: f64,
) -> io::Result<EdgeTypeId> {
    if let Some(id) = schema.edge_type_by_name(name) {
        return Ok(id);
    }
    if infer {
        schema.add_edge_type(name, default_weight, false)
    } else {
        Err(io::Error::new(ErrorKind::InvalidData, format!("edge type '{name}' is not defined in schema")))
    }
}

/// Ensure `schema` contains at least one default profile.
///
/// # Errors
///
/// Returns an I/O error if registering the default profile fails.
pub fn ensure_default_profile(schema: &mut Schema) -> io::Result<()> {
    if schema.profiles.is_empty() {
        let p = schema.default_profile();
        schema.add_profile(p)?;
    }
    Ok(())
}

/// Read one complete RFC-4180 CSV record, automatically joining multiline double-quoted fields.
///
/// Tracks `at_field_start` so literal `"` characters inside unquoted fields (e.g. `15" Valve` in
/// real-world open CSV/TSV exports) do not falsely enter quote mode.
pub(crate) fn read_csv_record<R: BufRead>(
    reader: &mut R,
    delim: u8,
    line_no: &mut usize,
) -> io::Result<Option<Vec<String>>> {
    let mut record = String::new();
    let mut chunk = String::new();
    let mut in_quotes = false;
    let mut at_field_start = true;

    loop {
        chunk.clear();
        let read = reader.read_line(&mut chunk)?;
        if read == 0 {
            if record.is_empty() {
                return Ok(None);
            }
            if in_quotes {
                return Err(io::Error::new(ErrorKind::InvalidData, "unterminated multiline quoted CSV field"));
            }
            break;
        }
        *line_no += 1;
        let slice = if *line_no == 1 && record.is_empty() {
            chunk.strip_prefix('\u{FEFF}').unwrap_or(chunk.as_str())
        } else {
            chunk.as_str()
        };
        let bytes = slice.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            if in_quotes {
                if b == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        i += 2;
                        continue;
                    }
                    in_quotes = false;
                    at_field_start = false;
                }
            } else if b == b'"' && at_field_start {
                in_quotes = true;
                at_field_start = false;
            } else if b == delim {
                at_field_start = true;
            } else if b != b'\r' && b != b'\n' {
                at_field_start = false;
            }
            i += 1;
        }
        record.push_str(slice);
        if !in_quotes {
            break;
        }
    }

    let trimmed = record.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty() {
        return Ok(Some(vec![String::new()]));
    }
    parse_csv_record(trimmed, delim).map(Some)
}

/// RFC-4180 CSV record parser supporting double-quoted fields (including newlines) and `""`.
fn parse_csv_record(line: &str, delim: u8) -> io::Result<Vec<String>> {
    let bytes = line.as_bytes();
    let mut fields = Vec::new();
    let mut i = 0usize;
    let mut field = String::new();
    let mut expect_field = true;

    while expect_field {
        field.clear();
        if i < bytes.len() && bytes[i] == b'"' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        field.push('"');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else if let Some(ch) = line[i..].chars().next() {
                    field.push(ch);
                    i += ch.len_utf8();
                } else {
                    break;
                }
            }
            if !closed {
                return Err(io::Error::new(ErrorKind::InvalidData, "unterminated quoted CSV field"));
            }
            if delim != b' ' {
                while i < bytes.len() && bytes[i] == b' ' {
                    i += 1;
                }
            }
            if i < bytes.len() {
                if bytes[i] == delim {
                    i += 1;
                    expect_field = true;
                } else {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "unexpected character after closing quote in CSV",
                    ));
                }
            } else {
                expect_field = false;
            }
        } else {
            let start = i;
            while i < bytes.len() && bytes[i] != delim {
                i += 1;
            }
            field.push_str(&line[start..i]);
            if i < bytes.len() && bytes[i] == delim {
                i += 1;
                expect_field = true;
            } else {
                expect_field = false;
            }
        }
        fields.push(field.clone());
    }
    Ok(fields)
}

// --- Zero-dependency hardened JSON object parser for JSONL import ---

pub(crate) enum JsonVal {
    Attr(AttrValue),
    Obj(Vec<(String, AttrValue)>),
    Null,
}

pub(crate) struct JsonObj {
    pub(crate) fields: Vec<(String, JsonVal)>,
}

impl JsonObj {
    pub(crate) fn get_str(&self, key: &str) -> Option<&str> {
        self.fields.iter().find_map(|(k, v)| {
            if k == key
                && let JsonVal::Attr(AttrValue::String(s)) = v
            {
                Some(s.as_str())
            } else {
                None
            }
        })
    }

    /// Retrieve an identifier field (`key`/`id`/`src`/`dst`) accepting non-empty string or integer.
    pub(crate) fn get_key(&self, key: &str) -> Option<String> {
        self.fields.iter().find_map(|(k, v)| {
            if k == key {
                match v {
                    JsonVal::Attr(AttrValue::String(s)) => {
                        let t = s.trim();
                        (!t.is_empty()).then(|| t.to_string())
                    }
                    JsonVal::Attr(AttrValue::Int(i)) => Some(i.to_string()),
                    _ => None,
                }
            } else {
                None
            }
        })
    }

    pub(crate) fn get_f64(&self, key: &str) -> Option<f64> {
        self.fields.iter().find_map(|(k, v)| {
            if k == key {
                match v {
                    JsonVal::Attr(AttrValue::Float(f)) => Some(*f),
                    JsonVal::Attr(AttrValue::Int(i)) => {
                        #[expect(
                            clippy::cast_precision_loss,
                            reason = "JSON numeric helper widens i64 attribute values to f64"
                        )]
                        let v = *i as f64;
                        Some(v)
                    }
                    _ => None,
                }
            } else {
                None
            }
        })
    }
}

struct JsonCursor<'a> {
    s: &'a str,
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    fn new(s: &'a str) -> Self {
        Self { s, pos: 0 }
    }

    fn skip_ws(&mut self) {
        let bytes = self.s.as_bytes();
        while self.pos < bytes.len() && bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&mut self) -> Option<u8> {
        self.skip_ws();
        self.s.as_bytes().get(self.pos).copied()
    }

    fn expect(&mut self, b: u8) -> io::Result<()> {
        if self.peek() == Some(b) {
            self.pos += 1;
            Ok(())
        } else {
            Err(io::Error::new(ErrorKind::InvalidData, format!("expected '{}' at byte {}", b as char, self.pos)))
        }
    }

    fn parse_hex4(&mut self) -> io::Result<u16> {
        let Some(hex) = self.s.get(self.pos..self.pos + 4) else {
            return Err(io::Error::new(ErrorKind::InvalidData, "truncated or invalid \\u escape"));
        };
        let code = u16::from_str_radix(hex, 16)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid \\u hex digits"))?;
        self.pos += 4;
        Ok(code)
    }

    fn parse_string(&mut self) -> io::Result<String> {
        self.expect(b'"')?;
        let mut out = String::new();
        let bytes = self.s.as_bytes();
        while self.pos < bytes.len() {
            let b = bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                if self.pos >= bytes.len() {
                    return Err(io::Error::new(ErrorKind::InvalidData, "unterminated JSON escape"));
                }
                match bytes[self.pos] {
                    b'"' => {
                        out.push('"');
                        self.pos += 1;
                    }
                    b'\\' => {
                        out.push('\\');
                        self.pos += 1;
                    }
                    b'/' => {
                        out.push('/');
                        self.pos += 1;
                    }
                    b'b' => {
                        out.push('\x08');
                        self.pos += 1;
                    }
                    b'f' => {
                        out.push('\x0c');
                        self.pos += 1;
                    }
                    b'n' => {
                        out.push('\n');
                        self.pos += 1;
                    }
                    b'r' => {
                        out.push('\r');
                        self.pos += 1;
                    }
                    b't' => {
                        out.push('\t');
                        self.pos += 1;
                    }
                    b'u' => {
                        self.pos += 1;
                        let code = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            // High surrogate must be followed by `\uXXXX` low surrogate.
                            if self.s.get(self.pos..self.pos + 2).is_none_or(|p| p != "\\u") {
                                return Err(io::Error::new(
                                    ErrorKind::InvalidData,
                                    "unpaired high UTF-16 surrogate in JSON string",
                                ));
                            }
                            self.pos += 2;
                            let low = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return Err(io::Error::new(
                                    ErrorKind::InvalidData,
                                    "invalid low UTF-16 surrogate in JSON string",
                                ));
                            }
                            let cp = 0x10000 + ((u32::from(code - 0xD800) << 10) | u32::from(low - 0xDC00));
                            let ch = char::from_u32(cp)
                                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "invalid Unicode scalar"))?;
                            out.push(ch);
                        } else if (0xDC00..=0xDFFF).contains(&code) {
                            return Err(io::Error::new(
                                ErrorKind::InvalidData,
                                "unexpected low UTF-16 surrogate in JSON string",
                            ));
                        } else if let Some(ch) = char::from_u32(u32::from(code)) {
                            out.push(ch);
                        }
                    }
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("invalid JSON escape '\\{}'", other as char),
                        ));
                    }
                }
            } else if let Some(ch) = self.s[self.pos..].chars().next() {
                out.push(ch);
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
        Err(io::Error::new(ErrorKind::InvalidData, "unterminated JSON string"))
    }

    fn parse_scalar(&mut self) -> io::Result<Option<AttrValue>> {
        match self.peek() {
            Some(b'"') => Ok(Some(AttrValue::String(self.parse_string()?))),
            Some(b't') if self.s[self.pos..].starts_with("true") => {
                self.pos += 4;
                Ok(Some(AttrValue::Bool(true)))
            }
            Some(b'f') if self.s[self.pos..].starts_with("false") => {
                self.pos += 5;
                Ok(Some(AttrValue::Bool(false)))
            }
            Some(b'n') if self.s[self.pos..].starts_with("null") => {
                self.pos += 4;
                Ok(None)
            }
            Some(b'-' | b'0'..=b'9') => {
                let start = self.pos;
                let bytes = self.s.as_bytes();
                let mut is_float = false;
                while self.pos < bytes.len() {
                    let b = bytes[self.pos];
                    if matches!(b, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E') {
                        if matches!(b, b'.' | b'e' | b'E') {
                            is_float = true;
                        }
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
                let raw = &self.s[start..self.pos];
                if !is_float && let Ok(i) = raw.parse::<i64>() {
                    return Ok(Some(AttrValue::Int(i)));
                }
                let f = raw
                    .parse::<f64>()
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("invalid number '{raw}': {e}")))?;
                if !f.is_finite() {
                    return Err(io::Error::new(ErrorKind::InvalidData, format!("non-finite number '{raw}'")));
                }
                Ok(Some(AttrValue::Float(f)))
            }
            _ => Err(io::Error::new(ErrorKind::InvalidData, format!("unexpected JSON token at byte {}", self.pos))),
        }
    }

    /// Parse any nested JSON array/object as its compact raw JSON string so non-scalar attributes
    /// (such as tag lists `"tags": ["vip", "eu"]`) import cleanly instead of failing.
    fn parse_raw_container(&mut self, depth: usize) -> io::Result<String> {
        if depth > 32 {
            return Err(io::Error::new(ErrorKind::InvalidData, "JSON nesting exceeds limit 32"));
        }
        let next = self.peek();
        let start = self.pos;
        match next {
            Some(b'[') => {
                self.pos += 1;
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(self.s[start..self.pos].to_string());
                }
                loop {
                    match self.peek() {
                        Some(b'[' | b'{') => {
                            let _ = self.parse_raw_container(depth + 1)?;
                        }
                        _ => {
                            let _ = self.parse_scalar()?;
                        }
                    }
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b']') => {
                            self.pos += 1;
                            break;
                        }
                        _ => return Err(io::Error::new(ErrorKind::InvalidData, "expected ',' or ']' in JSON array")),
                    }
                }
                Ok(self.s[start..self.pos].to_string())
            }
            Some(b'{') => {
                self.pos += 1;
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(self.s[start..self.pos].to_string());
                }
                loop {
                    let _ = self.parse_string()?;
                    self.expect(b':')?;
                    match self.peek() {
                        Some(b'[' | b'{') => {
                            let _ = self.parse_raw_container(depth + 1)?;
                        }
                        _ => {
                            let _ = self.parse_scalar()?;
                        }
                    }
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b'}') => {
                            self.pos += 1;
                            break;
                        }
                        _ => {
                            return Err(io::Error::new(ErrorKind::InvalidData, "expected ',' or '}' in nested object"));
                        }
                    }
                }
                Ok(self.s[start..self.pos].to_string())
            }
            _ => Err(io::Error::new(ErrorKind::InvalidData, "expected '[' or '{'")),
        }
    }

    fn parse_value(&mut self) -> io::Result<JsonVal> {
        match self.peek() {
            Some(b'{') => {
                self.pos += 1;
                let mut entries = Vec::new();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(JsonVal::Obj(entries));
                }
                loop {
                    let k = self.parse_string()?;
                    self.expect(b':')?;
                    match self.peek() {
                        Some(b'[' | b'{') => {
                            let raw = self.parse_raw_container(1)?;
                            entries.push((k, AttrValue::String(raw)));
                        }
                        _ => {
                            if let Some(av) = self.parse_scalar()? {
                                entries.push((k, av));
                            }
                        }
                    }
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b'}') => {
                            self.pos += 1;
                            break;
                        }
                        _ => {
                            return Err(io::Error::new(ErrorKind::InvalidData, "expected ',' or '}' in nested object"));
                        }
                    }
                }
                Ok(JsonVal::Obj(entries))
            }
            Some(b'[') => {
                let raw = self.parse_raw_container(1)?;
                Ok(JsonVal::Attr(AttrValue::String(raw)))
            }
            _ => Ok(match self.parse_scalar()? {
                Some(av) => JsonVal::Attr(av),
                None => JsonVal::Null,
            }),
        }
    }
}

pub(crate) fn parse_json_object(line: &str) -> io::Result<JsonObj> {
    let mut cur = JsonCursor::new(line);
    cur.expect(b'{')?;
    let mut fields = Vec::new();
    if cur.peek() == Some(b'}') {
        cur.pos += 1;
    } else {
        loop {
            let key = cur.parse_string()?;
            cur.expect(b':')?;
            let val = cur.parse_value()?;
            fields.push((key, val));
            match cur.peek() {
                Some(b',') => cur.pos += 1,
                Some(b'}') => {
                    cur.pos += 1;
                    break;
                }
                _ => return Err(io::Error::new(ErrorKind::InvalidData, "expected ',' or '}' in JSON object")),
            }
        }
    }
    if cur.peek().is_some() {
        return Err(io::Error::new(ErrorKind::InvalidData, "unexpected trailing tokens after JSON object"));
    }
    Ok(JsonObj { fields })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_import_infers_schema_and_loads_attrs() {
        let dir = std::env::temp_dir().join(format!("rgraph_csv_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let nodes = dir.join("nodes.csv");
        let edges = dir.join("edges.csv");

        std::fs::write(
            &nodes,
            "key,label,name,country,risk\n\
             p1,Person,\"Alice,\nJr.\",US,0.15\n\
             c1,Company,Acme Corp,DE,0.8\n",
        )
        .unwrap();
        std::fs::write(
            &edges,
            "src,dst,type,weight,role\n\
             p1,c1,WORKS_AT,1.5,Founder\n",
        )
        .unwrap();

        let snap = import_csv(&nodes, &edges, None, &CsvImportConfig::default()).expect("csv import");
        assert_eq!(snap.graph.node_count(), 2);
        let p1 = snap.resolve_ref("Person:p1").unwrap();
        let c1 = snap.resolve_ref("Company:c1").unwrap();
        assert_eq!(snap.name_of(p1), "Alice,\nJr.");
        assert_eq!(snap.node_attrs.get(p1, "country"), Some(AttrValue::String("US".into())));
        assert_eq!(snap.node_attrs.get(c1, "risk"), Some(AttrValue::Float(0.8)));
        let et = snap.schema.edge_type_by_name("WORKS_AT").unwrap();
        assert_eq!(snap.edge_attrs.get(p1, c1, et, "role"), Some(AttrValue::String("Founder".into())));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn jsonl_import_roundtrip() {
        let dir = std::env::temp_dir().join(format!("rgraph_jsonl_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let nodes = dir.join("nodes.jsonl");
        let edges = dir.join("edges.jsonl");

        std::fs::write(
            &nodes,
            "\u{FEFF}{\"id\":101,\"label\":\"Account\",\"name\":\"Primary \\uD83D\\uDE00\",\"tags\":[\"vip\",\"eu\"],\"attrs\":{\"tier\":3,\"active\":true}}\n\
             {\"key\":\"a2\",\"label\":\"Account\",\"name\":\"Offshore\",\"attrs\":{\"tier\":1}}\n",
        )
        .unwrap();
        std::fs::write(
            &edges,
            "{\"src\":101,\"dst\":\"a2\",\"type\":\"WIRE\",\"weight\":0.5,\"attrs\":{\"amount\":9900}}\n",
        )
        .unwrap();

        let snap = import_jsonl(&nodes, &edges, None, &CsvImportConfig::default()).expect("jsonl import");
        assert_eq!(snap.graph.node_count(), 2);
        let a1 = snap.resolve_ref("101").unwrap();
        let a2 = snap.resolve_ref("a2").unwrap();
        assert_eq!(snap.name_of(a1), "Primary 😀");
        assert_eq!(snap.node_attrs.get(a1, "tier"), Some(AttrValue::Int(3)));
        assert_eq!(snap.node_attrs.get(a1, "tags"), Some(AttrValue::String("[\"vip\",\"eu\"]".into())));
        let et = snap.schema.edge_type_by_name("WIRE").unwrap();
        assert_eq!(snap.edge_attrs.get(a1, a2, et, "amount"), Some(AttrValue::Int(9900)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn synthetic_generator_is_deterministic() {
        let cfg = SynthConfig {
            node_count: 500,
            avg_degree: 6.0,
            hub_count: 4,
            seed: 1234,
            include_attrs: true,
            dataset: "synth-test".into(),
            schema: None,
        };
        let s1 = generate_synthetic(&cfg);
        let s2 = generate_synthetic(&cfg);
        assert_eq!(s1.graph.node_count(), 500);
        assert_eq!(s1.graph.arc_count(), s2.graph.arc_count());
        assert_eq!(s1.key_of(42), s2.key_of(42));
    }

    #[test]
    fn edges_only_csv_and_jsonl_import() {
        let dir = std::env::temp_dir().join(format!("rgraph_edges_only_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let csv_edges = dir.join("edges.csv");
        std::fs::write(&csv_edges, "src,dst,type,weight,currency\nalice,bob,PAYS,1.5,USD\nbob,carol,PAYS,2.0,EUR\n")
            .unwrap();
        let snap = import_edges_only_csv(&csv_edges, None, &CsvImportConfig::default()).expect("edges-only csv");
        assert_eq!(snap.graph.node_count(), 3);
        assert_eq!(snap.provenance.edge_count, 2);
        let a = snap.resolve_ref("alice").unwrap();
        let b = snap.resolve_ref("bob").unwrap();
        let et = snap.schema.edge_type_by_name("PAYS").unwrap();
        assert_eq!(snap.edge_attrs.get_directed(a, b, et, "currency"), Some(AttrValue::from("USD")));

        let jsonl_edges = dir.join("edges.jsonl");
        std::fs::write(
            &jsonl_edges,
            "{\"from\":\"u1\",\"to\":\"u2\",\"type\":\"CALL\",\"weight\":0.8}\n{\"from\":\"u2\",\"to\":\"u3\",\"type\":\"CALL\"}\n",
        )
        .unwrap();
        let snap2 = import_edges_only_jsonl(&jsonl_edges, None, &CsvImportConfig::default()).expect("edges-only jsonl");
        assert_eq!(snap2.graph.node_count(), 3);
        assert!(snap2.resolve_ref("u1").is_some());
        assert!(snap2.resolve_ref("u3").is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn csv_unquoted_inch_quote_does_not_break_multiline_tracking() {
        let dir = std::env::temp_dir().join(format!("rgraph_csv_unquoted_quote_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let nodes = dir.join("nodes.csv");
        let edges = dir.join("edges.csv");
        std::fs::write(
            &nodes,
            "key,label,name,note\n\
             p1,Part,15\" Valve,\"Line 1\nLine 2\"\n\
             p2,Part,3/4\" Pipe,Plain\n",
        )
        .unwrap();
        std::fs::write(&edges, "src,dst,type,spec\np1,p2,FITS,15\" to 3/4\"\n").unwrap();

        let snap = import_csv(&nodes, &edges, None, &CsvImportConfig::default()).expect("unquoted quote csv");
        assert_eq!(snap.graph.node_count(), 2);
        let p1 = snap.resolve_ref("p1").unwrap();
        let p2 = snap.resolve_ref("p2").unwrap();
        assert_eq!(snap.name_of(p1), "15\" Valve");
        assert_eq!(snap.name_of(p2), "3/4\" Pipe");
        assert_eq!(snap.node_attrs.get(p1, "note"), Some(AttrValue::String("Line 1\nLine 2".into())));
        let et = snap.schema.edge_type_by_name("FITS").unwrap();
        assert_eq!(snap.edge_attrs.get(p1, p2, et, "spec"), Some(AttrValue::String("15\" to 3/4\"".into())));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn csv_string_cols_preserves_tax_ids_without_type_split() {
        let dir = std::env::temp_dir().join(format!("rgraph_csv_string_cols_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let nodes = dir.join("nodes.csv");
        let edges = dir.join("edges.csv");
        std::fs::write(
            &nodes,
            "key,label,name,tax_id,employees\n\
             c1,Company,Alpha,010240001234,25\n\
             c2,Company,Beta,120240005678,100\n",
        )
        .unwrap();
        std::fs::write(&edges, "src,dst,type,contract_id,amount\nc1,c2,SUPPLIES,9900012345,5000\n").unwrap();

        // Without string_cols, c2's non-leading-zero tax_id becomes Int while c1 stays String.
        let default_snap = import_csv(&nodes, &edges, None, &CsvImportConfig::default()).unwrap();
        let dc1 = default_snap.resolve_ref("c1").unwrap();
        let dc2 = default_snap.resolve_ref("c2").unwrap();
        assert_eq!(default_snap.node_attrs.get(dc1, "tax_id"), Some(AttrValue::String("010240001234".into())));
        assert_eq!(default_snap.node_attrs.get(dc2, "tax_id"), Some(AttrValue::Int(120_240_005_678)));

        // With string_cols, both tax_ids and contract_id stay String while employees/amount remain Int.
        let cfg =
            CsvImportConfig { string_cols: vec!["tax_id".into(), "CONTRACT_ID".into()], ..CsvImportConfig::default() };
        let snap = import_csv(&nodes, &edges, None, &cfg).unwrap();
        let c1 = snap.resolve_ref("c1").unwrap();
        let c2 = snap.resolve_ref("c2").unwrap();
        assert_eq!(snap.node_attrs.get(c1, "tax_id"), Some(AttrValue::String("010240001234".into())));
        assert_eq!(snap.node_attrs.get(c2, "tax_id"), Some(AttrValue::String("120240005678".into())));
        assert_eq!(snap.node_attrs.get(c2, "employees"), Some(AttrValue::Int(100)));
        let et = snap.schema.edge_type_by_name("SUPPLIES").unwrap();
        assert_eq!(snap.edge_attrs.get(c1, c2, et, "contract_id"), Some(AttrValue::String("9900012345".into())));
        assert_eq!(snap.edge_attrs.get(c1, c2, et, "amount"), Some(AttrValue::Int(5000)));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn csv_skip_dangling_and_dedup_nodes() {
        let dir = std::env::temp_dir().join(format!("rgraph_csv_dedup_dangling_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let nodes = dir.join("nodes.csv");
        let edges = dir.join("edges.csv");
        std::fs::write(
            &nodes,
            "key,label,name,tier\n\
             n1,Org,First Name,1\n\
             n1,Org,Duplicate Name,9\n\
             n2,Org,Second Org,2\n",
        )
        .unwrap();
        std::fs::write(
            &edges,
            "src,dst,type\n\
             n1,n2,LINK\n\
             n1,ghost,LINK\n\
             missing,n2,LINK\n",
        )
        .unwrap();

        // Strict defaults fail on duplicate node first.
        assert!(import_csv(&nodes, &edges, None, &CsvImportConfig::default()).is_err());

        // dedup_nodes without skip_dangling fails on dangling edge.
        let dedup_only = CsvImportConfig { dedup_nodes: true, ..CsvImportConfig::default() };
        assert!(import_csv(&nodes, &edges, None, &dedup_only).is_err());

        // Both enabled: keeps first n1 row and drops dangling edges.
        let both = CsvImportConfig { dedup_nodes: true, skip_dangling: true, ..CsvImportConfig::default() };
        let snap = import_csv(&nodes, &edges, None, &both).expect("dedup + skip_dangling");
        assert_eq!(snap.graph.node_count(), 2);
        assert_eq!(snap.provenance.edge_count, 1);
        let n1 = snap.resolve_ref("n1").unwrap();
        assert_eq!(snap.name_of(n1), "First Name");
        assert_eq!(snap.node_attrs.get(n1, "tier"), Some(AttrValue::Int(1)));

        // Streaming reader path matches file path.
        let stream = std::io::Cursor::new(b"src,dst,type\nn1,n2,LINK\nn2,ghost,LINK\n".as_slice());
        let snap_reader = import_csv_with_edges_reader(&nodes, stream, None, &both).expect("reader import");
        assert_eq!(snap_reader.graph.node_count(), 2);
        assert_eq!(snap_reader.provenance.edge_count, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn csv_bom_before_quoted_header_space_delim_and_jsonl_hardening() {
        let dir = std::env::temp_dir().join(format!("rgraph_bom_jsonl_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // 1. UTF-8 BOM right before a quoted header (including multiline quoted field).
        let bom_nodes = dir.join("bom_nodes.csv");
        let bom_edges = dir.join("bom_edges.csv");
        std::fs::write(&bom_nodes, "\u{FEFF}\"key\",\"label\",\"name\"\nn1,Org,\"First\nLine\"\nn2,Org,Second\n")
            .unwrap();
        std::fs::write(&bom_edges, "\u{FEFF}\"src\",\"dst\",\"type\"\nn1,n2,LINK\n").unwrap();
        let snap = import_csv(&bom_nodes, &bom_edges, None, &CsvImportConfig::default()).expect("BOM quoted header");
        assert_eq!(snap.graph.node_count(), 2);
        let n1 = snap.resolve_ref("n1").unwrap();
        assert_eq!(snap.name_of(n1), "First\nLine");

        // 2. Space-delimited quoted fields must not swallow the space delimiter after closing quote.
        let mut line_no = 0;
        let mut cursor = std::io::Cursor::new(b"\"a\" \"b c\" d\n".as_slice());
        let parsed = read_csv_record(&mut cursor, b' ', &mut line_no).unwrap().unwrap();
        assert_eq!(parsed, vec!["a", "b c", "d"]);

        // 3. JSONL dedup_nodes + skip_dangling + string_cols coercing numeric JSON attrs to String.
        let jnodes = dir.join("nodes.jsonl");
        std::fs::write(
            &jnodes,
            "{\"key\":\"c1\",\"label\":\"Company\",\"name\":\"Alpha\",\"tax_id\":120240005678,\"rank\":1}\n\
             {\"key\":\"c1\",\"label\":\"Company\",\"name\":\"Dup\",\"tax_id\":999,\"rank\":9}\n\
             {\"key\":\"c2\",\"label\":\"Company\",\"name\":\"Beta\",\"attrs\":{\"tax_id\":220240009999,\"rank\":2}}\n",
        )
        .unwrap();
        let jedges = std::io::Cursor::new(
            b"{\"src\":\"c1\",\"dst\":\"c2\",\"type\":\"PAYS\",\"ref_id\":42001}\n\
              {\"src\":\"c1\",\"dst\":\"ghost\",\"type\":\"PAYS\"}\n"
                .as_slice(),
        );
        let jcfg = CsvImportConfig {
            string_cols: vec!["tax_id".into(), "ref_id".into()],
            dedup_nodes: true,
            skip_dangling: true,
            ..CsvImportConfig::default()
        };
        let jsnap = import_jsonl_with_edges_reader(&jnodes, jedges, None, &jcfg).expect("jsonl hardened");
        assert_eq!(jsnap.graph.node_count(), 2);
        assert_eq!(jsnap.provenance.edge_count, 1);
        let jc1 = jsnap.resolve_ref("c1").unwrap();
        let jc2 = jsnap.resolve_ref("c2").unwrap();
        assert_eq!(jsnap.name_of(jc1), "Alpha");
        assert_eq!(jsnap.node_attrs.get(jc1, "tax_id"), Some(AttrValue::String("120240005678".into())));
        assert_eq!(jsnap.node_attrs.get(jc1, "rank"), Some(AttrValue::Int(1)));
        assert_eq!(jsnap.node_attrs.get(jc2, "tax_id"), Some(AttrValue::String("220240009999".into())));
        let pays = jsnap.schema.edge_type_by_name("PAYS").unwrap();
        assert_eq!(jsnap.edge_attrs.get(jc1, jc2, pays, "ref_id"), Some(AttrValue::String("42001".into())));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn csv_and_jsonl_populate_hot_columns_for_predicate_pushdown() {
        let dir = std::env::temp_dir().join(format!("rgraph_hot_cols_ingest_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let nodes_csv = dir.join("nodes.csv");
        let edges_csv = dir.join("edges.csv");
        std::fs::write(
            &nodes_csv,
            "key,label,jurisdiction_code,risk_score\n\
             a0,Account,10,0.1\n\
             a1,Account,20,0.4\n\
             a2,Account,30,0.9\n",
        )
        .unwrap();
        std::fs::write(
            &edges_csv,
            "src,dst,type,timestamp,amount\n\
             a0,a1,WIRE,1700000100,125.5\n\
             a1,a2,WIRE,1700000500,9000.0\n",
        )
        .unwrap();

        let snap = import_csv(&nodes_csv, &edges_csv, None, &CsvImportConfig::default()).expect("csv hot cols");
        assert!(snap.graph.has_arc_timestamps());
        assert!(snap.graph.has_arc_amounts());
        assert!(snap.graph.has_node_hot_codes());
        assert!(snap.graph.has_node_hot_scores());

        let a0 = snap.resolve_ref("a0").unwrap();
        let a1 = snap.resolve_ref("a1").unwrap();
        let a2 = snap.resolve_ref("a2").unwrap();
        let wire = snap.schema.edge_type_by_name("WIRE").unwrap();
        assert_eq!(snap.graph.node_hot_code(a0), 10);
        assert_eq!(snap.graph.node_hot_code(a2), 30);
        assert!((snap.graph.node_hot_score(a2).unwrap() - 0.9).abs() < 1e-6);

        let arc01 = snap.graph.find_arc_exact(a0, a1, wire, true).unwrap();
        assert_eq!(snap.graph.arc_timestamp(arc01), Some(1_700_000_100));
        assert_eq!(snap.graph.arc_amount(arc01), Some(125.5));
        // Cold attrs are also retained for full hydration.
        assert_eq!(snap.edge_attrs.get(a0, a1, wire, "amount"), Some(AttrValue::Float(125.5)));

        // JSONL variant with alias names `ts`, `category_code`, `score`.
        let nodes_j = dir.join("nodes.jsonl");
        let edges_j = dir.join("edges.jsonl");
        std::fs::write(
            &nodes_j,
            "{\"key\":\"n0\",\"label\":\"Account\",\"category_code\":7,\"score\":0.25}\n\
             {\"key\":\"n1\",\"label\":\"Account\",\"attrs\":{\"category_code\":9,\"score\":0.85}}\n",
        )
        .unwrap();
        std::fs::write(
            &edges_j,
            "{\"src\":\"n0\",\"dst\":\"n1\",\"type\":\"WIRE\",\"ts\":1700001000,\"amount\":4200.0}\n",
        )
        .unwrap();
        let jsnap = import_jsonl(&nodes_j, &edges_j, None, &CsvImportConfig::default()).expect("jsonl hot cols");
        let n0 = jsnap.resolve_ref("n0").unwrap();
        let n1 = jsnap.resolve_ref("n1").unwrap();
        let jwire = jsnap.schema.edge_type_by_name("WIRE").unwrap();
        assert_eq!(jsnap.graph.node_hot_code(n0), 7);
        assert_eq!(jsnap.graph.node_hot_code(n1), 9);
        assert!((jsnap.graph.node_hot_score(n1).unwrap() - 0.85).abs() < 1e-6);
        let jarc = jsnap.graph.find_arc_exact(n0, n1, jwire, true).unwrap();
        assert_eq!(jsnap.graph.arc_timestamp(jarc), Some(1_700_001_000));
        assert_eq!(jsnap.graph.arc_amount(jarc), Some(4200.0));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn node_arena_edge_count_excludes_stripped_self_loops() {
        let mut schema = Schema::new(0.0);
        let l = schema.add_label("N", false).unwrap();
        let e = schema.add_edge_type("E", 1.0, false).unwrap();
        let mut arena = NodeArena::new();
        let n0 = arena.insert(l, "k0", "").unwrap();
        let n1 = arena.insert(l, "k1", "").unwrap();
        let snap = arena.build_snapshot(
            schema,
            vec![(n0, n0, e, None), (n0, n1, e, None), (n1, n1, e, None)],
            NodeAttrsBuilder::new(),
            EdgeAttrsBuilder::new(),
            "self-loop-test".into(),
        );
        assert_eq!(snap.graph.arc_count(), 2);
        assert_eq!(snap.provenance.edge_count, 1);
    }
}
