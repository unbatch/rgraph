//! Generic schema-driven columnar attributes for nodes and edges.
//!
//! Instead of hardcoding domain-specific columns (such as vehicles or real estate), `rgraph`
//! stores arbitrary key-value attributes in compact columnar tables backed by zero-copy mmap regions:
//!
//! - **String dictionary**: all string values share a deduplicated UTF-8 blob (`dict_blob` +
//!   `dict_off`), so repeated values (e.g. country codes, statuses, categories) cost 4 bytes per
//!   row and remain on disk until read.
//! - **Node attributes (`NodeAttrs`)**: sorted by `node_id: u32` (`keys: Region<u32>`), looked up
//!   via binary search in `O(log N)`.
//! - **Edge attributes (`EdgeAttrs`)**: sorted by oriented packed `(src << 32 | dst)` (`u64`)
//!   + `edge_type: u8`, preserving distinct attributes for opposite-direction edges `A -> B` and
//!     `B -> A` of the same type.

use std::collections::HashMap;

use crate::graph::NodeId;
use crate::region::Region;
use crate::schema::EdgeTypeId;

/// Supported columnar attribute value types.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AttrValue {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

impl From<&str> for AttrValue {
    fn from(s: &str) -> Self {
        Self::String(s.to_string())
    }
}

impl From<String> for AttrValue {
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<i64> for AttrValue {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<f64> for AttrValue {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<bool> for AttrValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

/// Tag stored in binary columns (`u8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ValueTag {
    String = 1,
    Int = 2,
    Float = 3,
    Bool = 4,
}

impl ValueTag {
    #[must_use]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::String),
            2 => Some(Self::Int),
            3 => Some(Self::Float),
            4 => Some(Self::Bool),
            _ => None,
        }
    }
}

/// Shared deduplicated string dictionary stored in two immutable memory regions.
#[derive(Debug, Default, Clone)]
pub struct StringDict {
    blob: Region<u8>,
    /// Byte offsets into `blob`, length = `count + 1`.
    off: Region<u64>,
}

impl StringDict {
    #[must_use]
    pub(crate) fn from_regions(blob: Region<u8>, off: Region<u64>) -> Self {
        Self { blob, off }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.off.len().saturating_sub(1)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn get(&self, id: u32) -> Option<&str> {
        let i = id as usize;
        if i + 1 >= self.off.len() {
            return None;
        }
        let start = usize::try_from(self.off[i]).ok()?;
        let end = usize::try_from(self.off[i + 1]).ok()?;
        if end > self.blob.len() || start > end {
            return None;
        }
        std::str::from_utf8(&self.blob[start..end]).ok()
    }

    pub fn advise_random(&self) {
        self.blob.advise_random();
        self.off.advise_random();
    }

    #[must_use]
    pub fn array_bytes(&self) -> usize {
        self.blob.byte_len() + self.off.byte_len()
    }

    #[must_use]
    pub fn owned_bytes(&self) -> usize {
        self.blob.owned_bytes() + self.off.owned_bytes()
    }

    pub(crate) fn raw_parts(&self) -> (&[u8], &[u64]) {
        (&self.blob, &self.off)
    }
}

/// Builder for deduplicating strings into a [`StringDict`].
#[derive(Debug)]
pub struct StringDictBuilder {
    index: HashMap<String, u32>,
    blob: Vec<u8>,
    off: Vec<u64>,
}

impl Default for StringDictBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl StringDictBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self { index: HashMap::new(), blob: Vec::new(), off: vec![0] }
    }

    pub fn intern(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.index.get(s) {
            return id;
        }
        #[expect(clippy::cast_possible_truncation, reason = "string dictionary IDs are bounded by u32 in RGRAPH01")]
        let id = self.index.len() as u32;
        self.blob.extend_from_slice(s.as_bytes());
        self.off.push(self.blob.len() as u64);
        self.index.insert(s.to_string(), id);
        id
    }

    #[must_use]
    pub fn finish(self) -> StringDict {
        StringDict { blob: self.blob.into(), off: self.off.into() }
    }
}

/// Columnar storage for arbitrary node attributes.
///
/// Rows are sorted by `(node_id, attr_name_id)` so all properties of a node live in a
/// contiguous slice located by one binary search.
#[derive(Debug, Default, Clone)]
pub struct NodeAttrs {
    pub dict: StringDict,
    nodes: Region<NodeId>,
    /// Interned attribute name id in `dict`.
    names: Region<u32>,
    /// Value type tag (`ValueTag as u8`).
    tags: Region<u8>,
    /// Payload bits: string id (`u32` zero-extended), `i64 as u64`, `f64::to_bits()`, or `0/1`.
    values: Region<u64>,
}

impl NodeAttrs {
    #[must_use]
    pub(crate) fn from_regions(
        dict: StringDict,
        nodes: Region<NodeId>,
        names: Region<u32>,
        tags: Region<u8>,
        values: Region<u64>,
    ) -> Self {
        assert_eq!(nodes.len(), names.len());
        assert_eq!(nodes.len(), tags.len());
        assert_eq!(nodes.len(), values.len());
        Self { dict, nodes, names, tags, values }
    }

    #[must_use]
    pub fn row_count(&self) -> usize {
        self.nodes.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Return all `(key, value)` attributes attached to `node`.
    #[must_use]
    pub fn get_all(&self, node: NodeId) -> Vec<(String, AttrValue)> {
        if self.nodes.is_empty() {
            return Vec::new();
        }
        let lo = self.nodes.partition_point(|&n| n < node);
        let hi = lo + self.nodes[lo..].partition_point(|&n| n == node);
        let mut out = Vec::with_capacity(hi - lo);
        for i in lo..hi {
            if let (Some(k), Some(v)) =
                (self.dict.get(self.names[i]), decode_value(&self.dict, self.tags[i], self.values[i]))
            {
                out.push((k.to_string(), v));
            }
        }
        out
    }

    /// Look up one attribute by name on `node`.
    #[must_use]
    pub fn get(&self, node: NodeId, key: &str) -> Option<AttrValue> {
        let lo = self.nodes.partition_point(|&n| n < node);
        let hi = lo + self.nodes[lo..].partition_point(|&n| n == node);
        for i in lo..hi {
            if self.dict.get(self.names[i]) == Some(key) {
                return decode_value(&self.dict, self.tags[i], self.values[i]);
            }
        }
        None
    }

    pub fn advise_random(&self) {
        self.dict.advise_random();
        self.nodes.advise_random();
        self.names.advise_random();
        self.tags.advise_random();
        self.values.advise_random();
    }

    #[must_use]
    pub fn array_bytes(&self) -> usize {
        self.dict.array_bytes()
            + self.nodes.byte_len()
            + self.names.byte_len()
            + self.tags.byte_len()
            + self.values.byte_len()
    }

    #[must_use]
    pub fn owned_bytes(&self) -> usize {
        self.dict.owned_bytes()
            + self.nodes.owned_bytes()
            + self.names.owned_bytes()
            + self.tags.owned_bytes()
            + self.values.owned_bytes()
    }

    pub(crate) fn raw_parts(&self) -> (&StringDict, &[NodeId], &[u32], &[u8], &[u64]) {
        (&self.dict, &self.nodes, &self.names, &self.tags, &self.values)
    }
}

/// Builder for [`NodeAttrs`].
#[derive(Debug)]
pub struct NodeAttrsBuilder {
    dict: StringDictBuilder,
    rows: Vec<(NodeId, u32, u8, u64)>,
}

impl Default for NodeAttrsBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl NodeAttrsBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self { dict: StringDictBuilder::new(), rows: Vec::new() }
    }

    pub fn push(&mut self, node: NodeId, key: &str, value: &AttrValue) {
        let name_id = self.dict.intern(key);
        let (tag, raw) = encode_value(&mut self.dict, value);
        self.rows.push((node, name_id, tag, raw));
    }

    #[must_use]
    pub fn finish(mut self) -> NodeAttrs {
        // Stable sort preserves insertion order so duplicate `(node, attr_name)` keys keep the
        // latest written value after deduplication.
        self.rows.sort_by_key(|r| (r.0, r.1));
        let mut deduped: Vec<(NodeId, u32, u8, u64)> = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            if let Some(last) = deduped.last_mut()
                && last.0 == row.0
                && last.1 == row.1
            {
                *last = row;
            } else {
                deduped.push(row);
            }
        }
        let n = deduped.len();
        let mut nodes = Vec::with_capacity(n);
        let mut names = Vec::with_capacity(n);
        let mut tags = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        for (node, name, tag, val) in deduped {
            nodes.push(node);
            names.push(name);
            tags.push(tag);
            values.push(val);
        }
        NodeAttrs {
            dict: self.dict.finish(),
            nodes: nodes.into(),
            names: names.into(),
            tags: tags.into(),
            values: values.into(),
        }
    }
}

/// Pack an oriented edge `(src -> dst)` into one `u64` key so `A -> B` and `B -> A` keep
/// distinct attributes in directed and mixed graphs.
#[must_use]
#[inline]
pub const fn edge_pair_key(src: NodeId, dst: NodeId) -> u64 {
    ((src as u64) << 32) | (dst as u64)
}

/// Columnar storage for arbitrary edge attributes.
///
/// Rows are sorted by `(edge_pair_key(u, v), edge_type, attr_name_id)`.
#[derive(Debug, Default, Clone)]
pub struct EdgeAttrs {
    pub dict: StringDict,
    pairs: Region<u64>,
    etypes: Region<u8>,
    names: Region<u32>,
    tags: Region<u8>,
    values: Region<u64>,
}

impl EdgeAttrs {
    #[must_use]
    pub(crate) fn from_regions(
        dict: StringDict,
        pairs: Region<u64>,
        etypes: Region<u8>,
        names: Region<u32>,
        tags: Region<u8>,
        values: Region<u64>,
    ) -> Self {
        assert_eq!(pairs.len(), etypes.len());
        assert_eq!(pairs.len(), names.len());
        assert_eq!(pairs.len(), tags.len());
        assert_eq!(pairs.len(), values.len());
        Self { dict, pairs, etypes, names, tags, values }
    }

    #[must_use]
    pub fn row_count(&self) -> usize {
        self.pairs.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    /// Return all `(key, value)` attributes attached to stored edge `(src -> dst)` of `edge_type`.
    #[must_use]
    pub fn get_all_directed(&self, src: NodeId, dst: NodeId, edge_type: EdgeTypeId) -> Vec<(String, AttrValue)> {
        if self.pairs.is_empty() {
            return Vec::new();
        }
        let k = edge_pair_key(src, dst);
        let lo = self.pairs.partition_point(|&p| p < k);
        let hi = lo + self.pairs[lo..].partition_point(|&p| p == k);
        let mut out = Vec::new();
        for i in lo..hi {
            if self.etypes[i] != edge_type {
                continue;
            }
            if let (Some(name), Some(val)) =
                (self.dict.get(self.names[i]), decode_value(&self.dict, self.tags[i], self.values[i]))
            {
                out.push((name.to_string(), val));
            }
        }
        out
    }

    /// Return all `(key, value)` attributes for a traversed hop `(from -> to)` with stored
    /// orientation `forward` (`true` => stored `from -> to`, `false` => stored `to -> from`).
    #[must_use]
    pub fn get_all_oriented(
        &self,
        from: NodeId,
        to: NodeId,
        edge_type: EdgeTypeId,
        forward: bool,
    ) -> Vec<(String, AttrValue)> {
        if forward { self.get_all_directed(from, to, edge_type) } else { self.get_all_directed(to, from, edge_type) }
    }

    /// Return all `(key, value)` attributes attached to `(u, v)` of `edge_type`, checking stored
    /// `(u -> v)` first and falling back to `(v -> u)` for undirected lookups.
    #[must_use]
    pub fn get_all(&self, u: NodeId, v: NodeId, edge_type: EdgeTypeId) -> Vec<(String, AttrValue)> {
        let fwd = self.get_all_directed(u, v, edge_type);
        if !fwd.is_empty() || u == v {
            return fwd;
        }
        self.get_all_directed(v, u, edge_type)
    }

    /// Look up one attribute by name on stored edge `(src -> dst, edge_type)`.
    #[must_use]
    pub fn get_directed(&self, src: NodeId, dst: NodeId, edge_type: EdgeTypeId, key: &str) -> Option<AttrValue> {
        let k = edge_pair_key(src, dst);
        let lo = self.pairs.partition_point(|&p| p < k);
        let hi = lo + self.pairs[lo..].partition_point(|&p| p == k);
        for i in lo..hi {
            if self.etypes[i] == edge_type && self.dict.get(self.names[i]) == Some(key) {
                return decode_value(&self.dict, self.tags[i], self.values[i]);
            }
        }
        None
    }

    /// Look up one attribute by name on edge `(u, v, edge_type)`, checking `(u -> v)` then `(v -> u)`.
    #[must_use]
    pub fn get(&self, u: NodeId, v: NodeId, edge_type: EdgeTypeId, key: &str) -> Option<AttrValue> {
        self.get_directed(u, v, edge_type, key)
            .or_else(|| if u == v { None } else { self.get_directed(v, u, edge_type, key) })
    }

    pub fn advise_random(&self) {
        self.dict.advise_random();
        self.pairs.advise_random();
        self.etypes.advise_random();
        self.names.advise_random();
        self.tags.advise_random();
        self.values.advise_random();
    }

    #[must_use]
    pub fn array_bytes(&self) -> usize {
        self.dict.array_bytes()
            + self.pairs.byte_len()
            + self.etypes.byte_len()
            + self.names.byte_len()
            + self.tags.byte_len()
            + self.values.byte_len()
    }

    #[must_use]
    pub fn owned_bytes(&self) -> usize {
        self.dict.owned_bytes()
            + self.pairs.owned_bytes()
            + self.etypes.owned_bytes()
            + self.names.owned_bytes()
            + self.tags.owned_bytes()
            + self.values.owned_bytes()
    }

    /// Rebuild `EdgeAttrs` keeping only edge types NOT in `drop_mask`, returning a builder
    /// ready for refreshed edge types.
    #[must_use]
    pub fn builder_without(&self, drop_mask: u64) -> EdgeAttrsBuilder {
        let mut b = EdgeAttrsBuilder::new();
        for i in 0..self.pairs.len() {
            let et = self.etypes[i];
            if et < 64 && (drop_mask & (1u64 << et)) != 0 {
                continue;
            }
            if let (Some(k), Some(v)) =
                (self.dict.get(self.names[i]), decode_value(&self.dict, self.tags[i], self.values[i]))
            {
                let pair = self.pairs[i];
                let u = (pair >> 32) as NodeId;
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "low 32 bits of packed (u, v) edge_pair_key store target NodeId"
                )]
                let w = pair as NodeId;
                b.push(u, w, et, k, &v);
            }
        }
        b
    }

    #[expect(clippy::type_complexity, reason = "internal tuple/generic signature avoids one-off wrapper types")]
    pub(crate) fn raw_parts(&self) -> (&StringDict, &[u64], &[u8], &[u32], &[u8], &[u64]) {
        (&self.dict, &self.pairs, &self.etypes, &self.names, &self.tags, &self.values)
    }
}

/// Builder for [`EdgeAttrs`].
#[derive(Debug)]
pub struct EdgeAttrsBuilder {
    dict: StringDictBuilder,
    rows: Vec<(u64, u8, u32, u8, u64)>,
}

impl Default for EdgeAttrsBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl EdgeAttrsBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self { dict: StringDictBuilder::new(), rows: Vec::new() }
    }

    pub fn push(&mut self, u: NodeId, v: NodeId, edge_type: EdgeTypeId, key: &str, value: &AttrValue) {
        let name_id = self.dict.intern(key);
        let (tag, raw) = encode_value(&mut self.dict, value);
        self.rows.push((edge_pair_key(u, v), edge_type, name_id, tag, raw));
    }

    pub(crate) fn has_types_outside(&self, mask: u64) -> bool {
        self.rows.iter().any(|&(_, et, _, _, _)| et >= 64 || (mask & (1u64 << et)) == 0)
    }

    pub(crate) fn merge_into(self, dst: &mut Self) {
        let src_dict = self.dict.finish();
        for (pair, et, name_id, tag, raw) in self.rows {
            if let (Some(k), Some(v)) = (src_dict.get(name_id), decode_value(&src_dict, tag, raw)) {
                let u = (pair >> 32) as NodeId;
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "low 32 bits of packed (u, v) edge_pair_key store target NodeId"
                )]
                let w = pair as NodeId;
                dst.push(u, w, et, k, &v);
            }
        }
    }

    #[must_use]
    pub fn finish(mut self) -> EdgeAttrs {
        self.rows.sort_by_key(|r| (r.0, r.1, r.2));
        let mut deduped: Vec<(u64, u8, u32, u8, u64)> = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            if let Some(last) = deduped.last_mut()
                && last.0 == row.0
                && last.1 == row.1
                && last.2 == row.2
            {
                *last = row;
            } else {
                deduped.push(row);
            }
        }
        let n = deduped.len();
        let mut pairs = Vec::with_capacity(n);
        let mut etypes = Vec::with_capacity(n);
        let mut names = Vec::with_capacity(n);
        let mut tags = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        for (p, et, name, tag, val) in deduped {
            pairs.push(p);
            etypes.push(et);
            names.push(name);
            tags.push(tag);
            values.push(val);
        }
        EdgeAttrs {
            dict: self.dict.finish(),
            pairs: pairs.into(),
            etypes: etypes.into(),
            names: names.into(),
            tags: tags.into(),
            values: values.into(),
        }
    }
}

fn encode_value(dict: &mut StringDictBuilder, value: &AttrValue) -> (u8, u64) {
    match value {
        AttrValue::String(s) => (ValueTag::String as u8, u64::from(dict.intern(s))),
        AttrValue::Int(i) => (ValueTag::Int as u8, i.cast_unsigned()),
        AttrValue::Float(f) => (ValueTag::Float as u8, f.to_bits()),
        AttrValue::Bool(b) => (ValueTag::Bool as u8, u64::from(*b)),
    }
}

fn decode_value(dict: &StringDict, tag: u8, raw: u64) -> Option<AttrValue> {
    match ValueTag::from_u8(tag)? {
        ValueTag::String => {
            u32::try_from(raw).ok().and_then(|id| dict.get(id)).map(|s| AttrValue::String(s.to_string()))
        }
        ValueTag::Int => Some(AttrValue::Int(raw.cast_signed())),
        ValueTag::Float => Some(AttrValue::Float(f64::from_bits(raw))),
        ValueTag::Bool => Some(AttrValue::Bool(raw != 0)),
    }
}

/// Auto-parse a CSV cell string into a typed [`AttrValue`] (`bool`, `i64`, `f64`, or `String`).
#[must_use]
pub fn parse_attr_auto(raw: &str) -> AttrValue {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("true") {
        return AttrValue::Bool(true);
    }
    if s.eq_ignore_ascii_case("false") {
        return AttrValue::Bool(false);
    }
    // Preserve strings with leading zeros (like IDs / postal codes) as strings.
    let leading_zero = s.len() > 1 && s.starts_with('0') && !s.starts_with("0.");
    if !leading_zero {
        if let Ok(i) = s.parse::<i64>() {
            return AttrValue::Int(i);
        }
        if let Ok(f) = s.parse::<f64>()
            && f.is_finite()
        {
            return AttrValue::Float(f);
        }
    }
    AttrValue::String(s.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_and_edge_attrs_roundtrip() {
        let mut nb = NodeAttrsBuilder::new();
        nb.push(2, "country", &AttrValue::String("CA".into()));
        nb.push(2, "country", &AttrValue::String("US".into()));
        nb.push(2, "risk", &AttrValue::Float(0.85));
        nb.push(0, "active", &AttrValue::Bool(true));
        let na = nb.finish();

        assert_eq!(na.get(2, "country"), Some(AttrValue::String("US".into())));
        assert_eq!(na.get(2, "risk"), Some(AttrValue::Float(0.85)));
        assert_eq!(na.get(0, "active"), Some(AttrValue::Bool(true)));
        assert_eq!(na.get(1, "active"), None);

        let mut eb = EdgeAttrsBuilder::new();
        eb.push(1, 5, 0, "amount", &AttrValue::Int(42_000));
        eb.push(5, 1, 0, "amount", &AttrValue::Int(9_000));
        eb.push(1, 5, 2, "note", &AttrValue::String("other".into()));
        let ea = eb.finish();

        // Opposite-direction edges keep distinct attributes!
        assert_eq!(ea.get_directed(1, 5, 0, "amount"), Some(AttrValue::Int(42_000)));
        assert_eq!(ea.get_directed(5, 1, 0, "amount"), Some(AttrValue::Int(9_000)));
        assert_eq!(ea.get_all_oriented(1, 5, 0, true), vec![("amount".into(), AttrValue::Int(42_000))]);
        assert_eq!(ea.get_all_oriented(1, 5, 0, false), vec![("amount".into(), AttrValue::Int(9_000))]);
        assert_eq!(ea.get(1, 5, 2, "note"), Some(AttrValue::String("other".into())));
        assert_eq!(ea.get(5, 1, 2, "note"), Some(AttrValue::String("other".into())));
        assert_eq!(ea.get(1, 5, 1, "amount"), None);
    }

    #[test]
    fn default_builders_preserve_first_string() {
        let mut sb = StringDictBuilder::default();
        let id0 = sb.intern("alpha");
        let id1 = sb.intern("beta");
        let sd = sb.finish();
        assert_eq!(sd.get(id0), Some("alpha"));
        assert_eq!(sd.get(id1), Some("beta"));

        let mut nb = NodeAttrsBuilder::default();
        nb.push(0, "k", &AttrValue::from("v"));
        assert_eq!(nb.finish().get(0, "k"), Some(AttrValue::from("v")));

        let mut eb = EdgeAttrsBuilder::default();
        eb.push(0, 1, 0, "k", &AttrValue::from(7i64));
        assert_eq!(eb.finish().get_directed(0, 1, 0, "k"), Some(AttrValue::from(7i64)));
    }
}
