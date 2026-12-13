//! Human-readable and zero-dependency JSON formatters for CLI reports and diagnostics.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use crate::analytics::{CyclesResult, MeetResult, PprResult, ReachResult};
use crate::attrs::AttrValue;
use crate::components::Components;
use crate::enumerate::Enumerated;
use crate::expand::Neighbourhood;
use crate::graph::NodeId;
use crate::pack::SnapshotInfo;
use crate::schema::Schema;
use crate::search::{Path, SearchStats};
use crate::snapshot::Snapshot;
use crate::yen::{Ranked, YenStats};

/// Format a [`Path`] as a readable single-line chain for CLI output.
#[must_use]
pub fn render_path(snap: &Snapshot, path: &Path) -> String {
    render_path_with_attrs(snap, path, false)
}

/// Format a [`Path`] as a readable single-line chain, optionally appending node and edge
/// attributes when `include_attrs` is `true`.
#[must_use]
pub fn render_path_with_attrs(snap: &Snapshot, path: &Path, include_attrs: bool) -> String {
    if path.nodes.is_empty() {
        return "(empty path)".to_string();
    }
    let mut out = format!("[cost={:.4}, hops={}] ", path.cost, path.len());
    out.push_str(&snap.display_node(path.nodes[0]));
    if include_attrs {
        let na = snap.node_attrs.get_all(path.nodes[0]);
        if !na.is_empty() {
            out.push(' ');
            write_attrs_inline(&mut out, &na);
        }
    }
    for h in &path.hops {
        let et_name = snap.schema.edge_type_name(h.edge_type);
        let edge_label = if include_attrs {
            let ea = snap.edge_attrs.get_all_oriented(h.from, h.to, h.edge_type, h.forward);
            if ea.is_empty() {
                et_name.to_string()
            } else {
                let mut buf = format!("{et_name} ");
                write_attrs_inline(&mut buf, &ea);
                buf
            }
        } else {
            et_name.to_string()
        };
        let arrow = if h.forward { format!(" -[{edge_label}]-> ") } else { format!(" <-[{edge_label}]- ") };
        out.push_str(&arrow);
        out.push_str(&snap.display_node(h.to));
        if include_attrs {
            let na = snap.node_attrs.get_all(h.to);
            if !na.is_empty() {
                out.push(' ');
                write_attrs_inline(&mut out, &na);
            }
        }
    }
    out
}

/// Format a slice of `(key, value)` attributes inline as `{k=v, ...}`.
pub fn write_attrs_inline(out: &mut String, attrs: &[(String, AttrValue)]) {
    out.push('{');
    for (i, (k, v)) in attrs.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(k);
        out.push('=');
        match v {
            AttrValue::String(s) => out.push_str(s),
            AttrValue::Int(n) => {
                let _ = write!(out, "{n}");
            }
            AttrValue::Float(f) => {
                let _ = write!(out, "{f}");
            }
            AttrValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        }
    }
    out.push('}');
}

/// Format a [`Path`] as a JSON object string (zero external dependencies).
#[must_use]
pub fn path_to_json(snap: &Snapshot, path: &Path, include_attrs: bool) -> String {
    let mut out = String::new();
    let _ = write!(out, "{{\"cost\":{:.6},\"hops\":{},\"nodes\":[", path.cost, path.len());
    for (i, &n) in path.nodes.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_node_json(&mut out, snap, n, include_attrs);
    }
    out.push_str("],\"edges\":[");
    for (i, h) in path.hops.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let et_name = snap.schema.edge_type_name(h.edge_type);
        let _ = write!(
            out,
            "{{\"from\":{},\"to\":{},\"type\":{},\"forward\":{}",
            h.from,
            h.to,
            json_str(et_name),
            h.forward
        );
        if include_attrs {
            let attrs = snap.edge_attrs.get_all_oriented(h.from, h.to, h.edge_type, h.forward);
            if !attrs.is_empty() {
                out.push_str(",\"attrs\":");
                write_attrs_json(&mut out, &attrs);
            }
        }
        out.push('}');
    }
    out.push_str("]}");
    out
}

/// Format a [`Neighbourhood`] as a JSON object string.
#[must_use]
pub fn neighbourhood_to_json(snap: &Snapshot, n: &Neighbourhood, include_attrs: bool) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"nodeCount\":{},\"edgeCount\":{},\"truncated\":{},\"hubsHeld\":{},\"nodes\":[",
        n.nodes.len(),
        n.edges.len(),
        n.truncated,
        n.hubs_held
    );
    for (i, (&node, &hop)) in n.nodes.iter().zip(&n.hops).enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('{');
        let _ = write!(
            out,
            "\"id\":{},\"label\":{},\"key\":{},\"name\":{},\"degree\":{},\"hop\":{}",
            node,
            json_str(snap.schema.label_name(snap.graph.label(node))),
            json_str(snap.key_of(node)),
            json_str(snap.name_of(node)),
            snap.graph.degree(node),
            hop
        );
        if include_attrs {
            let attrs = snap.node_attrs.get_all(node);
            if !attrs.is_empty() {
                out.push_str(",\"attrs\":");
                write_attrs_json(&mut out, &attrs);
            }
        }
        out.push('}');
    }
    out.push_str("],\"edges\":[");
    for (i, &(u, v, et, u_to_v)) in n.edges.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let (from, to) = if u_to_v { (u, v) } else { (v, u) };
        let _ = write!(out, "{{\"from\":{},\"to\":{},\"type\":{}", from, to, json_str(snap.schema.edge_type_name(et)));
        if include_attrs {
            let attrs = snap.edge_attrs.get_all_directed(from, to, et);
            if !attrs.is_empty() {
                out.push_str(",\"attrs\":");
                write_attrs_json(&mut out, &attrs);
            }
        }
        out.push('}');
    }
    out.push_str("]}");
    out
}

/// Format [`SnapshotInfo`] as a human-readable summary.
#[must_use]
pub fn render_snapshot_info(info: &SnapshotInfo) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Snapshot format : RGRAPH01 v{}", info.format_version);
    let _ = writeln!(out, "Dataset         : {}", info.provenance.dataset);
    let _ = writeln!(out, "Created (unix)  : {}", info.provenance.created_at);
    #[expect(clippy::cast_precision_loss, reason = "human-readable MiB display tolerates f64 rounding")]
    let file_mib = info.file_bytes as f64 / (1024.0 * 1024.0);
    let _ = writeln!(out, "File size       : {} bytes ({file_mib:.2} MiB)", info.file_bytes);
    let _ = writeln!(out, "Nodes           : {}", info.provenance.node_count);
    let _ = writeln!(out, "Edges           : {}", info.provenance.edge_count);
    let _ = writeln!(out, "Sorted CSR      : {}", info.sorted_csr);
    let _ = writeln!(out, "Compressed CSR  : {}", info.compressed_csr);
    let _ = writeln!(out, "Checksum        : {}", info.checksum_algo.name());
    if let Some(hdr_cksum) = info.header_checksum {
        let _ = writeln!(out, "Header checksum : {hdr_cksum:#018x} (verified)");
    }
    if info.has_label_index {
        let _ = writeln!(out, "Label index     : compressed Roaring/bitpacked");
    }
    if !info.named_hot_cols.is_empty() {
        let _ = writeln!(out, "Named hot cols  : {}", info.named_hot_cols.len());
        for col in &info.named_hot_cols {
            let _ = writeln!(
                out,
                "  {} (scope={}, type={}, elems={})",
                col.name,
                col.scope.as_str(),
                col.col_type.as_str(),
                col.elem_len
            );
        }
    }
    let _ = writeln!(
        out,
        "Model           : alpha={}, tie_break_eps={}, symmetric={}",
        info.schema.degree_penalty_alpha,
        info.schema.tie_break_eps,
        info.schema.is_symmetric()
    );
    let _ = writeln!(out, "Labels ({}):", info.schema.labels.len());
    for l in &info.schema.labels {
        let _ = writeln!(out, "  [{}] {} (penalized={})", l.id, l.name, l.penalized);
    }
    let _ = writeln!(out, "Edge types ({}):", info.schema.edge_types.len());
    for e in &info.schema.edge_types {
        match e.reverse_weight {
            Some(rw) => {
                let _ = writeln!(
                    out,
                    "  [{}] {} (weight={}, reverse_weight={}, directed={})",
                    e.id, e.name, e.base_weight, rw, e.directed
                );
            }
            None => {
                let _ = writeln!(out, "  [{}] {} (weight={}, directed={})", e.id, e.name, e.base_weight, e.directed);
            }
        }
    }
    let _ = writeln!(out, "Profiles ({}):", info.schema.profiles.len());
    for p in &info.schema.profiles {
        let _ = writeln!(
            out,
            "  {} (dir={}, max_hops={}, cost_cap={}, hub_threshold={}, mass_limits={})",
            p.name,
            p.direction.as_str(),
            p.max_hops,
            p.default_cost_cap,
            p.hub_threshold,
            p.mass_limits.len()
        );
    }
    let _ = writeln!(out, "Sections ({}):", info.sections.len());
    for sec in &info.sections {
        if sec.elem_len > 0 {
            let _ = writeln!(
                out,
                "  {:<22} offset={:<10} elems={:<10} bytes={}",
                sec.kind.name(),
                sec.offset,
                sec.elem_len,
                sec.byte_len()
            );
        }
    }
    out
}

/// Format [`SnapshotInfo`] as a zero-dependency JSON object string.
#[must_use]
pub fn snapshot_info_to_json(info: &SnapshotInfo, verified: bool) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"formatVersion\":{},\"dataset\":{},\"createdAt\":{},\"fileBytes\":{},\"nodeCount\":{},\"edgeCount\":{},\"sortedCsr\":{},\"compressedCsr\":{},\"checksumAlgo\":{},\"headerChecksumVerified\":{},\"hasLabelIndex\":{},\"degreePenaltyAlpha\":{},\"tieBreakEps\":{},\"symmetric\":{},\"verified\":{},\"namedHotCols\":[",
        info.format_version,
        json_str(&info.provenance.dataset),
        info.provenance.created_at,
        info.file_bytes,
        info.provenance.node_count,
        info.provenance.edge_count,
        info.sorted_csr,
        info.compressed_csr,
        json_str(info.checksum_algo.name()),
        info.header_checksum.is_some(),
        info.has_label_index,
        info.schema.degree_penalty_alpha,
        info.schema.tie_break_eps,
        info.schema.is_symmetric(),
        verified
    );
    for (i, c) in info.named_hot_cols.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"name\":{},\"scope\":{},\"type\":{},\"elemLen\":{}}}",
            json_str(&c.name),
            json_str(c.scope.as_str()),
            json_str(c.col_type.as_str()),
            c.elem_len
        );
    }
    out.push_str("],\"labels\":[");
    for (i, l) in info.schema.labels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{{\"id\":{},\"name\":{},\"penalized\":{}}}", l.id, json_str(&l.name), l.penalized);
    }
    out.push_str("],\"edgeTypes\":[");
    for (i, e) in info.schema.edge_types.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"id\":{},\"name\":{},\"baseWeight\":{},\"directed\":{}",
            e.id,
            json_str(&e.name),
            e.base_weight,
            e.directed
        );
        if let Some(rw) = e.reverse_weight {
            let _ = write!(out, ",\"reverseWeight\":{rw}");
        }
        out.push('}');
    }
    out.push_str("],\"profiles\":[");
    for (i, p) in info.schema.profiles.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"name\":{},\"direction\":{},\"maxHops\":{},\"defaultCostCap\":{},\"hubThreshold\":{},\"exemptEndpoints\":{},\"massLimits\":{}}}",
            json_str(&p.name),
            json_str(p.direction.as_str()),
            p.max_hops,
            p.default_cost_cap,
            p.hub_threshold,
            p.exempt_endpoints,
            p.mass_limits.len()
        );
    }
    out.push_str("],\"sections\":[");
    for (i, sec) in info.sections.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"kind\":{},\"offset\":{},\"elemLen\":{},\"bytes\":{}}}",
            json_str(sec.kind.name()),
            sec.offset,
            sec.elem_len,
            sec.byte_len()
        );
    }
    out.push_str("]}");
    out
}

/// Format [`Components`] summary.
#[must_use]
pub fn render_components(snap: &Snapshot, comp: &Components, top: usize) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Components : {}", comp.count());
    let _ = writeln!(out, "Isolated   : {}", comp.isolated());
    let _ = writeln!(out, "Top {top} largest:");
    for (root, size) in comp.largest(top) {
        let _ = writeln!(out, "  size={size:<10} root={}", snap.display_node(root));
    }
    out
}

/// Format [`Components`] summary as a zero-dependency JSON object string.
#[must_use]
pub fn components_to_json(snap: &Snapshot, comp: &Components, top: usize, elapsed_ms: f64) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"componentCount\":{},\"isolated\":{},\"elapsedMs\":{elapsed_ms:.3},\"largest\":[",
        comp.count(),
        comp.isolated()
    );
    for (i, (root, size)) in comp.largest(top).into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{{\"root\":{},\"size\":{size}}}", node_to_json(snap, root, false));
    }
    out.push_str("]}");
    out
}

fn write_node_json(out: &mut String, snap: &Snapshot, node: u32, include_attrs: bool) {
    let _ = write!(
        out,
        "{{\"id\":{},\"label\":{},\"key\":{},\"name\":{},\"degree\":{}",
        node,
        json_str(snap.schema.label_name(snap.graph.label(node))),
        json_str(snap.key_of(node)),
        json_str(snap.name_of(node)),
        snap.graph.degree(node)
    );
    if include_attrs {
        let attrs = snap.node_attrs.get_all(node);
        if !attrs.is_empty() {
            out.push_str(",\"attrs\":");
            write_attrs_json(out, &attrs);
        }
    }
    out.push('}');
}

fn write_attrs_json(out: &mut String, attrs: &[(String, AttrValue)]) {
    out.push('{');
    for (i, (k, v)) in attrs.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&json_str(k));
        out.push(':');
        match v {
            AttrValue::String(s) => out.push_str(&json_str(s)),
            AttrValue::Int(n) => {
                let _ = write!(out, "{n}");
            }
            AttrValue::Float(f) => {
                if f.is_finite() {
                    let _ = write!(out, "{f}");
                } else {
                    out.push_str("null");
                }
            }
            AttrValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        }
    }
    out.push('}');
}

/// Escape a UTF-8 string into a JSON string literal.
#[must_use]
pub fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Format a single node and optional attributes as a JSON object string.
#[must_use]
pub fn node_to_json(snap: &Snapshot, node: NodeId, include_attrs: bool) -> String {
    let mut out = String::new();
    write_node_json(&mut out, snap, node, include_attrs);
    out
}

/// Format a list of nodes as a JSON array string.
#[must_use]
pub fn nodes_to_json(snap: &Snapshot, nodes: &[NodeId], include_attrs: bool) -> String {
    let mut out = String::from("[");
    for (i, &node) in nodes.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_node_json(&mut out, snap, node, include_attrs);
    }
    out.push(']');
    out
}

/// Format a [`Schema`] as a zero-dependency JSON object string.
#[must_use]
pub fn schema_to_json(schema: &Schema) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"degreePenaltyAlpha\":{},\"tieBreakEps\":{},\"symmetric\":{},\"labels\":[",
        schema.degree_penalty_alpha,
        schema.tie_break_eps,
        schema.is_symmetric()
    );
    for (i, l) in schema.labels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{{\"id\":{},\"name\":{},\"penalized\":{}}}", l.id, json_str(&l.name), l.penalized);
    }
    out.push_str("],\"edgeTypes\":[");
    for (i, e) in schema.edge_types.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"id\":{},\"name\":{},\"baseWeight\":{},\"directed\":{}",
            e.id,
            json_str(&e.name),
            e.base_weight,
            e.directed
        );
        if let Some(rw) = e.reverse_weight {
            let _ = write!(out, ",\"reverseWeight\":{rw}");
        }
        out.push('}');
    }
    out.push_str("],\"profiles\":[");
    for (i, p) in schema.profiles.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"name\":{},\"direction\":{},\"maxHops\":{},\"defaultCostCap\":{},\"hubThreshold\":{},\"exemptEndpoints\":{},\"allowedTypes\":{},\"massLimits\":{}}}",
            json_str(&p.name),
            json_str(p.direction.as_str()),
            p.max_hops,
            p.default_cost_cap,
            p.hub_threshold,
            p.exempt_endpoints,
            p.allowed_types,
            p.mass_limits.len()
        );
    }
    out.push_str("]}");
    out
}

/// Format an in-memory or mapped [`Snapshot`]'s metadata summary as a JSON object string.
#[must_use]
pub fn snapshot_summary_to_json(snap: &Snapshot) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"version\":{},\"dataset\":{},\"createdAt\":{},\"nodeCount\":{},\"edgeCount\":{},\"arcCount\":{},\"mappedBytes\":{},\"hotBytes\":{},\"totalBytes\":{},\"ownedBytes\":{},\"schema\":{}}}",
        json_str(crate::VERSION),
        json_str(&snap.provenance.dataset),
        snap.provenance.created_at,
        snap.provenance.node_count,
        snap.provenance.edge_count,
        snap.graph.arc_count(),
        snap.mapped_bytes(),
        snap.hot_bytes(),
        snap.total_bytes(),
        snap.owned_bytes(),
        schema_to_json(&snap.schema)
    );
    out
}

fn write_search_stats_json(out: &mut String, stats: &SearchStats) {
    let _ = write!(
        out,
        "{{\"settled\":{},\"relaxed\":{},\"rounds\":{},\"cancelled\":{}}}",
        stats.settled, stats.relaxed, stats.rounds, stats.cancelled
    );
}

/// Format a [`crate::query::PairQuery`] result as a JSON object string.
#[must_use]
pub fn pair_to_json(snap: &Snapshot, path: Option<&Path>, stats: &SearchStats, include_attrs: bool) -> String {
    let mut out = String::from("{\"found\":");
    match path {
        Some(p) => {
            out.push_str("true,\"path\":");
            out.push_str(&path_to_json(snap, p, include_attrs));
        }
        None => {
            out.push_str("false,\"path\":null");
        }
    }
    out.push_str(",\"stats\":");
    write_search_stats_json(&mut out, stats);
    out.push('}');
    out
}

/// Format a Yen's *k*-shortest-paths result as a JSON object string.
#[must_use]
pub fn yen_to_json(snap: &Snapshot, paths: &[Ranked], stats: &YenStats, include_attrs: bool) -> String {
    let mut out = String::from("{\"paths\":[");
    for (i, ranked) in paths.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&path_to_json(snap, &ranked.path, include_attrs));
    }
    let _ = write!(
        out,
        "],\"stats\":{{\"spurSearches\":{},\"candidates\":{},\"rejected\":{},\"settled\":{},\"relaxed\":{},\"budgetExhausted\":{},\"pathLost\":{},\"cancelled\":{}}}}}",
        stats.spur_searches,
        stats.candidates,
        stats.rejected,
        stats.settled,
        stats.relaxed,
        stats.budget_exhausted,
        stats.path_lost,
        stats.cancelled
    );
    out
}

/// Format an [`Enumerated`] path-enumeration result as a JSON object string.
#[must_use]
pub fn enumerated_to_json(snap: &Snapshot, en: &Enumerated, include_attrs: bool) -> String {
    let mut out = String::from("{\"paths\":[");
    for (i, path) in en.paths.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&path_to_json(snap, path, include_attrs));
    }
    let _ = write!(
        out,
        "],\"truncated\":{},\"cancelled\":{},\"relaxed\":{},\"rejected\":{}}}",
        en.truncated, en.cancelled, en.relaxed, en.rejected
    );
    out
}

/// Format a [`ReachResult`] as a JSON object string.
#[must_use]
pub fn reach_to_json(snap: &Snapshot, reach: &ReachResult, include_attrs: bool) -> String {
    let mut out = String::from("{\"entries\":[");
    for (i, entry) in reach.entries.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"node\":");
        write_node_json(&mut out, snap, entry.node, include_attrs);
        let _ = write!(out, ",\"cost\":{:.6},\"hops\":{}}}", entry.cost, entry.hops);
    }
    let _ = write!(out, "],\"totalReached\":{},\"truncated\":{},\"stats\":", reach.total_reached, reach.truncated);
    write_search_stats_json(&mut out, &reach.stats);
    out.push('}');
    out
}

/// Format a [`MeetResult`] as a JSON object string.
#[must_use]
pub fn meet_to_json(snap: &Snapshot, meet: &MeetResult, include_attrs: bool) -> String {
    let mut out = String::from("{\"bridges\":[");
    for (i, bridge) in meet.bridges.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"node\":");
        write_node_json(&mut out, snap, bridge.node, include_attrs);
        let _ = write!(
            out,
            ",\"seedsReached\":{},\"totalCost\":{:.6},\"maxCost\":{:.6},\"maxHops\":{},\"legs\":[",
            bridge.seeds_reached, bridge.total_cost, bridge.max_cost, bridge.max_hops
        );
        for (j, &(seed, cost, hops)) in bridge.legs.iter().enumerate() {
            if j > 0 {
                out.push(',');
            }
            let _ = write!(out, "{{\"seed\":{seed},\"cost\":{cost:.6},\"hops\":{hops}}}");
        }
        out.push_str("]}");
    }
    let _ = write!(out, "],\"totalCandidates\":{},\"stats\":", meet.total_candidates);
    write_search_stats_json(&mut out, &meet.stats);
    out.push('}');
    out
}

/// Format a [`CyclesResult`] as a JSON object string.
#[must_use]
pub fn cycles_to_json(snap: &Snapshot, cycles: &CyclesResult, include_attrs: bool) -> String {
    let mut out = String::from("{\"cycles\":[");
    for (i, path) in cycles.cycles.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&path_to_json(snap, path, include_attrs));
    }
    let _ = write!(
        out,
        "],\"truncated\":{},\"cancelled\":{},\"relaxed\":{}}}",
        cycles.truncated, cycles.cancelled, cycles.relaxed
    );
    out
}

/// Format a [`PprResult`] as a JSON object string.
#[must_use]
pub fn ppr_to_json(snap: &Snapshot, ppr: &PprResult, include_attrs: bool) -> String {
    let mut out = String::from("{\"scores\":[");
    for (i, &(node, score)) in ppr.scores.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"node\":");
        write_node_json(&mut out, snap, node, include_attrs);
        let _ = write!(out, ",\"score\":{score:.8}}}");
    }
    let _ = write!(
        out,
        "],\"pushes\":{},\"residualSum\":{:.8},\"cancelled\":{}}}",
        ppr.pushes, ppr.residual_sum, ppr.cancelled
    );
    out
}

fn dot_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' | '\r' => out.push(' '),
            c => out.push(c),
        }
    }
    out
}

fn edge_is_directed(snap: &Snapshot, et: u8) -> bool {
    snap.schema.edge_types.iter().find(|e| e.id == et).is_some_and(|e| e.directed)
}

fn mermaid_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push('\''),
            '\n' | '\r' => out.push(' '),
            '|' => out.push('/'),
            '[' => out.push('('),
            ']' => out.push(')'),
            '#' => out.push_str("No."),
            ';' => out.push(','),
            c => out.push(c),
        }
    }
    out
}

/// Render one or more [`Path`]s as a `GraphViz` `.dot` digraph.
///
/// Undirected edge types are rendered with `dir=none` inside `digraph rgraph` so mixed
/// directed/undirected graphs remain syntactically valid for `dot`.
#[must_use]
pub fn paths_to_dot(snap: &Snapshot, paths: &[Path]) -> String {
    let mut nodes: BTreeSet<NodeId> = BTreeSet::new();
    let mut edges: BTreeSet<(NodeId, NodeId, u8)> = BTreeSet::new();
    for p in paths {
        for &n in &p.nodes {
            nodes.insert(n);
        }
        for h in &p.hops {
            let directed = edge_is_directed(snap, h.edge_type);
            let (u, v) = if directed {
                if h.forward { (h.from, h.to) } else { (h.to, h.from) }
            } else {
                (h.from.min(h.to), h.from.max(h.to))
            };
            edges.insert((u, v, h.edge_type));
        }
    }
    let mut out = String::from("digraph rgraph {\n  rankdir=LR;\n  node [shape=box, style=rounded];\n");
    for n in nodes {
        let label = dot_escape(&snap.display_node(n));
        let _ = writeln!(out, "  n{n} [label=\"{label}\"];");
    }
    for (u, v, et) in edges {
        let et_name = dot_escape(snap.schema.edge_type_name(et));
        if edge_is_directed(snap, et) {
            let _ = writeln!(out, "  n{u} -> n{v} [label=\"{et_name}\"];");
        } else {
            let _ = writeln!(out, "  n{u} -> n{v} [label=\"{et_name}\", dir=none];");
        }
    }
    out.push_str("}\n");
    out
}

/// Render a [`Neighbourhood`] as a `GraphViz` `.dot` digraph.
#[must_use]
pub fn neighbourhood_to_dot(snap: &Snapshot, n: &Neighbourhood) -> String {
    let mut out = String::from("digraph rgraph {\n  rankdir=LR;\n  node [shape=box, style=rounded];\n");
    for (&id, &hop) in n.nodes.iter().zip(&n.hops) {
        let label = dot_escape(&snap.display_node(id));
        let _ = writeln!(out, "  n{id} [label=\"{label}\\n(hop {hop})\"];");
    }
    for &(u, v, et, u_to_v) in &n.edges {
        let (from, to) = if u_to_v { (u, v) } else { (v, u) };
        let et_name = dot_escape(snap.schema.edge_type_name(et));
        if edge_is_directed(snap, et) {
            let _ = writeln!(out, "  n{from} -> n{to} [label=\"{et_name}\"];");
        } else {
            let _ = writeln!(out, "  n{from} -> n{to} [label=\"{et_name}\", dir=none];");
        }
    }
    out.push_str("}\n");
    out
}

/// Render one or more [`Path`]s as a Mermaid flowchart (`graph LR`) ready for Markdown / GitHub.
///
/// Directed edge types emit `-->|TYPE|`; undirected edge types emit `---|TYPE|`.
#[must_use]
pub fn paths_to_mermaid(snap: &Snapshot, paths: &[Path]) -> String {
    let mut nodes: BTreeSet<NodeId> = BTreeSet::new();
    let mut edges: BTreeSet<(NodeId, NodeId, u8)> = BTreeSet::new();
    for p in paths {
        for &n in &p.nodes {
            nodes.insert(n);
        }
        for h in &p.hops {
            let directed = edge_is_directed(snap, h.edge_type);
            let (u, v) = if directed {
                if h.forward { (h.from, h.to) } else { (h.to, h.from) }
            } else {
                (h.from.min(h.to), h.from.max(h.to))
            };
            edges.insert((u, v, h.edge_type));
        }
    }
    let mut out = String::from("graph LR\n");
    for n in nodes {
        let label = mermaid_escape(&snap.display_node(n));
        let _ = writeln!(out, "  n{n}[\"{label}\"]");
    }
    for (u, v, et) in edges {
        let et_name = mermaid_escape(snap.schema.edge_type_name(et));
        if edge_is_directed(snap, et) {
            let _ = writeln!(out, "  n{u} -->|{et_name}| n{v}");
        } else {
            let _ = writeln!(out, "  n{u} ---|{et_name}| n{v}");
        }
    }
    out
}

/// Render a [`Neighbourhood`] as a Mermaid flowchart (`graph LR`).
#[must_use]
pub fn neighbourhood_to_mermaid(snap: &Snapshot, n: &Neighbourhood) -> String {
    let mut out = String::from("graph LR\n");
    for &id in &n.nodes {
        let label = mermaid_escape(&snap.display_node(id));
        let _ = writeln!(out, "  n{id}[\"{label}\"]");
    }
    for &(u, v, et, u_to_v) in &n.edges {
        let (from, to) = if u_to_v { (u, v) } else { (v, u) };
        let et_name = mermaid_escape(snap.schema.edge_type_name(et));
        if edge_is_directed(snap, et) {
            let _ = writeln!(out, "  n{from} -->|{et_name}| n{to}");
        } else {
            let _ = writeln!(out, "  n{from} ---|{et_name}| n{to}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attrs::{EdgeAttrs, NodeAttrs};
    use crate::graph::build_csr;
    use crate::schema::Schema;
    use crate::search::Hop;
    use crate::snapshot::Provenance;

    #[test]
    fn mermaid_escaping_and_directed_vs_undirected_links() {
        let escaped = mermaid_escape("Acme [HQ] #42; \"alpha\"|beta\nnext");
        assert!(!escaped.contains('['), "{escaped}");
        assert!(!escaped.contains(']'), "{escaped}");
        assert!(!escaped.contains('#'), "{escaped}");
        assert!(!escaped.contains(';'), "{escaped}");
        assert!(!escaped.contains('|'), "{escaped}");
        assert!(!escaped.contains('"'), "{escaped}");

        let mut s = Schema::new(0.0);
        let p = s.add_label("Person", false).unwrap();
        let knows = s.add_edge_type("KNOWS", 1.0, false).unwrap();
        let owns = s.add_edge_type("OWNS", 1.0, true).unwrap();
        let g = build_csr(&s, 3, vec![p; 3], &[(0, 1, knows, None), (1, 2, owns, None)], None);
        let prov = Provenance { node_count: 3, edge_count: 2, created_at: 0, dataset: "rep".into() };
        let snap = Snapshot::from_parts(
            s,
            prov,
            g,
            NodeAttrs::default(),
            EdgeAttrs::default(),
            &["a".into(), "b".into(), "c".into()],
            &["Alice [1] #2;".into(), "Bob".into(), "Corp".into()],
        );
        let path = Path {
            nodes: vec![0, 1, 2],
            hops: vec![
                Hop { from: 0, to: 1, edge_type: knows, forward: true },
                Hop { from: 1, to: 2, edge_type: owns, forward: true },
            ],
            cost: 2.0,
        };

        let mmd = paths_to_mermaid(&snap, std::slice::from_ref(&path));
        assert!(mmd.contains("n0 ---|KNOWS| n1"), "{mmd}");
        assert!(mmd.contains("n1 -->|OWNS| n2"), "{mmd}");
        assert!(!mmd.contains('#') && !mmd.contains(';'), "{mmd}");

        let dot = paths_to_dot(&snap, &[path]);
        assert!(dot.starts_with("digraph rgraph {"), "{dot}");
        assert!(dot.contains("n0 -> n1 [label=\"KNOWS\", dir=none];"), "{dot}");
        assert!(dot.contains("n1 -> n2 [label=\"OWNS\"];"), "{dot}");
    }
}
