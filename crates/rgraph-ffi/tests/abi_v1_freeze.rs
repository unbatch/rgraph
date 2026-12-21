//! C-ABI v1 freeze guard verifying every one of the 39 exported `rgraph_*` symbols in
//! `crates/rgraph-ffi/include/rgraph.h` and their Rust `extern "C"` signatures remain intact.

use std::collections::BTreeMap;
use std::ffi::c_char;

use rgraph_ffi::{RGRAPH_ABI_VERSION, RgraphCancelToken, RgraphSearcher, RgraphSnapshot, rgraph_abi_version};

const HEADER: &str = include_str!("../include/rgraph.h");

/// Strip `/* ... */` and `// ...` comments from a C header without losing line structure.
fn strip_c_comments(src: &str) -> String {
    let bytes = src.as_bytes();
    let mut out = String::with_capacity(src.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                if bytes[i] == b'\n' {
                    out.push('\n');
                }
                i += 1;
            }
            i = (i + 2).min(bytes.len());
        } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else {
            out.push(bytes[i] as char);
            i += 1;
        }
    }
    out
}

/// Normalize whitespace and pointer spacing in a single C function declaration.
fn normalize_c_decl(raw: &str) -> String {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let without_attr = collapsed.strip_prefix("RGRAPH_WARN_UNUSED ").unwrap_or(&collapsed);
    without_attr
        .replace(" (", "(")
        .replace("( ", "(")
        .replace(" )", ")")
        .replace(" ,", ",")
        .replace("* ", "*")
        .trim()
        .to_string()
}

/// Parse all `rgraph_*` function prototypes from `include/rgraph.h` into `symbol -> normalized_decl`.
fn parse_header_prototypes(header: &str) -> BTreeMap<String, String> {
    let stripped = strip_c_comments(header);
    // Drop preprocessor lines (`#...`) and `extern "C" {` / `}` braces.
    let mut code = String::with_capacity(stripped.len());
    for line in stripped.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty()
            || trimmed.starts_with('#')
            || trimmed == "extern \"C\" {"
            || trimmed == "}"
            || trimmed.starts_with("typedef ")
        {
            continue;
        }
        code.push_str(trimmed);
        code.push(' ');
    }

    let mut protos = BTreeMap::new();
    for stmt in code.split(';') {
        let s = stmt.trim();
        if s.is_empty() || s.starts_with("typedef ") || s.contains('{') || s.contains('}') {
            continue;
        }
        let Some(open_paren) = s.find('(') else {
            continue;
        };
        let prefix = s[..open_paren].trim();
        let sym_start = prefix.rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).map_or(0, |idx| idx + 1);
        let sym = &prefix[sym_start..];
        if !sym.starts_with("rgraph_") {
            continue;
        }
        let norm = normalize_c_decl(s);
        let prev = protos.insert(sym.to_string(), norm);
        assert!(prev.is_none(), "duplicate C-ABI declaration for symbol {sym}");
    }
    protos
}

#[test]
#[expect(clippy::too_many_lines, reason = "explicitly lists all 39 frozen C-ABI v1 prototypes")]
fn header_contains_exact_39_frozen_v1_symbols_and_signatures() {
    assert_eq!(RGRAPH_ABI_VERSION, 1);
    assert_eq!(rgraph_abi_version(), 1);
    assert!(HEADER.contains("#define RGRAPH_ABI_VERSION 1u"));
    assert!(HEADER.contains("#define RGRAPH_VERIFY_STRUCTURAL 0u"));
    assert!(HEADER.contains("#define RGRAPH_VERIFY_FULL 1u"));
    assert!(HEADER.contains("#define RGRAPH_VERIFY_HEADER_ONLY 2u"));
    assert!(HEADER.contains("RGRAPH_VERIFY_MODE_STRUCTURAL = 0"));
    assert!(HEADER.contains("RGRAPH_VERIFY_MODE_FULL = 1"));
    assert!(HEADER.contains("RGRAPH_VERIFY_MODE_HEADER_ONLY = 2"));

    let expected: &[(&str, &str)] = &[
        // ABI & Error Handling (3)
        ("rgraph_abi_version", "uint32_t rgraph_abi_version(void)"),
        ("rgraph_last_error", "const char *rgraph_last_error(void)"),
        ("rgraph_free_string", "void rgraph_free_string(char *ptr)"),
        // Snapshot Lifecycle (8)
        ("rgraph_snapshot_open", "RgraphSnapshot *rgraph_snapshot_open(const char *path, uint8_t verify)"),
        (
            "rgraph_snapshot_open_with_mode",
            "RgraphSnapshot *rgraph_snapshot_open_with_mode(const char *path, uint8_t verify_mode)",
        ),
        (
            "rgraph_snapshot_open_bytes",
            "RgraphSnapshot *rgraph_snapshot_open_bytes(const uint8_t *data, size_t len, uint8_t verify)",
        ),
        ("rgraph_snapshot_warm", "void rgraph_snapshot_warm(const RgraphSnapshot *snap)"),
        ("rgraph_snapshot_warm_hybrid", "void rgraph_snapshot_warm_hybrid(const RgraphSnapshot *snap)"),
        ("rgraph_snapshot_close", "void rgraph_snapshot_close(RgraphSnapshot *snap)"),
        ("rgraph_snapshot_node_count", "uint32_t rgraph_snapshot_node_count(const RgraphSnapshot *snap)"),
        ("rgraph_snapshot_edge_count", "uint64_t rgraph_snapshot_edge_count(const RgraphSnapshot *snap)"),
        // Metadata & Node Lookup (5)
        ("rgraph_snapshot_info_json", "char *rgraph_snapshot_info_json(const RgraphSnapshot *snap)"),
        ("rgraph_snapshot_schema_json", "char *rgraph_snapshot_schema_json(const RgraphSnapshot *snap)"),
        (
            "rgraph_snapshot_resolve_ref",
            "int64_t rgraph_snapshot_resolve_ref(const RgraphSnapshot *snap, const char *spec)",
        ),
        (
            "rgraph_snapshot_node_json",
            "char *rgraph_snapshot_node_json(const RgraphSnapshot *snap, uint32_t node_id, uint8_t include_attrs)",
        ),
        (
            "rgraph_snapshot_search_nodes_json",
            "char *rgraph_snapshot_search_nodes_json(const RgraphSnapshot *snap, const char *query, const char *label, uint32_t limit, uint8_t sort_by_degree, uint8_t include_attrs, const RgraphCancelToken *cancel)",
        ),
        // CDC Delta Overlay (3)
        (
            "rgraph_snapshot_delta_apply_json",
            "char *rgraph_snapshot_delta_apply_json(const RgraphSnapshot *snap, const char *delta_json)",
        ),
        ("rgraph_snapshot_delta_stats_json", "char *rgraph_snapshot_delta_stats_json(const RgraphSnapshot *snap)"),
        ("rgraph_snapshot_delta_clear", "int32_t rgraph_snapshot_delta_clear(const RgraphSnapshot *snap)"),
        // Searcher Arena (7)
        ("rgraph_searcher_new", "RgraphSearcher *rgraph_searcher_new(uint32_t node_count)"),
        ("rgraph_searcher_free", "void rgraph_searcher_free(RgraphSearcher *searcher)"),
        (
            "rgraph_searcher_set_allow_dense_spill",
            "void rgraph_searcher_set_allow_dense_spill(RgraphSearcher *sc, uint8_t allow)",
        ),
        (
            "rgraph_searcher_set_sparse_max_cap",
            "void rgraph_searcher_set_sparse_max_cap(RgraphSearcher *sc, size_t cap)",
        ),
        (
            "rgraph_searcher_set_max_dense_bytes",
            "void rgraph_searcher_set_max_dense_bytes(RgraphSearcher *sc, size_t max_bytes)",
        ),
        ("rgraph_searcher_release", "void rgraph_searcher_release(RgraphSearcher *sc)"),
        ("rgraph_searcher_resident_bytes", "size_t rgraph_searcher_resident_bytes(const RgraphSearcher *sc)"),
        // Cooperative Cancellation (3)
        ("rgraph_cancel_new", "RgraphCancelToken *rgraph_cancel_new(void)"),
        ("rgraph_cancel_trigger", "void rgraph_cancel_trigger(const RgraphCancelToken *cancel)"),
        ("rgraph_cancel_free", "void rgraph_cancel_free(RgraphCancelToken *cancel)"),
        // Graph Queries (10)
        (
            "rgraph_pair_json",
            "char *rgraph_pair_json(const RgraphSnapshot *snap, RgraphSearcher *searcher, uint32_t source, uint32_t target, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_yens_json",
            "char *rgraph_yens_json(const RgraphSnapshot *snap, RgraphSearcher *searcher, uint32_t source, uint32_t target, uint32_t k, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_shortest_json",
            "char *rgraph_shortest_json(const RgraphSnapshot *snap, uint32_t source, uint32_t target, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_pattern_json",
            "char *rgraph_pattern_json(const RgraphSnapshot *snap, uint32_t source, uint32_t target, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_expand_json",
            "char *rgraph_expand_json(const RgraphSnapshot *snap, uint32_t source, uint8_t depth, uint32_t limit, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_reach_json",
            "char *rgraph_reach_json(const RgraphSnapshot *snap, RgraphSearcher *searcher, uint32_t source, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_meet_json",
            "char *rgraph_meet_json(const RgraphSnapshot *snap, RgraphSearcher *searcher, const uint32_t *seeds, size_t seed_len, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_cycles_json",
            "char *rgraph_cycles_json(const RgraphSnapshot *snap, uint32_t seed, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_ppr_json",
            "char *rgraph_ppr_json(const RgraphSnapshot *snap, const uint32_t *seeds, size_t seed_len, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
        (
            "rgraph_components_json",
            "char *rgraph_components_json(const RgraphSnapshot *snap, uint32_t top, const char *opts_json, const RgraphCancelToken *cancel)",
        ),
    ];

    assert_eq!(expected.len(), 39);
    let parsed = parse_header_prototypes(HEADER);
    assert_eq!(
        parsed.len(),
        39,
        "expected exactly 39 frozen C-ABI v1 symbols in include/rgraph.h, found {}",
        parsed.len()
    );

    for &(sym, expected_sig) in expected {
        let actual = parsed.get(sym).unwrap_or_else(|| panic!("missing frozen C-ABI v1 symbol '{sym}' in rgraph.h"));
        assert_eq!(actual, expected_sig, "C-ABI v1 signature drift detected for '{sym}'");
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "compile-time pins all 39 Rust extern C function pointer signatures")]
fn rust_ffi_exports_match_all_39_v1_signatures_at_compile_time() {
    // Compile-time verification (zero unsafe!) that every Rust `extern "C"` export matches the
    // frozen v1 C-ABI signature exactly. Any accidental change fails to compile.
    let _: extern "C" fn() -> u32 = rgraph_ffi::rgraph_abi_version;
    let _: extern "C" fn() -> *const c_char = rgraph_ffi::rgraph_last_error;
    let _: unsafe extern "C" fn(*mut c_char) = rgraph_ffi::rgraph_free_string;

    let _: unsafe extern "C" fn(*const c_char, u8) -> *mut RgraphSnapshot = rgraph_ffi::rgraph_snapshot_open;
    let _: unsafe extern "C" fn(*const c_char, u8) -> *mut RgraphSnapshot = rgraph_ffi::rgraph_snapshot_open_with_mode;
    let _: unsafe extern "C" fn(*const u8, usize, u8) -> *mut RgraphSnapshot = rgraph_ffi::rgraph_snapshot_open_bytes;
    let _: unsafe extern "C" fn(*const RgraphSnapshot) = rgraph_ffi::rgraph_snapshot_warm;
    let _: unsafe extern "C" fn(*const RgraphSnapshot) = rgraph_ffi::rgraph_snapshot_warm_hybrid;
    let _: unsafe extern "C" fn(*mut RgraphSnapshot) = rgraph_ffi::rgraph_snapshot_close;
    let _: unsafe extern "C" fn(*const RgraphSnapshot) -> u32 = rgraph_ffi::rgraph_snapshot_node_count;
    let _: unsafe extern "C" fn(*const RgraphSnapshot) -> u64 = rgraph_ffi::rgraph_snapshot_edge_count;

    let _: unsafe extern "C" fn(*const RgraphSnapshot) -> *mut c_char = rgraph_ffi::rgraph_snapshot_info_json;
    let _: unsafe extern "C" fn(*const RgraphSnapshot) -> *mut c_char = rgraph_ffi::rgraph_snapshot_schema_json;
    let _: unsafe extern "C" fn(*const RgraphSnapshot, *const c_char) -> i64 = rgraph_ffi::rgraph_snapshot_resolve_ref;
    let _: unsafe extern "C" fn(*const RgraphSnapshot, u32, u8) -> *mut c_char = rgraph_ffi::rgraph_snapshot_node_json;
    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        *const c_char,
        *const c_char,
        u32,
        u8,
        u8,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_snapshot_search_nodes_json;

    let _: unsafe extern "C" fn(*const RgraphSnapshot, *const c_char) -> *mut c_char =
        rgraph_ffi::rgraph_snapshot_delta_apply_json;
    let _: unsafe extern "C" fn(*const RgraphSnapshot) -> *mut c_char = rgraph_ffi::rgraph_snapshot_delta_stats_json;
    let _: unsafe extern "C" fn(*const RgraphSnapshot) -> i32 = rgraph_ffi::rgraph_snapshot_delta_clear;

    let _: extern "C" fn(u32) -> *mut RgraphSearcher = rgraph_ffi::rgraph_searcher_new;
    let _: unsafe extern "C" fn(*mut RgraphSearcher) = rgraph_ffi::rgraph_searcher_free;
    let _: unsafe extern "C" fn(*mut RgraphSearcher, u8) = rgraph_ffi::rgraph_searcher_set_allow_dense_spill;
    let _: unsafe extern "C" fn(*mut RgraphSearcher, usize) = rgraph_ffi::rgraph_searcher_set_sparse_max_cap;
    let _: unsafe extern "C" fn(*mut RgraphSearcher, usize) = rgraph_ffi::rgraph_searcher_set_max_dense_bytes;
    let _: unsafe extern "C" fn(*mut RgraphSearcher) = rgraph_ffi::rgraph_searcher_release;
    let _: unsafe extern "C" fn(*const RgraphSearcher) -> usize = rgraph_ffi::rgraph_searcher_resident_bytes;

    let _: extern "C" fn() -> *mut RgraphCancelToken = rgraph_ffi::rgraph_cancel_new;
    let _: unsafe extern "C" fn(*const RgraphCancelToken) = rgraph_ffi::rgraph_cancel_trigger;
    let _: unsafe extern "C" fn(*mut RgraphCancelToken) = rgraph_ffi::rgraph_cancel_free;

    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        *mut RgraphSearcher,
        u32,
        u32,
        *const c_char,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_pair_json;
    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        *mut RgraphSearcher,
        u32,
        u32,
        u32,
        *const c_char,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_yens_json;
    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        u32,
        u32,
        *const c_char,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_shortest_json;
    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        u32,
        u32,
        *const c_char,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_pattern_json;
    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        u32,
        u8,
        u32,
        *const c_char,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_expand_json;
    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        *mut RgraphSearcher,
        u32,
        *const c_char,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_reach_json;
    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        *mut RgraphSearcher,
        *const u32,
        usize,
        *const c_char,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_meet_json;
    let _: unsafe extern "C" fn(*const RgraphSnapshot, u32, *const c_char, *const RgraphCancelToken) -> *mut c_char =
        rgraph_ffi::rgraph_cycles_json;
    let _: unsafe extern "C" fn(
        *const RgraphSnapshot,
        *const u32,
        usize,
        *const c_char,
        *const RgraphCancelToken,
    ) -> *mut c_char = rgraph_ffi::rgraph_ppr_json;
    let _: unsafe extern "C" fn(*const RgraphSnapshot, u32, *const c_char, *const RgraphCancelToken) -> *mut c_char =
        rgraph_ffi::rgraph_components_json;
}
