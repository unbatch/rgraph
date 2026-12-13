//! `rgraph-core` — minimal-dependency mmap CSR engine (depends only on optional `memmap2`,
//! zero dependencies with `--no-default-features` for `wasm32`) for hop-constrained weighted
//! shortest paths, Yen's `k`-shortest paths, hop-bounded path enumeration, induced neighbourhood
//! expansion, and weakly connected components on 100M+ node graphs.
//!
//! # Quick example
//!
//! ```
//! use rgraph_core::graph::{NoopPathFilter, build_csr};
//! use rgraph_core::schema::{Direction, Schema};
//! use rgraph_core::search::Searcher;
//! use rgraph_core::yen;
//!
//! let mut schema = Schema::new(0.5);
//! let person = schema.add_label("Person", false)?;
//! let knows = schema.add_edge_type("KNOWS", 1.0, false)?;
//!
//! let graph = build_csr(
//!     &schema,
//!     4,
//!     vec![person; 4],
//!     &[(0, 1, knows, None), (1, 3, knows, None), (0, 2, knows, None), (2, 3, knows, None)],
//!     None,
//! );
//! let view = graph.view(schema.all_edge_types_mask(), 1000, Direction::Undirected);
//! let mut searcher = Searcher::new(graph.node_count());
//! let (paths, _stats) = yen::run(&mut searcher, view, &NoopPathFilter, 0, 3, 2, 10.0, 4, 20);
//! assert_eq!(paths.len(), 2);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

pub mod accel;
pub mod analytics;
pub mod attrs;
pub(crate) mod bin_read;
pub mod components;
pub(crate) mod csr_codec;
pub mod delta;
pub mod engine;
pub mod enumerate;
pub mod expand;
pub mod external_build;
pub mod graph;
pub mod hash;
pub mod hot_cols;
pub mod ingest;
pub mod label_index;
pub mod pack;
pub mod query;
pub mod region;
pub mod report;
pub mod schema;
pub mod search;
pub mod snapshot;
pub mod temporal;
pub mod yen;

pub use accel::{AccelScratch, ProfileAccelerator};
pub use attrs::AttrValue;
pub use components::{ComponentSummary, Components};
pub use delta::{DeltaArc, DeltaEdge, DeltaError, DeltaLimits, DeltaOverlay, DeltaStats};
pub use engine::{
    DeltaAddEdgeSpec, DeltaDeleteEdgeSpec, DeltaMutation, DeltaPatchNodeSpec, EngineError, HopStageSpec,
    HydratedExpandEdge, HydratedExpandNode, HydratedHop, HydratedNeighbourhood, HydratedNode, HydratedPath,
    NamedHotBoundSpec, NamedHotPredicateSpec, QueryEngine, QuerySpec, ResolvedQuery, delta_stats_to_json,
};
pub use enumerate::Enumerated;
pub use expand::Neighbourhood;
pub use external_build::{
    ChunkedStrRef, ChunkedStringDictBuilder, ExternalBuildConfig, ExternalBuildStats, ExternalCsrBuilder,
    ExternalNodeBuilder, FinalizedExternalNodes, FinishedStringDict, StagedNodeAttrs, external_import_csv,
    external_import_csv_with_edges_reader, external_import_csv_with_readers, external_import_edges_only_csv,
    external_import_edges_only_csv_reader, external_import_edges_only_jsonl, external_import_edges_only_jsonl_reader,
    external_import_jsonl, external_import_jsonl_with_edges_reader, external_import_jsonl_with_readers,
};
pub use graph::{
    ALL_LABELS, ArcId, CancelToken, Graph, HopFilter, HopRules, NodeId, NoopHopFilter, NoopPathFilter, PathFilter, View,
};
pub use hot_cols::{
    EdgePredicate, HotColBound, HotColData, HotColMeta, HotColScope, HotColType, NamedEdgeHotInput, NamedHotCol,
    NamedHotPredicate, PredicateFilter,
};
pub use ingest::IdMode;
pub use label_index::{LabelIndex, LabelNodesIter, StreamingLabelIndexBuilder};
pub use pack::{
    ChecksumAlgo, OpenOptions, PackOptions, VerifyMode, compress_snapshot_file, decompress_snapshot_file,
    inspect_snapshot, open_snapshot, open_snapshot_from_bytes, open_snapshot_from_bytes_with_options,
    open_snapshot_from_vec, open_snapshot_from_vec_with_options, open_snapshot_verified, open_snapshot_with_options,
    write_snapshot,
};
pub use query::{CyclesQuery, EnumerateQuery, ExpandQuery, MeetQuery, PairQuery, PprQuery, ReachQuery, YenQuery};
pub use region::evict_file_cache;
pub use schema::{Direction, EdgeTypeId, EndpointPenalty, LabelId, Profile, Schema};
pub use search::{Hop, Mask, Path, Potential, SearchStats, Searcher, Terminals};
pub use snapshot::{Provenance, Snapshot};
pub use temporal::{HopStage, HopTemplate, TemporalBounds};
pub use yen::{Ranked, YenStats};

/// Crate version from `Cargo.toml`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Short git revision SHA embedded at build time (`"unknown"` when unavailable).
pub const GIT_SHA: &str = env!("RGRAPH_GIT_SHA");
