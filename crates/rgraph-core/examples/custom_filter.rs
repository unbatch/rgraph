//! Example: custom `HopFilter` + `PathFilter` + `Direction::Schema` + `CancelToken`.
//!
//! Run with:
//! ```bash
//! cargo run -p rgraph-core --example custom_filter
//! ```

use std::time::{Duration, Instant};

use rgraph_core::graph::{CancelToken, Graph, HopFilter, NodeId, PathFilter, build_csr};
use rgraph_core::schema::{Direction, EdgeTypeId, Schema};
use rgraph_core::search::{Path, Searcher};
use rgraph_core::yen;

/// Custom hop filter that blocks traversing a specific edge type through high-degree nodes.
#[derive(Clone, Copy)]
struct NoHighDegreeTransfer {
    transfer_type: EdgeTypeId,
    max_transfer_deg: u32,
}

impl HopFilter for NoHighDegreeTransfer {
    fn allow_hop(
        &self,
        graph: &Graph,
        u: NodeId,
        v: NodeId,
        _arc: usize,
        edge_type: EdgeTypeId,
        _is_forward: bool,
    ) -> bool {
        if edge_type == self.transfer_type {
            return graph.degree(u) <= self.max_transfer_deg && graph.degree(v) <= self.max_transfer_deg;
        }
        true
    }
}

/// Custom path filter that requires at least one `TRANSFERS_TO` hop along the path.
struct MustIncludeTransfer {
    transfer_type: EdgeTypeId,
}

impl PathFilter for MustIncludeTransfer {
    fn is_symmetric(&self) -> bool {
        false
    }

    fn reject_reason(&self, _graph: &Graph, path: &Path) -> Option<String> {
        if path.hops.iter().any(|h| h.edge_type == self.transfer_type) {
            None
        } else {
            Some("missing TRANSFERS_TO hop".into())
        }
    }
}

fn main() {
    let mut schema = Schema::new(0.5);
    let person = schema.add_label("Person", false).expect("add Person");
    let account = schema.add_label("Account", false).expect("add Account");

    // KNOWS is undirected (directed = false); OWNS and TRANSFERS_TO are directed (directed = true).
    let knows = schema.add_edge_type("KNOWS", 1.0, false).expect("add KNOWS");
    let owns = schema.add_edge_type("OWNS", 1.2, true).expect("add OWNS");
    let transfers = schema.add_edge_type("TRANSFERS_TO", 2.0, true).expect("add TRANSFERS_TO");

    // 0: Alice (Person), 1: Bob (Person), 2: AccA (Account), 3: AccB (Account), 4: Carol (Person)
    let labels = vec![person, person, account, account, person];
    let edges = [
        (0, 1, knows, None),          // Alice <-> Bob (undirected under Direction::Schema)
        (1, 4, knows, None),          // Bob <-> Carol (shortest path, but lacks TRANSFERS_TO)
        (0, 2, owns, None),           // Alice -> AccA
        (2, 3, transfers, Some(1.5)), // AccA -> AccB (explicit weight 1.5)
        (3, 4, owns, None),           // AccB -> Carol
        (0, 3, transfers, Some(4.0)), // Direct transfer Alice -> AccB
    ];

    let graph = build_csr(&schema, labels.len(), labels, &edges, None);

    // Direction::Schema respects each edge type's `directed` flag automatically.
    let hop_filter = NoHighDegreeTransfer { transfer_type: transfers, max_transfer_deg: 100 };
    let path_filter = MustIncludeTransfer { transfer_type: transfers };
    let view = graph.view(schema.all_edge_types_mask(), 1_000, Direction::Schema).with_filter(hop_filter);

    let mut searcher = Searcher::new(graph.node_count());
    let cancel = CancelToken::none().with_deadline(Instant::now() + Duration::from_secs(5));

    let (paths, stats) = yen::run_with_cancel(&mut searcher, view, &path_filter, 0, 4, 5, 20.0, 5, 25, cancel);

    println!(
        "Found {} qualifying paths (settled={}, relaxed={}, cancelled={}):",
        paths.len(),
        stats.settled,
        stats.relaxed,
        stats.cancelled
    );
    for (i, ranked) in paths.iter().enumerate() {
        let p = &ranked.path;
        let chain: Vec<String> =
            p.hops.iter().map(|h| format!("--{}--> #{}", schema.edge_type_name(h.edge_type), h.to)).collect();
        println!("  [{}] cost={:.4}  #{} {}", i + 1, p.cost, p.nodes[0], chain.join(" "));
    }
    assert_eq!(paths.len(), 2, "expected both paths containing TRANSFERS_TO");
}
