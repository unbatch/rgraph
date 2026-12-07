#![no_main]

use std::sync::Arc;

use libfuzzer_sys::fuzz_target;
use rgraph_core::pack::{inspect_snapshot_bytes, open_snapshot_from_bytes};
use rgraph_core::schema::{Direction, Schema};
use rgraph_core::search::{Mask, Searcher};

fuzz_target!(|data: &[u8]| {
    let _ = Schema::from_bytes(data);
    let _ = inspect_snapshot_bytes(data, false);
    let _ = inspect_snapshot_bytes(data, true);

    let shared: Arc<[u8]> = Arc::from(data);
    let _ = open_snapshot_from_bytes(Arc::clone(&shared), false);
    if let Ok(snap) = open_snapshot_from_bytes(shared, true) {
        let n = snap.graph.node_count();
        if n > 0 {
            let _ = snap.key_of(0);
            let _ = snap.name_of(0);
            let _ = snap.node_attrs.get_all(0);
            let _ = snap.resolve_ref("#0");
            if n <= 4_096 {
                let view = snap.graph.view(snap.schema.all_edge_types_mask(), 1_000, Direction::Undirected);
                let mut sc = Searcher::new(n);
                let _ = sc.run_to(view, 0, (n - 1) as u32, 10.0, 3, Mask::default());
                let _ = sc.path(view, (n - 1) as u32);
            }
        }
    }
});
