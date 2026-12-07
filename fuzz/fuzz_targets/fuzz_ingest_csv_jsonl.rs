#![no_main]

use std::io::Cursor;

use libfuzzer_sys::fuzz_target;
use rgraph_core::ingest::{CsvImportConfig, import_edges_only_csv_reader, import_edges_only_jsonl_reader};
use rgraph_core::schema::Schema;

fuzz_target!(|data: &[u8]| {
    if data.len() > 64 * 1024 {
        return;
    }
    let cfg = CsvImportConfig::default();
    let _ = import_edges_only_csv_reader(Cursor::new(data), None, &cfg);
    let _ = import_edges_only_jsonl_reader(Cursor::new(data), None, &cfg);

    let permissive =
        CsvImportConfig { skip_dangling: true, dedup_nodes: true, delimiter: b'\t', ..CsvImportConfig::default() };
    let _ = import_edges_only_csv_reader(Cursor::new(data), None, &permissive);
    let _ = import_edges_only_jsonl_reader(Cursor::new(data), None, &permissive);

    if let Ok(text) = std::str::from_utf8(data) {
        let _ = Schema::from_toml_str(text);
    }
});
