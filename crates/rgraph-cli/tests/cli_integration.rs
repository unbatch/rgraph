//! End-to-end integration tests invoking the compiled `rgraph` CLI binary.

#![expect(clippy::unwrap_used, reason = "integration test helpers panic loudly on setup failures")]

use std::fs;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::{Command, Stdio};

fn rgraph_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rgraph")
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rgraph_cli_{name}_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cli_full_workflow_generate_import_query_cross_refresh_and_validation() {
    let dir = temp_dir("workflow");
    let snap = dir.join("demo.rgraph");

    // 1. generate + inspect --verify
    let gen_out = Command::new(rgraph_bin())
        .args(["generate", "--nodes", "120", "--avg-degree", "6", "--seed", "77", "--out", snap.to_str().unwrap()])
        .output()
        .expect("run generate");
    assert!(gen_out.status.success(), "generate failed: {}", String::from_utf8_lossy(&gen_out.stderr));

    let insp =
        Command::new(rgraph_bin()).args(["inspect", snap.to_str().unwrap(), "--verify"]).output().expect("run inspect");
    assert!(insp.status.success(), "inspect failed: {}", String::from_utf8_lossy(&insp.stderr));
    let insp_out = String::from_utf8_lossy(&insp.stdout);
    assert!(insp_out.contains("Checksums       : OK"), "{insp_out}");

    // 2. path --attrs renders inline node/edge attributes in text mode
    let path_txt = Command::new(rgraph_bin())
        .args(["path", snap.to_str().unwrap(), "#0", "#5", "--max-hops", "6", "--cost-cap", "25", "--attrs"])
        .output()
        .expect("run path");
    assert!(path_txt.status.success(), "path failed: {}", String::from_utf8_lossy(&path_txt.stderr));
    let path_out = String::from_utf8_lossy(&path_txt.stdout);
    assert!(path_out.contains("region="), "expected inline attrs in text mode, got: {path_out}");

    // 3. yens, shortest, pattern, components with --edge-types
    for cmd in [
        vec!["yens", snap.to_str().unwrap(), "#0", "#5", "-k", "3", "--cost-cap", "25", "--attrs"],
        vec!["shortest", snap.to_str().unwrap(), "#0", "#5", "--max-hops", "6", "--limit", "5"],
        vec!["pattern", snap.to_str().unwrap(), "#0", "#5", "--min-hops", "1", "--max-hops", "4", "--limit", "5"],
        vec!["components", snap.to_str().unwrap(), "--edge-types", "KNOWS,OWNS", "--top", "3"],
        vec!["bench", snap.to_str().unwrap(), "--queries", "10", "-k", "2"],
    ] {
        let out = Command::new(rgraph_bin()).args(&cmd).output().expect("run subcmd");
        assert!(out.status.success(), "cmd {cmd:?} failed: {}", String::from_utf8_lossy(&out.stderr));
    }

    // 4. expand --attrs --json includes edge attrs when present
    let nodes_csv = dir.join("nodes.csv");
    let edges_csv = dir.join("edges.csv");
    let imported = dir.join("imported.rgraph");
    fs::write(
        &nodes_csv,
        "key,label,name,country\n\
         a1,Account,Alpha,US\n\
         a2,Account,Beta,DE\n\
         a3,Account,Gamma,UK\n",
    )
    .unwrap();
    fs::write(
        &edges_csv,
        "src,dst,type,weight,channel\n\
         a1,a2,WIRE,1.0,SWIFT\n\
         a2,a3,OWNS,1.0,DIRECT\n",
    )
    .unwrap();

    let imp = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            nodes_csv.to_str().unwrap(),
            "--edges",
            edges_csv.to_str().unwrap(),
            "--out",
            imported.to_str().unwrap(),
        ])
        .output()
        .expect("run import");
    assert!(imp.status.success(), "import failed: {}", String::from_utf8_lossy(&imp.stderr));

    let exp = Command::new(rgraph_bin())
        .args(["expand", imported.to_str().unwrap(), "a1", "--depth", "2", "--attrs", "--json"])
        .output()
        .expect("run expand");
    assert!(exp.status.success());
    let exp_out = String::from_utf8_lossy(&exp.stdout);
    assert!(exp_out.contains("\"channel\":\"SWIFT\""), "expected edge attrs in expand json: {exp_out}");

    // 5. cross CLI
    let left_f = dir.join("left.txt");
    let right_f = dir.join("right.txt");
    let cross_csv = dir.join("pairs.csv");
    fs::write(&left_f, "a1\n").unwrap();
    fs::write(&right_f, "a3\n").unwrap();
    let cr = Command::new(rgraph_bin())
        .args([
            "cross",
            imported.to_str().unwrap(),
            "--left",
            left_f.to_str().unwrap(),
            "--right",
            right_f.to_str().unwrap(),
            "--out",
            cross_csv.to_str().unwrap(),
            "--threads",
            "2",
            "--attrs",
        ])
        .output()
        .expect("run cross");
    assert!(cr.status.success(), "cross failed: {}", String::from_utf8_lossy(&cr.stderr));
    let csv_body = fs::read_to_string(&cross_csv).unwrap();
    assert!(csv_body.contains("a1,a3,"), "expected matched row in pairs.csv: {csv_body}");

    // 6. refresh CLI replaces WIRE edges while preserving OWNS edges
    let new_edges_csv = dir.join("edges_v2.csv");
    let refreshed = dir.join("refreshed.rgraph");
    fs::write(
        &new_edges_csv,
        "src,dst,type,weight,channel\n\
         a1,a3,WIRE,0.5,SEPA\n",
    )
    .unwrap();
    let rf = Command::new(rgraph_bin())
        .args([
            "refresh",
            imported.to_str().unwrap(),
            "--edges",
            new_edges_csv.to_str().unwrap(),
            "--types",
            "WIRE",
            "--out",
            refreshed.to_str().unwrap(),
        ])
        .output()
        .expect("run refresh");
    assert!(rf.status.success(), "refresh failed: {}", String::from_utf8_lossy(&rf.stderr));

    let p_ref = Command::new(rgraph_bin())
        .args(["path", refreshed.to_str().unwrap(), "a1", "a3", "--attrs"])
        .output()
        .expect("run path after refresh");
    assert!(p_ref.status.success());
    let p_ref_out = String::from_utf8_lossy(&p_ref.stdout);
    assert!(p_ref_out.contains("SEPA"), "expected refreshed WIRE edge attr: {p_ref_out}");
    assert!(p_ref_out.contains("hops=1"), "expected direct 1-hop WIRE edge after refresh: {p_ref_out}");

    // Untouched OWNS edge a2 -> a3 must still exist.
    let p_owns = Command::new(rgraph_bin())
        .args(["path", refreshed.to_str().unwrap(), "a2", "a3", "--edge-types", "OWNS", "--attrs"])
        .output()
        .expect("run path OWNS");
    assert!(p_owns.status.success());
    assert!(String::from_utf8_lossy(&p_owns.stdout).contains("DIRECT"));

    // 7. Invalid flag rejection (--cost-cap -1 and --avg-degree inf) -> exit code 2
    let bad_cap = Command::new(rgraph_bin())
        .args(["path", imported.to_str().unwrap(), "a1", "a3", "--cost-cap", "-1"])
        .output()
        .expect("run bad cost-cap");
    assert_eq!(bad_cap.status.code(), Some(2));

    let bad_deg = Command::new(rgraph_bin())
        .args(["generate", "--nodes", "10", "--avg-degree", "inf", "--out", snap.to_str().unwrap()])
        .output()
        .expect("run bad avg-degree");
    assert_eq!(bad_deg.status.code(), Some(2));

    let missing_args = Command::new(rgraph_bin()).args(["path"]).output().expect("run missing args");
    assert_eq!(missing_args.status.code(), Some(2));
    assert!(!missing_args.stderr.is_empty());

    // 8. Edge-list-only import, `node`, DOT/Mermaid export, inline cross, and reach/meet/cycles/ppr
    let edges_only_csv = dir.join("edges_only.csv");
    let edges_only_snap = dir.join("edges_only.rgraph");
    fs::write(
        &edges_only_csv,
        "src,dst,type,weight\n\
         u0,u1,WIRE,1.0\n\
         u1,u2,WIRE,1.0\n\
         u2,u0,WIRE,1.0\n\
         u0,u3,WIRE,1.5\n\
         u4,u3,WIRE,1.2\n\
         u3,u5,WIRE,1.0\n",
    )
    .unwrap();
    let imp_eo = Command::new(rgraph_bin())
        .args(["import", "--edges", edges_only_csv.to_str().unwrap(), "--out", edges_only_snap.to_str().unwrap()])
        .output()
        .expect("run edge-only import");
    assert!(imp_eo.status.success(), "edge-only import failed: {}", String::from_utf8_lossy(&imp_eo.stderr));

    // `rgraph node`
    let node_out = Command::new(rgraph_bin())
        .args(["node", edges_only_snap.to_str().unwrap(), "u0", "--json"])
        .output()
        .expect("run node");
    assert!(node_out.status.success());
    let node_json = String::from_utf8_lossy(&node_out.stdout);
    assert!(node_json.contains("\"key\":\"u0\""), "unexpected node json: {node_json}");

    // DOT and Mermaid exports
    let path_dot = Command::new(rgraph_bin())
        .args(["path", edges_only_snap.to_str().unwrap(), "u0", "u5", "--format", "dot"])
        .output()
        .expect("run path dot");
    assert!(path_dot.status.success());
    let dot_str = String::from_utf8_lossy(&path_dot.stdout);
    assert!(dot_str.starts_with("digraph rgraph {"), "{dot_str}");
    assert!(dot_str.contains("->"), "{dot_str}");

    let exp_mmd = Command::new(rgraph_bin())
        .args(["expand", edges_only_snap.to_str().unwrap(), "u0", "--depth", "2", "--format", "mermaid"])
        .output()
        .expect("run expand mermaid");
    assert!(exp_mmd.status.success());
    let mmd_str = String::from_utf8_lossy(&exp_mmd.stdout);
    assert!(mmd_str.starts_with("graph LR"), "{mmd_str}");
    assert!(mmd_str.contains("---|WIRE|"), "{mmd_str}");

    // Inline comma-separated cross with dense `#id` refs
    let cr_inline = Command::new(rgraph_bin())
        .args(["cross", edges_only_snap.to_str().unwrap(), "--left", "#0,#4", "--right", "#5", "--json"])
        .output()
        .expect("run inline cross");
    assert!(cr_inline.status.success(), "inline cross failed: {}", String::from_utf8_lossy(&cr_inline.stderr));
    let cr_json = String::from_utf8_lossy(&cr_inline.stdout);
    assert!(cr_json.contains("\"matches\":2"), "expected 2 matches in inline cross: {cr_json}");

    // Analytics subcommands: reach, meet, cycles, ppr
    let reach_out = Command::new(rgraph_bin())
        .args([
            "reach",
            edges_only_snap.to_str().unwrap(),
            "u0",
            "--direction",
            "outgoing",
            "--max-hops",
            "3",
            "--json",
        ])
        .output()
        .expect("run reach");
    assert!(reach_out.status.success(), "reach failed: {}", String::from_utf8_lossy(&reach_out.stderr));
    assert!(String::from_utf8_lossy(&reach_out.stdout).contains("\"key\":\"u5\""));

    let meet_out = Command::new(rgraph_bin())
        .args(["meet", edges_only_snap.to_str().unwrap(), "--seeds", "u0,u4", "--direction", "outgoing", "--json"])
        .output()
        .expect("run meet");
    assert!(meet_out.status.success(), "meet failed: {}", String::from_utf8_lossy(&meet_out.stderr));
    assert!(String::from_utf8_lossy(&meet_out.stdout).contains("\"key\":\"u3\""));

    let cyc_out = Command::new(rgraph_bin())
        .args([
            "cycles",
            edges_only_snap.to_str().unwrap(),
            "u0",
            "--direction",
            "outgoing",
            "--max-hops",
            "5",
            "--format",
            "mermaid",
        ])
        .output()
        .expect("run cycles");
    assert!(cyc_out.status.success(), "cycles failed: {}", String::from_utf8_lossy(&cyc_out.stderr));
    let cyc_mmd = String::from_utf8_lossy(&cyc_out.stdout);
    assert!(cyc_mmd.contains("graph LR") && cyc_mmd.contains("u2"), "{cyc_mmd}");

    let ppr_out = Command::new(rgraph_bin())
        .args(["ppr", edges_only_snap.to_str().unwrap(), "--seeds", "u0", "--direction", "outgoing", "--json"])
        .output()
        .expect("run ppr");
    assert!(ppr_out.status.success(), "ppr failed: {}", String::from_utf8_lossy(&ppr_out.stderr));
    assert!(String::from_utf8_lossy(&ppr_out.stdout).contains("\"scores\":[{\"node\":{\"id\":0"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cli_import_string_cols_dedup_skip_dangling_and_stdin_edges() {
    let dir = temp_dir("import_hardened");
    let nodes_csv = dir.join("nodes.csv");
    let snap = dir.join("hardened.rgraph");

    fs::write(
        &nodes_csv,
        "key,label,name,tax_id,rank\n\
         c1,Company,15\" Valve Co,010240001234,1\n\
         c1,Company,Duplicate Co,999999999999,9\n\
         c2,Company,Beta Supply,120240005678,2\n",
    )
    .unwrap();

    let mut child = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            nodes_csv.to_str().unwrap(),
            "--edges",
            "-",
            "--string-cols",
            "tax_id",
            "--dedup-nodes",
            "--skip-dangling",
            "--out",
            snap.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn import stdin");

    {
        let mut stdin = child.stdin.take().unwrap();
        stdin
            .write_all(b"src,dst,type,weight\nc1,c2,SUPPLIES,1.5\nc1,ghost,SUPPLIES,1.0\nmissing,c2,SUPPLIES,1.0\n")
            .unwrap();
    }
    let out = child.wait_with_output().expect("wait import stdin");
    assert!(out.status.success(), "stdin import failed: {}", String::from_utf8_lossy(&out.stderr));

    // Verify c2's non-leading-zero tax_id stayed a JSON string (quoted) while rank stayed an integer.
    let node_c2 = Command::new(rgraph_bin())
        .args(["node", snap.to_str().unwrap(), "c2", "--attrs", "--json"])
        .output()
        .expect("node c2");
    assert!(node_c2.status.success());
    let json_c2 = String::from_utf8_lossy(&node_c2.stdout);
    assert!(json_c2.contains("\"tax_id\":\"120240005678\""), "expected string tax_id: {json_c2}");
    assert!(json_c2.contains("\"rank\":2"), "expected numeric rank: {json_c2}");

    // Verify c1 kept first occurrence name with unquoted inch quote.
    let node_c1 = Command::new(rgraph_bin())
        .args(["node", snap.to_str().unwrap(), "c1", "--attrs", "--json"])
        .output()
        .expect("node c1");
    assert!(node_c1.status.success());
    let json_c1 = String::from_utf8_lossy(&node_c1.stdout);
    assert!(json_c1.contains("15\\\" Valve Co"), "expected unquoted inch quote in name: {json_c1}");
    assert!(json_c1.contains("\"tax_id\":\"010240001234\""), "expected string tax_id on c1: {json_c1}");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cli_find_json_parity_attrs_eq_flags_and_stdin_commas() {
    let dir = temp_dir("find_parity");
    let snap = dir.join("demo.rgraph");

    let gen_out = Command::new(rgraph_bin())
        .args(["generate", "--nodes=80", "--avg-degree=6", "--seed=19", &format!("--out={}", snap.display())])
        .output()
        .expect("run generate with = flags");
    assert!(gen_out.status.success(), "generate failed: {}", String::from_utf8_lossy(&gen_out.stderr));

    // 1. `rgraph find` by substring, label, --top-degree, --attrs, --json, and --flag=value
    let find_q = Command::new(rgraph_bin())
        .args(["find", snap.to_str().unwrap(), "person #5", "--label=Person", "--limit=5", "--attrs", "--json"])
        .output()
        .expect("run find query");
    assert!(find_q.status.success(), "find query failed: {}", String::from_utf8_lossy(&find_q.stderr));
    let fq = String::from_utf8_lossy(&find_q.stdout);
    assert!(fq.contains("\"key\":\"person-0000005\""), "expected exact match person-0000005: {fq}");
    assert!(fq.contains("\"region\":"), "expected --attrs in find json: {fq}");

    let find_top = Command::new(rgraph_bin())
        .args(["find", snap.to_str().unwrap(), "--top-degree", "--limit=4", "--json"])
        .output()
        .expect("run find top-degree");
    assert!(find_top.status.success(), "find top-degree failed: {}", String::from_utf8_lossy(&find_top.stderr));
    let ft = String::from_utf8_lossy(&find_top.stdout);
    assert!(ft.contains("\"count\":4"), "expected 4 top-degree nodes: {ft}");

    // 2. `inspect --json` and `components --json`
    let insp = Command::new(rgraph_bin())
        .args(["inspect", snap.to_str().unwrap(), "--verify", "--json"])
        .output()
        .expect("inspect json");
    assert!(insp.status.success(), "inspect json failed: {}", String::from_utf8_lossy(&insp.stderr));
    let ij = String::from_utf8_lossy(&insp.stdout);
    assert!(ij.contains("\"verified\":true") && ij.contains("\"nodeCount\":80"), "inspect json: {ij}");

    let comp = Command::new(rgraph_bin())
        .args(["components", snap.to_str().unwrap(), "--top=3", "--json"])
        .output()
        .expect("components json");
    assert!(comp.status.success(), "components json failed: {}", String::from_utf8_lossy(&comp.stderr));
    let cj = String::from_utf8_lossy(&comp.stdout);
    assert!(cj.contains("\"componentCount\":") && cj.contains("\"largest\":["), "components json: {cj}");

    // 3. `reach --attrs`, `meet --attrs` (with comma-separated stdin seeds & legs), `ppr --attrs`
    let reach = Command::new(rgraph_bin())
        .args(["reach", snap.to_str().unwrap(), "#0", "--max-hops=2", "--attrs", "--json"])
        .output()
        .expect("reach attrs");
    assert!(reach.status.success(), "reach attrs failed: {}", String::from_utf8_lossy(&reach.stderr));
    assert!(String::from_utf8_lossy(&reach.stdout).contains("\"region\":"), "expected attrs in reach json");

    let mut meet_child = Command::new(rgraph_bin())
        .args(["meet", snap.to_str().unwrap(), "--seeds=-", "--max-hops=3", "--attrs", "--json"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn meet stdin");
    {
        let mut stdin = meet_child.stdin.take().unwrap();
        stdin.write_all(b"#0, #1\n").unwrap();
    }
    let meet_out = meet_child.wait_with_output().expect("wait meet");
    assert!(meet_out.status.success(), "meet stdin failed: {}", String::from_utf8_lossy(&meet_out.stderr));
    let mj = String::from_utf8_lossy(&meet_out.stdout);
    assert!(mj.contains("\"legs\":["), "expected legs in meet json: {mj}");
    assert!(mj.contains("\"region\":"), "expected attrs in meet json: {mj}");

    let ppr = Command::new(rgraph_bin())
        .args(["ppr", snap.to_str().unwrap(), "--seeds=#0", "--limit=5", "--attrs", "--json"])
        .output()
        .expect("ppr attrs");
    assert!(ppr.status.success(), "ppr attrs failed: {}", String::from_utf8_lossy(&ppr.stderr));
    assert!(String::from_utf8_lossy(&ppr.stdout).contains("\"region\":"), "expected attrs in ppr json");

    // 4. `rgraph --help` no longer claims `node` looks up by name.
    let help = Command::new(rgraph_bin()).args(["--help"]).output().expect("help");
    let help_txt = String::from_utf8_lossy(&help.stdout);
    assert!(!help_txt.contains("or name"), "help text still claims node lookup by name: {help_txt}");
    assert!(help_txt.contains("find"), "help text missing find command: {help_txt}");

    // 5. `rgraph import --edges - --format jsonl` + `rgraph find <query> --top-degree --limit=1` global degree rank.
    let jnodes = dir.join("nodes.jsonl");
    let jsnap = dir.join("j.rgraph");
    fs::write(
        &jnodes,
        "{\"key\":\"acme\",\"label\":\"Company\",\"name\":\"ACME\"}\n\
         {\"key\":\"hub-acme\",\"label\":\"Company\",\"name\":\"Global ACME Hub\"}\n\
         {\"key\":\"p1\",\"label\":\"Person\",\"name\":\"P1\"}\n\
         {\"key\":\"p2\",\"label\":\"Person\",\"name\":\"P2\"}\n\
         {\"key\":\"p3\",\"label\":\"Person\",\"name\":\"P3\"}\n",
    )
    .unwrap();
    let mut jchild = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            jnodes.to_str().unwrap(),
            "--edges",
            "-",
            "--format",
            "jsonl",
            "--out",
            jsnap.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn jsonl stdin import");
    {
        let mut stdin = jchild.stdin.take().unwrap();
        stdin
            .write_all(
                b"{\"src\":\"hub-acme\",\"dst\":\"p1\",\"type\":\"LINK\"}\n\
                  {\"src\":\"hub-acme\",\"dst\":\"p2\",\"type\":\"LINK\"}\n\
                  {\"src\":\"hub-acme\",\"dst\":\"p3\",\"type\":\"LINK\"}\n",
            )
            .unwrap();
    }
    let jout = jchild.wait_with_output().expect("wait jsonl stdin import");
    assert!(jout.status.success(), "jsonl stdin import failed: {}", String::from_utf8_lossy(&jout.stderr));

    // Relevance puts exact match "acme" (deg=0) first; --top-degree puts "hub-acme" (deg=3) first even at limit=1.
    let rel_find = Command::new(rgraph_bin())
        .args(["find", jsnap.to_str().unwrap(), "acme", "--limit=1", "--json"])
        .output()
        .expect("find relevance");
    assert!(rel_find.status.success());
    assert!(String::from_utf8_lossy(&rel_find.stdout).contains("\"key\":\"acme\""));

    let deg_find = Command::new(rgraph_bin())
        .args(["find", jsnap.to_str().unwrap(), "acme", "--top-degree", "--limit=1", "--json"])
        .output()
        .expect("find top-degree global");
    assert!(deg_find.status.success());
    let deg_txt = String::from_utf8_lossy(&deg_find.stdout);
    assert!(deg_txt.contains("\"key\":\"hub-acme\""), "expected global degree winner hub-acme: {deg_txt}");

    // 6. CLI `rgraph path` self-loop short-circuit returns settled=1, relaxed=0.
    let self_out = Command::new(rgraph_bin())
        .args(["path", snap.to_str().unwrap(), "#0", "#0", "--json"])
        .output()
        .expect("run rgraph path self-loop");
    assert!(self_out.status.success(), "stderr: {}", String::from_utf8_lossy(&self_out.stderr));
    let self_txt = String::from_utf8_lossy(&self_out.stdout);
    assert!(self_txt.contains("\"found\":true"), "{self_txt}");
    assert!(self_txt.contains("\"settled\":1"), "{self_txt}");
    assert!(self_txt.contains("\"relaxed\":0"), "{self_txt}");
    assert!(self_txt.contains("\"cost\":0.000000"), "{self_txt}");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cli_checksum_algorithms_crc32c_and_fnv1a_inspect() {
    let dir = temp_dir("checksums");
    let crc_snap = dir.join("crc.rgraph");
    let fnv_snap = dir.join("fnv.rgraph");

    let gen_crc = Command::new(rgraph_bin())
        .args(["generate", "--nodes", "40", "--avg-degree", "3", "--seed", "7", "--out", crc_snap.to_str().unwrap()])
        .output()
        .expect("generate crc32c");
    assert!(gen_crc.status.success(), "stderr: {}", String::from_utf8_lossy(&gen_crc.stderr));

    let insp_crc = Command::new(rgraph_bin())
        .args(["inspect", crc_snap.to_str().unwrap(), "--verify"])
        .output()
        .expect("inspect crc32c");
    assert!(insp_crc.status.success(), "stderr: {}", String::from_utf8_lossy(&insp_crc.stderr));
    let crc_txt = String::from_utf8_lossy(&insp_crc.stdout);
    assert!(crc_txt.contains("Checksum        : CRC32C"), "expected CRC32C in inspect output:\n{crc_txt}");
    assert!(crc_txt.contains("Sorted CSR      : true"), "expected Sorted CSR in inspect output:\n{crc_txt}");
    assert!(crc_txt.contains("OK (CRC32C,"), "expected OK (CRC32C, ...) in output:\n{crc_txt}");

    let gen_fnv = Command::new(rgraph_bin())
        .args([
            "generate",
            "--nodes",
            "40",
            "--avg-degree",
            "3",
            "--seed",
            "7",
            "--checksum",
            "fnv1a",
            "--out",
            fnv_snap.to_str().unwrap(),
        ])
        .output()
        .expect("generate fnv1a");
    assert!(gen_fnv.status.success(), "stderr: {}", String::from_utf8_lossy(&gen_fnv.stderr));

    let insp_fnv = Command::new(rgraph_bin())
        .args(["inspect", fnv_snap.to_str().unwrap(), "--verify"])
        .output()
        .expect("inspect fnv1a");
    assert!(insp_fnv.status.success(), "stderr: {}", String::from_utf8_lossy(&insp_fnv.stderr));
    let fnv_txt = String::from_utf8_lossy(&insp_fnv.stdout);
    assert!(fnv_txt.contains("Checksum        : FNV-1a-64"), "expected FNV-1a-64 in inspect output:\n{fnv_txt}");
    assert!(fnv_txt.contains("OK (FNV-1a-64,"), "expected OK (FNV-1a-64, ...) in output:\n{fnv_txt}");

    let insp_json = Command::new(rgraph_bin())
        .args(["inspect", fnv_snap.to_str().unwrap(), "--verify", "--json"])
        .output()
        .expect("inspect fnv1a json");
    assert!(insp_json.status.success());
    let json_txt = String::from_utf8_lossy(&insp_json.stdout);
    assert!(json_txt.contains("\"checksumAlgo\":\"FNV-1a-64\""), "missing checksumAlgo in JSON: {json_txt}");
    assert!(json_txt.contains("\"sortedCsr\":true"), "missing sortedCsr in JSON: {json_txt}");

    let _ = fs::remove_dir_all(&dir);
}

#[cfg(not(feature = "parquet"))]
#[test]
fn cli_parquet_without_feature_gives_clear_error() {
    let dir = temp_dir("no_parquet_feature");
    let out = dir.join("out.rgraph");
    let res = Command::new(rgraph_bin())
        .args(["import", "--edges", "dummy.parquet", "--out", out.to_str().unwrap()])
        .output()
        .expect("run import parquet without feature");
    assert!(!res.status.success());
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(stderr.contains("--features parquet"), "expected --features parquet guidance, got: {stderr}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cli_temporal_hop_template_and_predicate_pushdown_end_to_end() {
    let dir = temp_dir("temporal_template_cli");
    let nodes_csv = dir.join("nodes.csv");
    let edges_csv = dir.join("edges.csv");
    let snap = dir.join("flow.rgraph");

    std::fs::write(
        &nodes_csv,
        "key,label,name\n\
         p0,Person,Alice\n\
         a1,Account,Acct1\n\
         o2,Org,ShellOrg\n\
         a3,Account,Acct3\n",
    )
    .unwrap();
    // Two routes p0 -> a3:
    //   p0 -OWNS-> a1 -WIRE-> a3  (ts 100 -> 200, amount 5000, weight 2.0+2.0=4.0)
    //   p0 -OWNS-> o2 -WIRE-> a3  (ts 300 -> 150 [NON-monotonic!], amount 500, weight 1.0+1.0=2.0)
    std::fs::write(
        &edges_csv,
        "src,dst,type,weight,timestamp,amount\n\
         p0,a1,OWNS,2.0,100,5000\n\
         a1,a3,WIRE,2.0,200,5000\n\
         p0,o2,OWNS,1.0,300,500\n\
         o2,a3,WIRE,1.0,150,500\n",
    )
    .unwrap();

    let imp = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            nodes_csv.to_str().unwrap(),
            "--edges",
            edges_csv.to_str().unwrap(),
            "--out",
            snap.to_str().unwrap(),
        ])
        .output()
        .expect("import temporal csv");
    assert!(imp.status.success(), "stderr: {}", String::from_utf8_lossy(&imp.stderr));

    // 1. Monotonic path rejects p0->o2->a3 (ts 300 -> 150) and selects p0->a1->a3.
    let mono = Command::new(rgraph_bin())
        .args([
            "path",
            snap.to_str().unwrap(),
            "p0",
            "a3",
            "--direction",
            "outgoing",
            "--monotonic",
            "--min-gap",
            "50",
            "--max-gap",
            "150",
            "--json",
        ])
        .output()
        .expect("monotonic path");
    assert!(mono.status.success(), "stderr: {}", String::from_utf8_lossy(&mono.stderr));
    let mtxt = String::from_utf8_lossy(&mono.stdout);
    assert!(mtxt.contains("\"found\":true"), "{mtxt}");
    assert!(mtxt.contains("\"key\":\"a1\""), "expected a1 route: {mtxt}");
    assert!(!mtxt.contains("\"key\":\"o2\""), "o2 route is non-monotonic: {mtxt}");

    // 2. Tight max-gap=50 rejects 100->200 (gap 100 > 50).
    let tight = Command::new(rgraph_bin())
        .args([
            "path",
            snap.to_str().unwrap(),
            "p0",
            "a3",
            "--direction",
            "outgoing",
            "--monotonic",
            "--max-gap",
            "50",
            "--json",
        ])
        .output()
        .expect("tight max-gap");
    assert!(tight.status.success());
    assert!(String::from_utf8_lossy(&tight.stdout).contains("\"found\":false"));

    // 3. Hop template OWNS:Account,WIRE:Account selects p0->a1->a3 via yens even without --monotonic.
    let tmpl = Command::new(rgraph_bin())
        .args([
            "yens",
            snap.to_str().unwrap(),
            "p0",
            "a3",
            "-k",
            "3",
            "--direction",
            "outgoing",
            "--hop-template",
            "OWNS:Account,WIRE:Account",
            "--min-amount",
            "1000",
            "--json",
        ])
        .output()
        .expect("hop-template yens");
    assert!(tmpl.status.success(), "stderr: {}", String::from_utf8_lossy(&tmpl.stderr));
    let ttxt = String::from_utf8_lossy(&tmpl.stdout);
    assert!(ttxt.contains("\"count\":1"), "expected 1 matching template path: {ttxt}");
    assert!(ttxt.contains("\"key\":\"a1\""), "expected a1 route: {ttxt}");

    // 4. `rgraph cross` enforces `--min-ts` and `--min-amount` predicate pushdown.
    let cross_ok = Command::new(rgraph_bin())
        .args([
            "cross",
            snap.to_str().unwrap(),
            "--left",
            "p0",
            "--right",
            "a3",
            "--direction",
            "outgoing",
            "--min-amount",
            "1000",
            "--json",
        ])
        .output()
        .expect("cross with min-amount");
    assert!(cross_ok.status.success(), "stderr: {}", String::from_utf8_lossy(&cross_ok.stderr));
    let ctxt = String::from_utf8_lossy(&cross_ok.stdout);
    assert!(ctxt.contains("\"matches\":1"), "{ctxt}");
    assert!(ctxt.contains("\"key\":\"a1\""), "expected a1 route in cross: {ctxt}");

    let cross_none = Command::new(rgraph_bin())
        .args([
            "cross",
            snap.to_str().unwrap(),
            "--left",
            "p0",
            "--right",
            "a3",
            "--direction",
            "outgoing",
            "--min-amount",
            "9000",
            "--json",
        ])
        .output()
        .expect("cross filtered out");
    assert!(cross_none.status.success());
    assert!(String::from_utf8_lossy(&cross_none.stdout).contains("\"matches\":0"));

    // 5. Contradictory `--monotonic --max-gap -10` fails with usage error (exit 2).
    let bad_mono = Command::new(rgraph_bin())
        .args(["path", snap.to_str().unwrap(), "p0", "a3", "--monotonic", "--max-gap", "-10"])
        .output()
        .expect("contradictory monotonic + negative max-gap");
    assert_eq!(bad_mono.status.code(), Some(2), "expected usage error: {}", String::from_utf8_lossy(&bad_mono.stderr));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cli_label_filters_and_help_polish() {
    let dir = temp_dir("label_filters");
    let nodes_csv = dir.join("nodes.csv");
    let edges_csv = dir.join("edges.csv");
    let snap = dir.join("labels.rgraph");

    // Two paths p0 -> p3:
    //   p0 -> c1 (Company) -> p3  (weight 1 + 1 = 2)
    //   p0 -> a2 (Account) -> p3  (weight 3 + 3 = 6)
    fs::write(
        &nodes_csv,
        "key,label,name\n\
         p0,Person,Alice\n\
         c1,Company,ShellCo\n\
         a2,Account,Vault\n\
         p3,Person,Bob\n",
    )
    .unwrap();
    fs::write(
        &edges_csv,
        "src,dst,type,weight\n\
         p0,c1,LINK,1.0\n\
         c1,p3,LINK,1.0\n\
         p0,a2,LINK,3.0\n\
         a2,p3,LINK,3.0\n\
         p3,p0,LINK,2.0\n",
    )
    .unwrap();

    let imp = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            nodes_csv.to_str().unwrap(),
            "--edges",
            edges_csv.to_str().unwrap(),
            "--out",
            snap.to_str().unwrap(),
        ])
        .output()
        .expect("import labels csv");
    assert!(imp.status.success(), "stderr: {}", String::from_utf8_lossy(&imp.stderr));

    // Excluding Company forces path p0 -> a2 -> p3.
    let excl = Command::new(rgraph_bin())
        .args([
            "path",
            snap.to_str().unwrap(),
            "p0",
            "p3",
            "--direction",
            "outgoing",
            "--exclude-labels",
            "Company",
            "--json",
        ])
        .output()
        .expect("path exclude-labels");
    assert!(excl.status.success(), "stderr: {}", String::from_utf8_lossy(&excl.stderr));
    let excl_txt = String::from_utf8_lossy(&excl.stdout);
    assert!(excl_txt.contains("\"key\":\"a2\""), "expected a2 route: {excl_txt}");
    assert!(!excl_txt.contains("\"key\":\"c1\""), "Company c1 must be excluded: {excl_txt}");

    // Allowing only Person,Account also forces route via a2.
    let allow = Command::new(rgraph_bin())
        .args([
            "yens",
            snap.to_str().unwrap(),
            "p0",
            "p3",
            "-k",
            "3",
            "--direction",
            "outgoing",
            "--allowed-labels",
            "Person,Account",
            "--json",
        ])
        .output()
        .expect("yens allowed-labels");
    assert!(allow.status.success(), "stderr: {}", String::from_utf8_lossy(&allow.stderr));
    let allow_txt = String::from_utf8_lossy(&allow.stdout);
    assert!(allow_txt.contains("\"count\":1"), "expected 1 path via Account: {allow_txt}");
    assert!(allow_txt.contains("\"key\":\"a2\""), "{allow_txt}");

    // Verify all other query subcommands accept --allowed-labels and --exclude-labels cleanly.
    for cmd in [
        vec!["shortest", snap.to_str().unwrap(), "p0", "p3", "--exclude-labels", "Company", "--json"],
        vec!["pattern", snap.to_str().unwrap(), "p0", "p3", "--allowed-labels", "Person,Account", "--json"],
        vec!["expand", snap.to_str().unwrap(), "p0", "--depth", "2", "--exclude-labels", "Company", "--json"],
        vec!["reach", snap.to_str().unwrap(), "p0", "--allowed-labels", "Person,Account", "--json"],
        vec!["meet", snap.to_str().unwrap(), "--seeds", "p0,p3", "--exclude-labels", "Company", "--json"],
        vec![
            "cycles",
            snap.to_str().unwrap(),
            "p0",
            "--direction",
            "outgoing",
            "--exclude-labels",
            "Company",
            "--json",
        ],
        vec!["ppr", snap.to_str().unwrap(), "--seeds", "p0", "--allowed-labels", "Person,Account", "--json"],
        vec!["components", snap.to_str().unwrap(), "--exclude-labels", "Company", "--json"],
    ] {
        let out = Command::new(rgraph_bin()).args(&cmd).output().expect("run subcmd with label filter");
        assert!(out.status.success(), "cmd {cmd:?} failed: {}", String::from_utf8_lossy(&out.stderr));
    }

    // Unknown label returns non-zero error.
    let bad_lbl = Command::new(rgraph_bin())
        .args(["path", snap.to_str().unwrap(), "p0", "p3", "--allowed-labels", "NoSuchLabel"])
        .output()
        .expect("unknown label");
    assert!(!bad_lbl.status.success());
    assert!(String::from_utf8_lossy(&bad_lbl.stderr).contains("unknown label"));

    // Verify --help text polish.
    let root_help = Command::new(rgraph_bin()).args(["--help"]).output().expect("root help");
    let root_txt = String::from_utf8_lossy(&root_help.stdout);
    assert!(root_txt.contains("zero-bloat"), "{root_txt}");
    assert!(!root_txt.contains("zero-dependency"), "{root_txt}");
    assert!(root_txt.contains("--features parquet"), "{root_txt}");

    let import_help = Command::new(rgraph_bin()).args(["import", "--help"]).output().expect("import help");
    assert!(String::from_utf8_lossy(&import_help.stdout).contains("--features parquet"));

    let path_help = Command::new(rgraph_bin()).args(["path", "--help"]).output().expect("path help");
    let path_txt = String::from_utf8_lossy(&path_help.stdout);
    assert!(path_txt.contains("schema_reverse"), "{path_txt}");
    assert!(path_txt.contains("TYPE:Label"), "{path_txt}");
    assert!(path_txt.contains("--allowed-labels") && path_txt.contains("--exclude-labels"), "{path_txt}");

    let yens_help = Command::new(rgraph_bin()).args(["yens", "--help"]).output().expect("yens help");
    assert!(String::from_utf8_lossy(&yens_help.stdout).contains("[-k|--k K]"));

    let bench_help = Command::new(rgraph_bin()).args(["bench", "--help"]).output().expect("bench help");
    assert!(String::from_utf8_lossy(&bench_help.stdout).contains("[-k|--k K]"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cli_external_disk_spilling_rgraph01_and_node_predicates() {
    let dir = temp_dir("external_rgraph01");
    let nodes_csv = dir.join("nodes.csv");
    let edges_csv = dir.join("edges.csv");
    let spill_dir = dir.join("spill");
    let snap_mem = dir.join("mem.rgraph");
    let snap_ext = dir.join("ext.rgraph");

    fs::write(
        &nodes_csv,
        "key,label,name,jurisdiction_code,risk_score,country\n\
         p0,Person,Alice,10,0.2,US\n\
         o1,Organization,Alpha,20,0.8,DE\n\
         o2,Organization,Beta,30,0.9,UK\n\
         p3,Person,Bob,10,0.3,US\n",
    )
    .unwrap();
    fs::write(
        &edges_csv,
        "src,dst,type,weight,timestamp,amount,channel\n\
         p0,o1,OWNS,1.0,1000,5000.0,equity\n\
         o1,p3,OWNS,1.0,1100,5000.0,equity\n\
         p0,o2,OWNS,0.5,1000,9000.0,wire\n\
         o2,p3,OWNS,0.5,1100,9000.0,wire\n",
    )
    .unwrap();

    // 1. In-memory default import -> RGRAPH01.
    let imp_mem = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            nodes_csv.to_str().unwrap(),
            "--edges",
            edges_csv.to_str().unwrap(),
            "--out",
            snap_mem.to_str().unwrap(),
        ])
        .output()
        .expect("import mem");
    assert!(imp_mem.status.success(), "stderr: {}", String::from_utf8_lossy(&imp_mem.stderr));

    // 2. External disk-spilling import with explicit --spill-dir, --memory-budget-mb, --partitions.
    let imp_ext = Command::new(rgraph_bin())
        .args([
            "import",
            "--nodes",
            nodes_csv.to_str().unwrap(),
            "--edges",
            edges_csv.to_str().unwrap(),
            "--out",
            snap_ext.to_str().unwrap(),
            "--external",
            "--spill-dir",
            spill_dir.to_str().unwrap(),
            "--memory-budget-mb",
            "1",
            "--partitions",
            "4",
        ])
        .output()
        .expect("import ext");
    assert!(imp_ext.status.success(), "stderr: {}", String::from_utf8_lossy(&imp_ext.stderr));
    let ext_stdout = String::from_utf8_lossy(&imp_ext.stdout);
    assert!(ext_stdout.contains("external:"), "{ext_stdout}");

    // Inspect --verify --json confirms RGRAPH01 + headerChecksumVerified + hasLabelIndex.
    let insp_ext = Command::new(rgraph_bin())
        .args(["inspect", snap_ext.to_str().unwrap(), "--verify", "--json"])
        .output()
        .expect("inspect ext");
    assert!(insp_ext.status.success(), "stderr: {}", String::from_utf8_lossy(&insp_ext.stderr));
    let insp_json = String::from_utf8_lossy(&insp_ext.stdout);
    assert!(insp_json.contains("\"formatVersion\":1"), "{insp_json}");
    assert!(insp_json.contains("\"headerChecksumVerified\":true"), "{insp_json}");
    assert!(insp_json.contains("\"hasLabelIndex\":true"), "{insp_json}");

    // 3. Node hot-column predicates (--allowed-node-codes, --max-node-score) force path via o1 instead of cheaper o2.
    for snap in [&snap_mem, &snap_ext] {
        let p_code = Command::new(rgraph_bin())
            .args(["path", snap.to_str().unwrap(), "p0", "p3", "--allowed-node-codes", "10,20", "--attrs", "--json"])
            .output()
            .expect("path allowed-node-codes");
        assert!(p_code.status.success(), "stderr: {}", String::from_utf8_lossy(&p_code.stderr));
        let txt = String::from_utf8_lossy(&p_code.stdout);
        assert!(
            txt.contains("\"found\":true") && txt.contains("\"key\":\"o1\"") && !txt.contains("\"key\":\"o2\""),
            "{txt}"
        );

        let p_score = Command::new(rgraph_bin())
            .args(["path", snap.to_str().unwrap(), "p0", "p3", "--max-node-score", "0.85", "--json"])
            .output()
            .expect("path max-node-score");
        assert!(p_score.status.success());
        let stxt = String::from_utf8_lossy(&p_score.stdout);
        assert!(stxt.contains("\"found\":true") && stxt.contains("\"key\":\"o1\""), "{stxt}");
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cli_named_predicates_shorthand_and_json_end_to_end() {
    use rgraph_core::attrs::{EdgeAttrsBuilder, NodeAttrsBuilder};
    use rgraph_core::graph::build_csr_with_named_hot_cols;
    use rgraph_core::hot_cols::{NamedEdgeHotInput, NamedHotCol};
    use rgraph_core::pack::write_snapshot;
    use rgraph_core::schema::Schema;
    use rgraph_core::snapshot::{Provenance, Snapshot};

    let dir = temp_dir("named_preds_cli");
    let snap_path = dir.join("named.rgraph");

    let mut schema = Schema::new(0.0);
    let acct = schema.add_label("Account", false).unwrap();
    let wire = schema.add_edge_type("WIRE", 1.0, true).unwrap();
    let mut default_prof = schema.default_profile();
    default_prof.direction = rgraph_core::schema::Direction::Outgoing;
    schema.add_profile(default_prof).unwrap();
    let edges = vec![
        (0, 1, wire, Some(2.0)),
        (1, 3, wire, Some(2.0)),
        (0, 2, wire, Some(1.0)),
        (2, 3, wire, Some(1.0)),
        (3, 0, wire, Some(1.0)),
    ];
    let named_edges = vec![
        NamedEdgeHotInput::F64 { name: "fee".into(), values: vec![1.5, 1.5, 25.0, 25.0, 1.0] },
        NamedEdgeHotInput::I64 { name: "epoch".into(), values: vec![200, 250, 50, 60, 300] },
    ];
    let named_nodes = vec![
        NamedHotCol::node_u32("tier", vec![1, 1, 9, 1]),
        NamedHotCol::node_f32("trust", vec![0.9, 0.85, 0.2, 0.9]),
    ];
    let g = build_csr_with_named_hot_cols(
        &schema,
        4,
        vec![acct; 4],
        &edges,
        None,
        None,
        None,
        None,
        None,
        &named_edges,
        named_nodes,
    );
    let prov = Provenance { node_count: 4, edge_count: 5, created_at: 1_700_000_000, dataset: "cli-named".into() };
    let snap = Snapshot::from_parts(
        schema,
        prov,
        g,
        NodeAttrsBuilder::new().finish(),
        EdgeAttrsBuilder::new().finish(),
        &["n0".into(), "n1".into(), "n2".into(), "n3".into()],
        &["Node0".into(), "Node1".into(), "Node2".into(), "Node3".into()],
    );
    write_snapshot(&snap, &snap_path).expect("write named snapshot");
    let sp = snap_path.to_str().unwrap();

    // 1. Baseline path selects cheaper n0 -> n2 -> n3.
    let base = Command::new(rgraph_bin()).args(["path", sp, "n0", "n3", "--json"]).output().unwrap();
    assert!(base.status.success(), "stderr: {}", String::from_utf8_lossy(&base.stderr));
    let btxt = String::from_utf8_lossy(&base.stdout);
    assert!(btxt.contains("\"key\":\"n2\""), "expected n2 baseline: {btxt}");

    // 2. Shorthand --named-pred across all 4 types (in=, range, exact =, inferred type).
    for pred_arg in [
        "arc:fee:f64:..5.0",
        "arc:fee:..5.0",
        "arc:epoch:i64:150..300",
        "node:tier:u32:in=1,2",
        "node:tier:in=1,2",
        "node:tier:u32:=1",
        "node:trust:f32:0.5..",
    ] {
        let out = Command::new(rgraph_bin())
            .args(["path", sp, "n0", "n3", "--named-pred", pred_arg, "--json"])
            .output()
            .unwrap();
        assert!(out.status.success(), "pred '{pred_arg}' stderr: {}", String::from_utf8_lossy(&out.stderr));
        let txt = String::from_utf8_lossy(&out.stdout);
        assert!(
            txt.contains("\"found\":true") && txt.contains("\"key\":\"n1\"") && !txt.contains("\"key\":\"n2\""),
            "pred '{pred_arg}' expected n1 route: {txt}"
        );
    }

    // 3. Repeatable --named-pred AND --named-pred-json (single object and array).
    let rep = Command::new(rgraph_bin())
        .args([
            "path",
            sp,
            "n0",
            "n3",
            "--named-pred",
            "arc:fee:f64:1.0..5.0",
            "--named-pred",
            "node:tier:u32:in=1",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(rep.status.success());
    let rtxt = String::from_utf8_lossy(&rep.stdout);
    assert!(rtxt.contains("\"found\":true") && rtxt.contains("\"key\":\"n1\""), "{rtxt}");

    let obj_json = Command::new(rgraph_bin())
        .args([
            "yens",
            sp,
            "n0",
            "n3",
            "-k",
            "3",
            "--direction",
            "outgoing",
            "--named-pred-json",
            r#"{"name":"fee","scope":"arc","type":"f64","max":5.0}"#,
            "--json",
        ])
        .output()
        .unwrap();
    assert!(obj_json.status.success(), "stderr: {}", String::from_utf8_lossy(&obj_json.stderr));
    let ojtxt = String::from_utf8_lossy(&obj_json.stdout);
    assert!(ojtxt.contains("\"key\":\"n1\"") && !ojtxt.contains("\"key\":\"n2\""), "{ojtxt}");

    let arr_json = Command::new(rgraph_bin())
        .args([
            "cross",
            sp,
            "--left",
            "n0",
            "--right",
            "n3",
            "--named-pred-json",
            r#"[{"name":"fee","scope":"arc","type":"f64","max":5.0},{"name":"tier","scope":"node","type":"u32","in":[1]}]"#,
            "--json",
        ])
        .output()
        .unwrap();
    assert!(arr_json.status.success(), "stderr: {}", String::from_utf8_lossy(&arr_json.stderr));
    let ajtxt = String::from_utf8_lossy(&arr_json.stdout);
    assert!(
        ajtxt.contains("\"matches\":1") && ajtxt.contains("\"key\":\"n1\"") && !ajtxt.contains("\"key\":\"n2\""),
        "{ajtxt}"
    );

    // 4. Other query subcommands (expand, reach, meet, cycles, ppr, components) honor --named-pred.
    let exp = Command::new(rgraph_bin())
        .args([
            "expand",
            sp,
            "n0",
            "--depth",
            "1",
            "--direction",
            "outgoing",
            "--named-pred",
            "node:tier:in=1",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(exp.status.success());
    let etxt = String::from_utf8_lossy(&exp.stdout);
    assert!(etxt.contains("\"key\":\"n1\"") && !etxt.contains("\"key\":\"n2\""), "{etxt}");

    let cyc = Command::new(rgraph_bin())
        .args([
            "cycles",
            sp,
            "n0",
            "--min-hops",
            "2",
            "--max-hops",
            "4",
            "--direction",
            "outgoing",
            "--named-pred",
            "arc:fee:f64:..5.0",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(cyc.status.success());
    let ctxt = String::from_utf8_lossy(&cyc.stdout);
    assert!(ctxt.contains("\"key\":\"n1\"") && !ctxt.contains("\"key\":\"n2\""), "{ctxt}");

    for extra_args in [
        vec!["shortest", sp, "n0", "n3", "--named-pred", "arc:fee:f64:..5.0", "--json"],
        vec![
            "pattern",
            sp,
            "n0",
            "n3",
            "--min-hops",
            "2",
            "--max-hops",
            "3",
            "--named-pred",
            "node:tier:in=1",
            "--json",
        ],
        vec!["reach", sp, "n0", "--max-hops", "1", "--named-pred", "arc:fee:f64:..5.0", "--json"],
        vec![
            "meet",
            sp,
            "--seeds",
            "n0,n3",
            "--direction",
            "undirected",
            "--max-hops",
            "1",
            "--named-pred",
            "node:tier:in=1",
            "--json",
        ],
        vec!["ppr", sp, "--seeds", "n0", "--named-pred", "node:tier:in=1", "--json"],
    ] {
        let out = Command::new(rgraph_bin()).args(&extra_args).output().unwrap();
        assert!(out.status.success(), "{extra_args:?} stderr: {}", String::from_utf8_lossy(&out.stderr));
        let txt = String::from_utf8_lossy(&out.stdout);
        assert!(txt.contains("\"key\":\"n1\"") && !txt.contains("\"key\":\"n2\""), "{extra_args:?}: {txt}");
    }

    let comps = Command::new(rgraph_bin())
        .args(["components", sp, "--named-pred", "arc:fee:f64:..5.0", "--json"])
        .output()
        .unwrap();
    assert!(comps.status.success(), "stderr: {}", String::from_utf8_lossy(&comps.stderr));
    let comp_txt = String::from_utf8_lossy(&comps.stdout);
    // With high-fee arcs (0->2, 2->3) excluded by arc:fee:f64:..5.0, n2 becomes isolated.
    assert!(comp_txt.contains("\"isolated\":1"), "expected n2 isolated in components: {comp_txt}");

    // 5. Boundary values (`i64::MIN..i64::MAX`, `u32::MAX`) succeed cleanly.
    let bound_out = Command::new(rgraph_bin())
        .args([
            "path",
            sp,
            "n0",
            "n3",
            "--named-pred",
            "arc:epoch:i64:-9223372036854775808..9223372036854775807",
            "--named-pred",
            "node:tier:u32:1..4294967295",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(bound_out.status.success(), "boundary stderr: {}", String::from_utf8_lossy(&bound_out.stderr));
    assert!(String::from_utf8_lossy(&bound_out.stdout).contains("\"found\":true"));

    // 6. Invalid --named-pred / --named-pred-json exits with usage code 2 (including `in` + `min` and u32 overflow).
    for bad_args in [
        vec!["path", sp, "n0", "n3", "--named-pred", "badformat"],
        vec!["path", sp, "n0", "n3", "--named-pred", "arc:fee:f64:10.0..2.0"],
        vec!["path", sp, "n0", "n3", "--named-pred", "arc:fee:f64:in=1,2"],
        vec!["path", sp, "n0", "n3", "--named-pred", "node:tier:u32:0..4294967296"],
        vec!["path", sp, "n0", "n3", "--named-pred-json", "not-json"],
        vec![
            "path",
            sp,
            "n0",
            "n3",
            "--named-pred-json",
            r#"{"name":"tier","scope":"node","type":"u32","in":[1],"min":0}"#,
        ],
    ] {
        let bad_out = Command::new(rgraph_bin()).args(&bad_args).output().unwrap();
        assert_eq!(
            bad_out.status.code(),
            Some(2),
            "expected exit 2 for {bad_args:?}, stderr: {}",
            String::from_utf8_lossy(&bad_out.stderr)
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

fn encode_multi_member_gz(chunks: &[&[u8]]) -> Vec<u8> {
    use flate2::Compression;
    use flate2::write::GzEncoder;

    let mut out = Vec::new();
    for chunk in chunks {
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(chunk).unwrap();
        out.extend_from_slice(&enc.finish().unwrap());
    }
    out
}

#[test]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cli_dense_u32_no_header_multi_member_gz_dir_shards_and_edges_only_external() {
    let dir = temp_dir("m1b_sharded_gz");
    let nodes_dir = dir.join("nodes_shards");
    let edges_dir = dir.join("edges_shards");
    fs::create_dir_all(&nodes_dir).unwrap();
    fs::create_dir_all(&edges_dir).unwrap();

    // Multi-member .gz shards (each file contains TWO concatenated gzip members!) in lexicographical dir order.
    // Intentionally omit trailing newline on shard 0 to verify ChainedShardReader synthetic newline injection!
    fs::write(
        nodes_dir.join("part-00000.tsv.gz"),
        encode_multi_member_gz(&[b"0\tcom.alpha\n1\torg.beta\n", b"2\tnet.gamma"]),
    )
    .unwrap();
    fs::write(nodes_dir.join("part-00001.tsv.gz"), encode_multi_member_gz(&[b"3\tio.delta\n", b"4\tedu.epsilon\n"]))
        .unwrap();

    fs::write(edges_dir.join("part-00000.tsv.gz"), encode_multi_member_gz(&[b"0\t1\n1\t2\n", b"2\t3"])).unwrap();
    fs::write(edges_dir.join("part-00001.tsv.gz"), encode_multi_member_gz(&[b"3\t4\n", b"4\t0\n"])).unwrap();

    let snap_path = dir.join("cc_dense.rgraph");
    let imp = Command::new(rgraph_bin())
        .args([
            "import",
            "--external",
            "--compress-csr",
            "--threads",
            "2",
            "--no-header",
            "--id-mode",
            "dense-u32",
            "--nodes",
            nodes_dir.to_str().unwrap(),
            "--edges",
            edges_dir.to_str().unwrap(),
            "--out",
            snap_path.to_str().unwrap(),
        ])
        .output()
        .expect("run sharded dense import");
    assert!(imp.status.success(), "dense sharded import failed: {}", String::from_utf8_lossy(&imp.stderr));

    // Inspect text and JSON must show compressedCsr = true and 5 nodes / 5 edges.
    let insp = Command::new(rgraph_bin()).args(["inspect", snap_path.to_str().unwrap(), "--verify"]).output().unwrap();
    assert!(insp.status.success(), "inspect failed: {}", String::from_utf8_lossy(&insp.stderr));
    let insp_txt = String::from_utf8_lossy(&insp.stdout);
    assert!(insp_txt.contains("Nodes           : 5"), "{insp_txt}");
    assert!(insp_txt.contains("Edges           : 5"), "{insp_txt}");
    assert!(insp_txt.contains("Compressed CSR  : true"), "{insp_txt}");

    let insp_json =
        Command::new(rgraph_bin()).args(["inspect", snap_path.to_str().unwrap(), "--json"]).output().unwrap();
    assert!(insp_json.status.success());
    let jtxt = String::from_utf8_lossy(&insp_json.stdout);
    assert!(jtxt.contains("\"compressedCsr\":true"), "{jtxt}");

    // Query path across nodes from shard 0 to shard 1.
    let path_out = Command::new(rgraph_bin())
        .args(["path", snap_path.to_str().unwrap(), "com.alpha", "edu.epsilon", "--direction", "outgoing", "--json"])
        .output()
        .unwrap();
    assert!(path_out.status.success(), "stderr: {}", String::from_utf8_lossy(&path_out.stderr));
    let ptxt = String::from_utf8_lossy(&path_out.stdout);
    assert!(ptxt.contains("\"found\":true"), "{ptxt}");
    assert!(ptxt.contains("\"hops\":4"), "{ptxt}");

    // Also test repeatable --nodes / --edges with CSV headers (header on shard 1 must be skipped!)
    // AND edges-only --external!
    let n0 = dir.join("n0.csv.gz");
    let n1 = dir.join("n1.csv");
    let e0 = dir.join("e0.csv");
    let e1 = dir.join("e1.csv.gz");
    fs::write(&n0, encode_multi_member_gz(&[b"key,label\na1,Acc\n", b"a2,Acc\n"])).unwrap();
    fs::write(&n1, "key,label\na3,Acc\na4,Acc\n").unwrap();
    fs::write(&e0, "src,dst,type\na1,a2,WIRE\n").unwrap();
    fs::write(&e1, encode_multi_member_gz(&[b"src,dst,type\na2,a3,WIRE\n", b"a3,a4,WIRE\n"])).unwrap();

    let rep_snap = dir.join("repeatable.rgraph");
    let imp_rep = Command::new(rgraph_bin())
        .args([
            "import",
            "--external",
            "--nodes",
            n0.to_str().unwrap(),
            "--nodes",
            n1.to_str().unwrap(),
            "--edges",
            e0.to_str().unwrap(),
            "--edges",
            e1.to_str().unwrap(),
            "--out",
            rep_snap.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(imp_rep.status.success(), "repeatable import failed: {}", String::from_utf8_lossy(&imp_rep.stderr));
    let rep_insp = Command::new(rgraph_bin())
        .args(["inspect", rep_snap.to_str().unwrap(), "--verify", "--json"])
        .output()
        .unwrap();
    assert!(rep_insp.status.success());
    let rep_json = String::from_utf8_lossy(&rep_insp.stdout);
    assert!(rep_json.contains("\"nodeCount\":4"), "{rep_json}");
    assert!(rep_json.contains("\"edgeCount\":3"), "{rep_json}");

    // Edges-only --external (no --nodes) with repeatable sharded edges + --compress-csr!
    let eo_snap = dir.join("eo_ext.rgraph");
    let imp_eo = Command::new(rgraph_bin())
        .args([
            "import",
            "--external",
            "--compress-csr",
            "--edges",
            e0.to_str().unwrap(),
            "--edges",
            e1.to_str().unwrap(),
            "--out",
            eo_snap.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(imp_eo.status.success(), "edges-only external failed: {}", String::from_utf8_lossy(&imp_eo.stderr));
    let eo_path = Command::new(rgraph_bin())
        .args(["path", eo_snap.to_str().unwrap(), "a1", "a4", "--direction", "outgoing", "--json"])
        .output()
        .unwrap();
    assert!(eo_path.status.success(), "stderr: {}", String::from_utf8_lossy(&eo_path.stderr));
    assert!(String::from_utf8_lossy(&eo_path.stdout).contains("\"hops\":3"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cli_compress_decompress_inspect_and_trusted_open_end_to_end() {
    let dir = temp_dir("m1b_compress_trusted");
    let flat_snap = dir.join("flat.rgraph");
    let comp_snap = dir.join("comp.rgraph");
    let decomp_snap = dir.join("decomp.rgraph");

    let gen_cmd = Command::new(rgraph_bin())
        .args(["generate", "--nodes", "200", "--avg-degree", "8", "--seed", "99", "--out", flat_snap.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(gen_cmd.status.success(), "generate failed: {}", String::from_utf8_lossy(&gen_cmd.stderr));

    // 1. same_existing_path guard rejects in-place compress & decompress with exit 2.
    let same_c = Command::new(rgraph_bin())
        .args(["compress", flat_snap.to_str().unwrap(), flat_snap.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(same_c.status.code(), Some(2), "expected exit 2 for in-place compress");

    // 2. rgraph compress --json produces valid compressed snapshot.
    let comp = Command::new(rgraph_bin())
        .args(["compress", flat_snap.to_str().unwrap(), comp_snap.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(comp.status.success(), "compress failed: {}", String::from_utf8_lossy(&comp.stderr));
    let comp_json = String::from_utf8_lossy(&comp.stdout);
    assert!(comp_json.contains("\"action\":\"compress\""), "{comp_json}");
    assert!(comp_json.contains("\"inputBytes\":"), "{comp_json}");
    assert!(comp_json.contains("\"outputBytes\":"), "{comp_json}");
    assert!(comp_json.contains("\"ratio\":"), "{comp_json}");

    // 3. inspect confirms compressedCsr = true (text and json) and verifies checksums.
    let insp_c = Command::new(rgraph_bin())
        .args(["inspect", comp_snap.to_str().unwrap(), "--verify", "--json"])
        .output()
        .unwrap();
    assert!(insp_c.status.success(), "inspect comp failed: {}", String::from_utf8_lossy(&insp_c.stderr));
    assert!(String::from_utf8_lossy(&insp_c.stdout).contains("\"compressedCsr\":true"));

    // 4. rgraph decompress restores flat CSR cleanly (and rejects in-place).
    let same_d = Command::new(rgraph_bin())
        .args(["decompress", comp_snap.to_str().unwrap(), comp_snap.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(same_d.status.code(), Some(2), "expected exit 2 for in-place decompress");

    let decomp = Command::new(rgraph_bin())
        .args(["decompress", comp_snap.to_str().unwrap(), decomp_snap.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(decomp.status.success(), "decompress failed: {}", String::from_utf8_lossy(&decomp.stderr));
    assert!(String::from_utf8_lossy(&decomp.stdout).contains("Decompressed"));

    let insp_d = Command::new(rgraph_bin())
        .args(["inspect", decomp_snap.to_str().unwrap(), "--verify", "--json"])
        .output()
        .unwrap();
    assert!(insp_d.status.success());
    assert!(String::from_utf8_lossy(&insp_d.stdout).contains("\"compressedCsr\":false"));

    // 5. --trusted-open flag and RGRAPH_TRUSTED_OPEN=1 env var work across query/inspect/bench subcommands,
    //    and --verify enforces Full verification.
    for cmd_args in [
        vec!["inspect", comp_snap.to_str().unwrap(), "--trusted-open"],
        vec!["node", comp_snap.to_str().unwrap(), "#0", "--trusted-open"],
        vec!["find", comp_snap.to_str().unwrap(), "--top-degree", "--limit", "5", "--trusted-open"],
        vec!["path", comp_snap.to_str().unwrap(), "#0", "#10", "--trusted-open", "--json"],
        vec!["yens", comp_snap.to_str().unwrap(), "#0", "#10", "-k", "2", "--trusted-open"],
        vec!["expand", comp_snap.to_str().unwrap(), "#0", "--depth", "1", "--trusted-open"],
        vec!["components", comp_snap.to_str().unwrap(), "--trusted-open"],
        vec!["bench", comp_snap.to_str().unwrap(), "--queries", "5", "-k", "2", "--trusted-open"],
        vec!["path", comp_snap.to_str().unwrap(), "#0", "#10", "--verify", "--json"],
    ] {
        let out = Command::new(rgraph_bin()).args(&cmd_args).output().unwrap();
        assert!(out.status.success(), "cmd {cmd_args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
    }

    // RGRAPH_TRUSTED_OPEN=1 env var test.
    let env_out = Command::new(rgraph_bin())
        .env("RGRAPH_TRUSTED_OPEN", "1")
        .args(["path", comp_snap.to_str().unwrap(), "#0", "#10", "--json"])
        .output()
        .unwrap();
    assert!(env_out.status.success(), "RGRAPH_TRUSTED_OPEN=1 failed: {}", String::from_utf8_lossy(&env_out.stderr));

    // Verify `--verify` genuinely checks section checksums while `--trusted-open` skips section scan:
    // flip 1 byte in a cold payload byte (inside `names.blob` or `keys.blob` near EOF, outside header).
    let tampered = dir.join("tampered.rgraph");
    let mut raw = fs::read(&comp_snap).unwrap();
    let last_nonzero = raw.iter().rposition(|&b| b != 0).unwrap();
    raw[last_nonzero] ^= 0x01;
    fs::write(&tampered, &raw).unwrap();
    let verify_fail =
        Command::new(rgraph_bin()).args(["node", tampered.to_str().unwrap(), "#0", "--verify"]).output().unwrap();
    assert!(!verify_fail.status.success(), "expected --verify to reject tampered payload");
    let trusted_ok =
        Command::new(rgraph_bin()).args(["node", tampered.to_str().unwrap(), "#0", "--trusted-open"]).output().unwrap();
    assert!(
        trusted_ok.status.success(),
        "expected --trusted-open to skip payload checksum scan: {}",
        String::from_utf8_lossy(&trusted_ok.stderr)
    );

    // In-memory import with --compress-csr also works end-to-end.
    let e_csv = dir.join("e.csv");
    let mem_comp = dir.join("mem_comp.rgraph");
    fs::write(&e_csv, "src,dst\nx,y\ny,z\n").unwrap();
    let imp_mc = Command::new(rgraph_bin())
        .args(["import", "--edges", e_csv.to_str().unwrap(), "--compress-csr", "--out", mem_comp.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(imp_mc.status.success(), "in-mem --compress-csr failed: {}", String::from_utf8_lossy(&imp_mc.stderr));
    let mem_comp_insp = Command::new(rgraph_bin())
        .args(["inspect", mem_comp.to_str().unwrap(), "--verify", "--json"])
        .output()
        .unwrap();
    assert!(mem_comp_insp.status.success());
    assert!(String::from_utf8_lossy(&mem_comp_insp.stdout).contains("\"compressedCsr\":true"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cli_chained_shard_empty_first_shard_mid_shard_bom_and_dense_jsonl() {
    let dir = temp_dir("m1b_shard_edge_cases");

    // 1. Empty 0-byte first shard must NOT cause shard 1's CSV header to be skipped!
    let nodes_dir = dir.join("nodes_empty0");
    let edges_dir = dir.join("edges_empty0");
    fs::create_dir_all(&nodes_dir).unwrap();
    fs::create_dir_all(&edges_dir).unwrap();
    fs::write(nodes_dir.join("00_empty.csv"), "").unwrap();
    fs::write(nodes_dir.join("01_first.csv"), "key,label\na1,Acc\na2,Acc\n").unwrap();
    fs::write(nodes_dir.join("02_second.csv"), "key,label\na3,Acc\n").unwrap();
    fs::write(edges_dir.join("00_empty.csv"), "").unwrap();
    fs::write(edges_dir.join("01_first.csv"), "src,dst,type\na1,a2,WIRE\n").unwrap();
    fs::write(edges_dir.join("02_second.csv"), "src,dst,type\na2,a3,WIRE\n").unwrap();

    let snap_empty0 = dir.join("empty0.rgraph");
    let imp0 = Command::new(rgraph_bin())
        .args([
            "import",
            "--external",
            "--nodes",
            nodes_dir.to_str().unwrap(),
            "--edges",
            edges_dir.to_str().unwrap(),
            "--out",
            snap_empty0.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(imp0.status.success(), "empty first shard import failed: {}", String::from_utf8_lossy(&imp0.stderr));
    let insp0 = Command::new(rgraph_bin())
        .args(["inspect", snap_empty0.to_str().unwrap(), "--verify", "--json"])
        .output()
        .unwrap();
    assert!(insp0.status.success());
    let j0 = String::from_utf8_lossy(&insp0.stdout);
    assert!(j0.contains("\"nodeCount\":3") && j0.contains("\"edgeCount\":2"), "{j0}");

    // 2. Mid-shard UTF-8 BOM on shard 1 with --no-header --id-mode dense-u32 (gzipped!) must parse cleanly.
    let bom_n0 = dir.join("bom_n0.tsv.gz");
    let bom_n1 = dir.join("bom_n1.tsv.gz");
    let bom_edges = dir.join("bom_edges.tsv");
    fs::write(&bom_n0, encode_multi_member_gz(&[b"\xEF\xBB\xBF0\thost0\n1\thost1\n"])).unwrap();
    fs::write(&bom_n1, encode_multi_member_gz(&[b"\xEF\xBB\xBF2\thost2\n"])).unwrap();
    fs::write(&bom_edges, "0\t1\n1\t2\n").unwrap();
    let snap_bom = dir.join("bom_dense.rgraph");
    let imp_bom = Command::new(rgraph_bin())
        .args([
            "import",
            "--external",
            "--no-header",
            "--id-mode",
            "dense-u32",
            "--nodes",
            bom_n0.to_str().unwrap(),
            "--nodes",
            bom_n1.to_str().unwrap(),
            "--edges",
            bom_edges.to_str().unwrap(),
            "--out",
            snap_bom.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        imp_bom.status.success(),
        "mid-shard BOM dense import failed: {}",
        String::from_utf8_lossy(&imp_bom.stderr)
    );

    // 3. Edges-only JSONL with --id-mode dense-u32 works in both in-memory and --external modes.
    let eo_jl = dir.join("eo_dense.jsonl");
    fs::write(&eo_jl, "{\"src\":0,\"dst\":4}\n{\"src\":4,\"dst\":2}\n").unwrap();
    for (flag, name) in [(false, "eo_jl_mem.rgraph"), (true, "eo_jl_ext.rgraph")] {
        let out_p = dir.join(name);
        let mut args = vec![
            "import",
            "--id-mode",
            "dense-u32",
            "--edges",
            eo_jl.to_str().unwrap(),
            "--out",
            out_p.to_str().unwrap(),
        ];
        if flag {
            args.push("--external");
        }
        let res = Command::new(rgraph_bin()).args(&args).output().unwrap();
        assert!(
            res.status.success(),
            "dense jsonl eo (external={flag}) failed: {}",
            String::from_utf8_lossy(&res.stderr)
        );
        let insp = Command::new(rgraph_bin())
            .args(["inspect", out_p.to_str().unwrap(), "--verify", "--json"])
            .output()
            .unwrap();
        assert!(insp.status.success());
        let jt = String::from_utf8_lossy(&insp.stdout);
        assert!(jt.contains("\"nodeCount\":5") && jt.contains("\"edgeCount\":2"), "{jt}");
    }

    // 4. Query subcommand --help lists --trusted-open and --verify.
    for sub in ["path", "yens", "components"] {
        let h = Command::new(rgraph_bin()).args([sub, "--help"]).output().unwrap();
        let ht = String::from_utf8_lossy(&h.stdout);
        assert!(ht.contains("--trusted-open") && ht.contains("--verify"), "{sub} help missing verify flags: {ht}");
    }

    let _ = fs::remove_dir_all(&dir);
}
