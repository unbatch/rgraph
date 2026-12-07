use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn find_git_dir() -> Option<PathBuf> {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap_or_else(|_| ".".to_string()));
    for ancestor in manifest_dir.ancestors() {
        let dot_git = ancestor.join(".git");
        if dot_git.join("HEAD").exists() {
            return Some(dot_git);
        }
    }
    None
}

fn main() {
    println!("cargo:rerun-if-env-changed=RGRAPH_GIT_SHA");
    println!("cargo:rerun-if-env-changed=CI_COMMIT_SHORT_SHA");

    if let Some(git_dir) = find_git_dir() {
        let head_path = git_dir.join("HEAD");
        println!("cargo:rerun-if-changed={}", head_path.display());
        if let Ok(head) = fs::read_to_string(&head_path)
            && let Some(ref_path) = head.trim().strip_prefix("ref: ")
        {
            let full = git_dir.join(ref_path);
            if full.exists() {
                println!("cargo:rerun-if-changed={}", full.display());
            }
        }
    }

    let sha = env::var("RGRAPH_GIT_SHA")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| env::var("CI_COMMIT_SHORT_SHA").ok().filter(|s| !s.trim().is_empty()))
        .or_else(|| {
            Command::new("git")
                .args(["rev-parse", "--short=12", "HEAD"])
                .output()
                .ok()
                .filter(|o| o.status.success())
                .and_then(|o| String::from_utf8(o.stdout).ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| "unknown".to_string());

    println!("cargo:rustc-env=RGRAPH_GIT_SHA={sha}");
}
