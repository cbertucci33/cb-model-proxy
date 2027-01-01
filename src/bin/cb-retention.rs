use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use cb_model_proxy::capture::{charged, inventory};
use serde_json::json;

fn walk_files(root: &Path, out: &mut Vec<PathBuf>) {
    let entries = match fs::read_dir(root) {
        Ok(e) => e,
        Err(_) => return,
    };
    for entry in entries.flatten() {
        let ft = match entry.file_type() {
            Ok(t) => t,
            Err(_) => continue,
        };
        if ft.is_symlink() {
            continue;
        }
        let p = entry.path();
        if ft.is_dir() {
            walk_files(&p, out);
        } else if ft.is_file() {
            out.push(p);
        }
    }
}

fn mtime_secs(p: &Path) -> f64 {
    fs::symlink_metadata(p)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut root_arg: Option<String> = None;
    let mut days: i64 = 3;
    let mut max_gib: f64 = 20.0;
    let mut i = 1;
    while i < args.len() {
        let a = &args[i];
        let mut val = || -> String {
            if let Some((_, v)) = a.split_once('=') {
                v.to_string()
            } else {
                i += 1;
                args.get(i).cloned().unwrap_or_default()
            }
        };
        if a == "--root" || a.starts_with("--root=") {
            root_arg = Some(val());
        } else if a == "--days" || a.starts_with("--days=") {
            days = val().parse().unwrap_or(3);
        } else if a == "--max-gib" || a.starts_with("--max-gib=") {
            max_gib = val().parse().unwrap_or(20.0);
        } else {
            eprintln!("unrecognized arguments: {a}");
            std::process::exit(2);
        }
        i += 1;
    }
    let root_arg = match root_arg {
        Some(r) => r,
        None => {
            eprintln!("the following arguments are required: --root");
            std::process::exit(2);
        }
    };
    let root = match fs::canonicalize(&root_arg) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("retention root error: {e}");
            std::process::exit(1);
        }
    };
    if root == Path::new("/") || root.components().count() < 4 {
        eprintln!("unsafe telemetry root");
        std::process::exit(1);
    }
    let limit = (max_gib * 1024.0 * 1024.0 * 1024.0) as u64;
    let mut files: Vec<PathBuf> = Vec::new();
    walk_files(&root, &mut files);
    let mut protected: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    for p in &files {
        if p.extension().and_then(|e| e.to_str()) == Some("pin") {
            protected.insert(p.clone());
            protected.insert(p.with_extension("gz"));
        }
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    let cutoff = now - (days as f64) * 86400.0;
    let mut removed = 0u64;
    for p in &files {
        if !protected.contains(p)
            && p.exists()
            && mtime_secs(p) < cutoff
            && fs::remove_file(p).is_ok()
        {
            removed += 1;
        }
    }
    let mut total = inventory(&root);
    let mut remaining: Vec<&PathBuf> = files
        .iter()
        .filter(|p| !protected.contains(*p) && p.exists())
        .collect();
    remaining.sort_by(|a, b| {
        mtime_secs(a)
            .partial_cmp(&mtime_secs(b))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    for p in remaining {
        if total <= limit {
            break;
        }
        let size = charged(p);
        if fs::remove_file(p).is_ok() {
            total = total.saturating_sub(size);
            removed += 1;
        }
    }
    let result = json!({
        "charged_bytes": inventory(&root),
        "limit_bytes": limit,
        "removed": removed,
        "pinned_files": protected.len(),
        "at_capacity": total >= limit,
    });
    println!("{}", result);
}
