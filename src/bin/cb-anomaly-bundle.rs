use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use cb_model_proxy::util::{format_iso_utc, parse_iso_micros};
use flate2::write::GzEncoder;
use flate2::Compression;
use serde_json::{json, Value};

fn create_dir_700(path: &Path, recursive: bool) {
    let mut db = fs::DirBuilder::new();
    db.recursive(recursive);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        db.mode(0o700);
    }
    let _ = db.create(path);
}

fn chmod_600(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

fn walk_matching(root: &Path, prefix_check: &dyn Fn(&str) -> bool, out: &mut Vec<PathBuf>) {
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
            walk_matching(&p, prefix_check, out);
        } else if ft.is_file() {
            if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
                if prefix_check(name) {
                    out.push(p);
                }
            }
        }
    }
}

fn run_capture(cmd: &mut Command) -> (String, String) {
    match cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).output() {
        Ok(out) => (
            String::from_utf8_lossy(&out.stdout).to_string(),
            String::from_utf8_lossy(&out.stderr).to_string(),
        ),
        Err(_) => (String::new(), String::new()),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut root_arg: Option<String> = None;
    let mut trace_id: Option<String> = None;
    let mut output_arg: Option<String> = None;
    let mut margin: i64 = 60;
    let mut journal_units: Vec<String> = Vec::new();
    let mut containers: Vec<String> = Vec::new();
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
        } else if a == "--trace-id" || a.starts_with("--trace-id=") {
            trace_id = Some(val());
        } else if a == "--output" || a.starts_with("--output=") {
            output_arg = Some(val());
        } else if a == "--margin-seconds" || a.starts_with("--margin-seconds=") {
            margin = val().parse().unwrap_or(60);
        } else if a == "--journal-unit" || a.starts_with("--journal-unit=") {
            journal_units.push(val());
        } else if a == "--container" || a.starts_with("--container=") {
            containers.push(val());
        } else {
            eprintln!("unrecognized arguments: {a}");
            std::process::exit(2);
        }
        i += 1;
    }
    let (root_arg, trace_id, output_arg) = match (root_arg, trace_id, output_arg) {
        (Some(r), Some(t), Some(o)) => (r, t, o),
        _ => {
            eprintln!("the following arguments are required: --root --trace-id --output");
            std::process::exit(2);
        }
    };
    let root = match fs::canonicalize(&root_arg) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("root error: {e}");
            std::process::exit(1);
        }
    };
    if root == Path::new("/") || root.components().count() < 4 {
        eprintln!("refusing unsafe telemetry root: {}", root.display());
        std::process::exit(1);
    }
    let output: PathBuf = {
        let p = PathBuf::from(&output_arg);
        if p.is_absolute() {
            p
        } else {
            std::env::current_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(p)
        }
    };
    let mut event_files = Vec::new();
    walk_matching(
        &root,
        &|n| n.starts_with("events-") && n.ends_with(".jsonl"),
        &mut event_files,
    );
    event_files.sort();
    let mut matched: Vec<Value> = Vec::new();
    for f in &event_files {
        let text = match fs::read_to_string(f) {
            Ok(t) => t,
            Err(_) => continue,
        };
        for line in text.lines() {
            if let Ok(event) = serde_json::from_str::<Value>(line) {
                if event.get("trace_id").and_then(|v| v.as_str()) == Some(trace_id.as_str()) {
                    matched.push(event);
                }
            }
        }
    }
    if matched.is_empty() {
        eprintln!("trace not found: {trace_id}");
        std::process::exit(1);
    }
    let mut times: Vec<i64> = matched
        .iter()
        .filter_map(|e| {
            e.get("ts")
                .and_then(|v| v.as_str())
                .and_then(parse_iso_micros)
        })
        .collect();
    if times.is_empty() {
        eprintln!("trace has no valid timestamps");
        std::process::exit(1);
    }
    times.sort();
    let start = times[0] - margin * 1_000_000;
    let end = *times.last().unwrap() + margin * 1_000_000;
    let start_iso = format_iso_utc(start);
    let end_iso = format_iso_utc(end);

    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let temp = std::env::temp_dir().join(format!("bundle-{}-{}", std::process::id(), unique));
    let _ = fs::create_dir_all(&temp);
    let stage = temp.join(format!("trace-{trace_id}"));
    create_dir_700(&stage, false);
    let events_json =
        serde_json::to_string_pretty(&Value::Array(matched.clone())).unwrap_or_default();
    let _ = fs::write(stage.join("events.json"), events_json);
    let captures = stage.join("captures");
    create_dir_700(&captures, false);
    for event in &matched {
        let path_value = event
            .get("capture")
            .and_then(|c| c.get("path"))
            .and_then(|v| v.as_str());
        if let Some(pv) = path_value {
            if let Ok(source) = fs::canonicalize(pv) {
                if source.is_file() && source.starts_with(&root) {
                    if let Some(name) = source.file_name() {
                        let _ = fs::copy(&source, captures.join(name));
                    }
                }
            }
        }
    }
    let mut sample_files = Vec::new();
    walk_matching(
        &root,
        &|n| n.starts_with("node-") && n.ends_with(".jsonl"),
        &mut sample_files,
    );
    sample_files.sort();
    let mut samples_out = String::new();
    for f in &sample_files {
        let text = match fs::read_to_string(f) {
            Ok(t) => t,
            Err(_) => continue,
        };
        for line in text.lines() {
            if let Ok(sample) = serde_json::from_str::<Value>(line) {
                if let Some(ts) = sample
                    .get("ts")
                    .and_then(|v| v.as_str())
                    .and_then(parse_iso_micros)
                {
                    if ts >= start && ts <= end {
                        if let Ok(compact) = serde_json::to_string(&sample) {
                            samples_out.push_str(&compact);
                            samples_out.push('\n');
                        }
                    }
                }
            }
        }
    }
    let _ = fs::write(stage.join("samples.jsonl"), samples_out);
    for unit in &journal_units {
        let (stdout, stderr) = run_capture(Command::new("journalctl").args([
            "-u",
            unit,
            "--since",
            &start_iso,
            "--until",
            &end_iso,
            "--no-pager",
        ]));
        let mut text = stdout;
        if !stderr.is_empty() {
            text.push_str("\nSTDERR:\n");
            text.push_str(&stderr);
        }
        let _ = fs::write(stage.join(format!("journal-{unit}.log")), text);
    }
    for container in &containers {
        let (stdout, stderr) = run_capture(Command::new("docker").args([
            "logs", "--since", &start_iso, "--until", &end_iso, container,
        ]));
        let mut text = stdout;
        if !stderr.is_empty() {
            text.push_str("\nSTDERR:\n");
            text.push_str(&stderr);
        }
        let _ = fs::write(stage.join(format!("docker-{container}.log")), text);
    }
    let capture_count = fs::read_dir(&captures).map(|d| d.count()).unwrap_or(0);
    let manifest = json!({
        "trace_id": trace_id,
        "start": start_iso,
        "end": end_iso,
        "event_count": matched.len(),
        "capture_count": capture_count,
    });
    let _ = fs::write(
        stage.join("manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap_or_default(),
    );
    // chmod files 0600
    let mut stack = vec![stage.clone()];
    while let Some(dir) = stack.pop() {
        if let Ok(entries) = fs::read_dir(&dir) {
            for e in entries.flatten() {
                let p = e.path();
                if e.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                    stack.push(p);
                } else {
                    chmod_600(&p);
                }
            }
        }
    }
    if let Some(parent) = output.parent() {
        create_dir_700(parent, true);
    }
    let file = match File::create(&output) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("cannot create output: {e}");
            std::process::exit(1);
        }
    };
    let enc = GzEncoder::new(file, Compression::default());
    let mut builder = tar::Builder::new(enc);
    let arcname = format!("trace-{trace_id}");
    let _ = builder.append_dir_all(&arcname, &stage);
    let _ = builder.finish();
    drop(builder);
    chmod_600(&output);
    let _ = fs::remove_dir_all(&temp);
    println!("{}", output.display());
}
