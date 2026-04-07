use crate::fs::ResolvedFile;
use crate::models::{AppCollection, PlanRecord};
use anyhow::{Context, Result};
use futures::StreamExt;
use hex::encode as hex_encode;
use indicatif::{ProgressBar, ProgressStyle};
use object_store::ObjectStore;
use regex::Regex;
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::Path;
use std::sync::OnceLock;
use tokio::io::AsyncBufReadExt;
use tokio_util::io::StreamReader;

static PLAN_HEADER_RE: OnceLock<Regex> = OnceLock::new();

fn plan_header_re() -> &'static Regex {
    PLAN_HEADER_RE.get_or_init(|| {
        Regex::new(
            r"VeloxRuntime\.cc:\d+\].*received substrait::Plan:\s*\[Stage:\s*(\d+)\s+TID:\s*(\S+)\s+QueryID:\s*(\S+)\s+AppID:\s*([^\]]+)\]",
        )
        .expect("Invalid regex")
    })
}

#[derive(Debug)]
enum State {
    Scanning,
    ExpectJson {
        stage_id: String,
        tid: String,
        query_id: String,
        app_id: String,
    },
}

/// Extract substrait plans from a single file into `collection`.
/// Returns the number of new unique plans added.
pub async fn extract_from_file(
    file: &ResolvedFile,
    collection: &mut AppCollection,
    show_progress: bool,
) -> Result<usize> {
    let meta = file
        .store
        .head(&file.path)
        .await
        .with_context(|| format!("Cannot stat file: {}", file.display))?;

    let pb = if show_progress {
        let pb = ProgressBar::new(meta.size as u64);
        pb.set_style(
            ProgressStyle::with_template(
                "{spinner:.cyan} [{bar:40.cyan/blue}] {bytes}/{total_bytes} ({eta}) {msg}",
            )
            .unwrap()
            .progress_chars("=>-"),
        );
        pb.set_message(
            std::path::Path::new(&file.display)
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or(&file.display)
                .to_string(),
        );
        Some(pb)
    } else {
        None
    };

    let get_result = file
        .store
        .get(&file.path)
        .await
        .with_context(|| format!("Cannot open file: {}", file.display))?;

    let byte_stream = get_result.into_stream().map(|r| {
        r.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    });
    let stream_reader = StreamReader::new(byte_stream);
    let mut buf_reader = tokio::io::BufReader::new(stream_reader);
    let mut raw_line: Vec<u8> = Vec::new();

    let mut state = State::Scanning;
    let mut bytes_read: u64 = 0;
    let mut new_plans: usize = 0;
    let re = plan_header_re();

    loop {
        raw_line.clear();
        let n = buf_reader.read_until(b'\n', &mut raw_line).await?;
        if n == 0 {
            break; // EOF
        }
        // Strip \r\n or \n
        if raw_line.last() == Some(&b'\n') {
            raw_line.pop();
            if raw_line.last() == Some(&b'\r') {
                raw_line.pop();
            }
        }
        // Lossy decode: invalid UTF-8 bytes become U+FFFD, which won't match the
        // plan header regex or parse as JSON, so binary preambles are safely ignored.
        let line = String::from_utf8_lossy(&raw_line);

        bytes_read += n as u64;
        if let Some(ref pb) = pb {
            pb.set_position(bytes_read.min(meta.size as u64));
        }

        match state {
            State::Scanning => {
                if let Some(caps) = re.captures(&line) {
                    state = State::ExpectJson {
                        stage_id: caps[1].to_string(),
                        tid: caps[2].to_string(),
                        query_id: caps[3].to_string(),
                        app_id: caps[4].trim().to_string(),
                    };
                }
            }
            State::ExpectJson {
                ref stage_id,
                ref tid,
                ref query_id,
                ref app_id,
            } => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                // This line should be the JSON plan.
                match serde_json::from_str::<serde_json::Value>(trimmed) {
                    Ok(plan) => {
                        let hash = sha256_hex(trimmed);
                        let stage_entry = collection
                            .entry(app_id.clone())
                            .or_default()
                            .entry(stage_id.clone())
                            .or_default();
                        if !stage_entry.contains_key(&hash) {
                            stage_entry.insert(
                                hash,
                                PlanRecord {
                                    stage_id: stage_id.clone(),
                                    tid: tid.clone(),
                                    query_id: query_id.clone(),
                                    app_id: app_id.clone(),
                                    plan,
                                },
                            );
                            new_plans += 1;
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "Warning: expected JSON after plan header but got parse error: {e}. \
                             Line: {trimmed:.120}"
                        );
                    }
                }
                state = State::Scanning;
            }
        }
    }

    if let Some(pb) = pb {
        pb.finish_and_clear();
    }

    Ok(new_plans)
}

/// Extract plans from all resolved files, printing per-file status.
pub async fn extract_all(files: &[ResolvedFile], show_progress: bool) -> Result<AppCollection> {
    let mut collection = AppCollection::new();
    let total = files.len();

    for (i, file) in files.iter().enumerate() {
        let prefix = format!("[{}/{}]", i + 1, total);
        eprint!("{prefix} {}", file.display);
        std::io::stderr().flush().ok();

        match extract_from_file(file, &mut collection, show_progress).await {
            Ok(new) => eprintln!(" — {new} new unique plan(s)"),
            Err(e) => eprintln!("\n  Warning: skipping file due to error: {e}"),
        }
    }

    Ok(collection)
}

/// Write extracted plans to disk.
///
/// Output layout:
///   <output_dir>/<app_id>/stage_<stage_id>/plan_<N>.json
///
/// Each plan file contains the pretty-printed Substrait plan JSON.
pub fn write_output(collection: &AppCollection, output_dir: &Path) -> Result<()> {
    for (app_id, stages) in collection {
        let mut stage_ids: Vec<&String> = stages.keys().collect();
        stage_ids.sort_by(|a, b| match (a.parse::<u64>(), b.parse::<u64>()) {
            (Ok(na), Ok(nb)) => na.cmp(&nb),
            _ => a.cmp(b),
        });

        for stage_id in stage_ids {
            let records = &stages[stage_id];
            let stage_dir = output_dir.join(app_id).join(format!("stage_{stage_id}"));
            std::fs::create_dir_all(&stage_dir).with_context(|| {
                format!("Cannot create directory: {}", stage_dir.display())
            })?;

            for (i, record) in records.values().enumerate() {
                let file_path = stage_dir.join(format!("plan_{}.json", i + 1));
                let json = serde_json::to_string_pretty(&record.plan)
                    .context("Failed to serialize plan")?;
                std::fs::write(&file_path, json)
                    .with_context(|| format!("Cannot write {}", file_path.display()))?;
            }
        }
    }

    Ok(())
}

fn sha256_hex(s: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(s.as_bytes());
    hex_encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::ResolvedFile;
    use object_store::local::LocalFileSystem;
    use object_store::path::Path as OsPath;
    use std::sync::Arc;
    use tempfile::NamedTempFile;
    use std::io::Write;

    fn make_log(entries: &[(&str, &str, &str, &str, &str)]) -> String {
        // entries: (stage, tid, query_id, app_id, json_plan)
        let mut log = String::new();
        for (stage, tid, qid, app, json) in entries {
            log.push_str(&format!(
                "I0407 23:26:43.729497 2004426 VeloxRuntime.cc:77] ################################################## received substrait::Plan: [Stage: {stage} TID: {tid} QueryID: {qid} AppID: {app}]\n"
            ));
            log.push_str(json);
            log.push('\n');
        }
        log
    }

    async fn extract_from_str(content: &str) -> AppCollection {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(content.as_bytes()).unwrap();
        tmp.flush().unwrap();

        let abs = tmp.path().canonicalize().unwrap();
        let store = Arc::new(LocalFileSystem::new()) as Arc<dyn ObjectStore>;
        let os_path = OsPath::from_filesystem_path(&abs).unwrap();

        let file = ResolvedFile {
            store,
            path: os_path,
            display: abs.display().to_string(),
        };

        let mut collection = AppCollection::new();
        extract_from_file(&file, &mut collection, false)
            .await
            .unwrap();
        collection
    }

    #[tokio::test]
    async fn test_single_plan() {
        let json = r#"{"extensions":[],"relations":[]}"#;
        let log = make_log(&[("3", "4", "5", "local-123", json)]);
        let collection = extract_from_str(&log).await;
        assert_eq!(collection.len(), 1);
        assert_eq!(collection["local-123"].len(), 1);
        assert_eq!(collection["local-123"]["3"].len(), 1);
    }

    #[tokio::test]
    async fn test_deduplication_same_stage() {
        let json = r#"{"extensions":[],"relations":[]}"#;
        // Same plan repeated 3 times in stage 3.
        let log = make_log(&[
            ("3", "4", "5", "local-123", json),
            ("3", "5", "5", "local-123", json),
            ("3", "6", "5", "local-123", json),
        ]);
        let collection = extract_from_str(&log).await;
        assert_eq!(collection["local-123"].len(), 1);
        assert_eq!(collection["local-123"]["3"].len(), 1, "duplicate plans must be deduped");
    }

    #[tokio::test]
    async fn test_multiple_stages() {
        let json3 = r#"{"extensions":[],"relations":[{"root":{"input":{}}}]}"#;
        let json5 = r#"{"extensions":[{"extensionFunction":{"name":"count:req_i64"}}],"relations":[]}"#;
        let log = make_log(&[
            ("3", "4", "5", "local-123", json3),
            ("5", "7", "5", "local-123", json5),
            ("3", "8", "5", "local-123", json3), // duplicate of stage 3
        ]);
        let collection = extract_from_str(&log).await;
        assert_eq!(collection["local-123"].len(), 2, "should have two stages");
        assert_eq!(collection["local-123"]["3"].len(), 1);
        assert_eq!(collection["local-123"]["5"].len(), 1);
    }

    #[tokio::test]
    async fn test_noise_lines_ignored() {
        let json = r#"{"extensions":[]}"#;
        let mut log = String::new();
        log.push_str("I0407 23:26:00.000000 1234 SomeOtherFile.cc:10] Some unrelated log line\n");
        log.push_str("I0407 23:26:01.000000 1234 AnotherFile.cc:20] More noise here\n");
        log.push_str(&format!(
            "I0407 23:26:43.729497 2004426 VeloxRuntime.cc:77] ################################################## received substrait::Plan: [Stage: 3 TID: 4 QueryID: 5 AppID: local-123]\n{json}\n"
        ));
        log.push_str("I0407 23:26:44.000000 1234 YetAnother.cc:30] trailing noise\n");
        let collection = extract_from_str(&log).await;
        assert_eq!(collection["local-123"].len(), 1);
        assert_eq!(collection["local-123"]["3"].len(), 1);
    }

    #[tokio::test]
    async fn test_json_parsed_correctly() {
        let json = r#"{"extensions":[{"extensionFunction":{"name":"count:req_i64"}}],"relations":[]}"#;
        let log = make_log(&[("3", "4", "5", "local-123", json)]);
        let collection = extract_from_str(&log).await;
        let record = collection["local-123"]["3"].values().next().unwrap();
        assert_eq!(record.stage_id, "3");
        assert_eq!(record.app_id, "local-123");
        assert!(record.plan.get("extensions").is_some());
    }

    #[tokio::test]
    async fn test_multiple_apps() {
        let json = r#"{"extensions":[],"relations":[]}"#;
        let log = make_log(&[
            ("3", "4", "5", "app-001", json),
            ("3", "4", "5", "app-002", json),
        ]);
        let collection = extract_from_str(&log).await;
        assert_eq!(collection.len(), 2, "should have two apps");
        assert_eq!(collection["app-001"]["3"].len(), 1);
        assert_eq!(collection["app-002"]["3"].len(), 1);
    }
}
