# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Build (debug)
cargo build

# Build (release)
cargo build --release

# Run all tests
cargo test

# Run a single test by name
cargo test test_deduplication_same_stage

# Run the tool
cargo run -- -o ./out <PATH> [PATH...]
./target/release/planminer -o ./out <PATH> [PATH...]
```

## Architecture

This is a single-binary Rust CLI (`src/main.rs`) with three modules:

**`src/fs.rs` — Path resolution**
- `resolve_paths(patterns, storage_opts)` is the entry point. It dispatches local patterns to `glob::glob()` and object-store URLs (`s3://`, `gs://`/`gcs://`, `az://`/`abfs://`/`abfss://`) to `object_store` list+filter.
- Returns `Vec<ResolvedFile>`, each holding an `Arc<dyn ObjectStore>` + `object_store::path::Path`. Both local files (via `LocalFileSystem`) and remote files use the same interface from this point on.
- For object-store globs: the URL path is split at the first wildcard character into a literal prefix (used for listing) and a glob suffix (used for post-filtering with `glob::Pattern`).

**`src/extractor.rs` — Streaming parser**
- `extract_from_file` reads via `object_store::GetResult::into_stream()` → `tokio_util::io::StreamReader` → `tokio::io::BufReader` → async `lines()`. This streams without loading the full file (handles 10+GB).
- A two-state machine (`Scanning` / `ExpectJson`) drives parsing. `Scanning` looks for lines matching `PLAN_HEADER_RE` (targets `VeloxRuntime.cc` log lines). On match, it transitions to `ExpectJson`, which takes the next non-empty line as the JSON plan.
- Deduplication: each plan is SHA-256 hashed (raw JSON string) and stored in `StageCollection` (`HashMap<stage_id, IndexMap<hash, PlanRecord>>`). Duplicate hashes within a stage are silently dropped.
- `write_output` writes either one `stage_<id>.json` per stage (`split` mode) or a single `substrait_plans.json` (`combined` mode).

**`src/models.rs` — Data types**
- `PlanRecord`: the parsed plan + metadata (stage_id, tid, query_id, app_id).
- `StageCollection` alias and output types (`StageOutput`, `CombinedOutput`) used for JSON serialization.

## Log format this tool targets

Produced by `VeloxRuntime.cc::parsePlan` in Apache Gluten (only when `debugModeEnabled_` is true or a dump file is configured). Each entry is exactly two lines:

```
I<timestamp> <pid> VeloxRuntime.cc:<line>] ################################################## received substrait::Plan: [Stage: 3 TID: 4 QueryID: 5 AppID: local-1775584533314]
{"extensions":[...],"relations":[...]}
```

The JSON is always single-line (produced by `google::protobuf::util::BinaryToJsonStream` without whitespace options).

## Storage options keys

Passed via `--storage-options '{"key":"value"}'`:

| Store | Keys |
|-------|------|
| S3 | `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `aws_region`, `endpoint_url` |
| GCS | `google_application_credentials` (path to service account JSON) |
| Azure | `azure_storage_account_name`, `azure_storage_account_key`, `azure_storage_sas_token` (query-string format) |

## Design decisions and non-obvious implementation details

**Why single-line JSON assumption holds**: Confirmed by reading `ProtobufUtils.cc` in Apache Gluten — `substraitFromPbToJson` uses `google::protobuf::util::BinaryToJsonStream` without the `add_whitespace` option. The JSON will always be compact and single-line, which is why the parser uses a strict two-line state machine rather than multiline accumulation.

**Object-store glob support**: `object_store` doesn't natively support wildcard patterns. The approach is to split the URL path at the first `*`, `?`, or `[` wildcard character into a literal prefix (passed to `store.list()`) and a glob suffix (post-filtered with `glob::Pattern::matches()`). See `split_at_wildcard()` in `src/fs.rs`.

**Azure SAS token format**: `MicrosoftAzureBuilder` does not have a `with_sas_token(str)` method. The correct API is `with_sas_authorization(Vec<(String, String)>)`. The SAS token is expected as a URL query string (`key=value&key2=value2`) which is split into pairs. See `build_azure_store()` in `src/fs.rs`.

**`object_store` feature name**: The GCS feature is `"gcp"`, not `"gcs"` — the Cargo.toml uses `features = ["aws", "gcp", "azure"]`.

**Sequential file processing**: Files are processed one at a time (not concurrently) in `extract_all()`. This is intentional — the bottleneck is I/O, adding concurrency would require locking `StageCollection` and complicate progress reporting for marginal gain. Easy to parallelize later if needed.

**Why `IndexMap` for per-stage records**: `IndexMap` preserves insertion order so plan output is deterministic across runs (same file → same JSON output order). The key is the SHA-256 hash of the raw JSON string.
