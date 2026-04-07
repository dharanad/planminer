# planminer

Extract Substrait plans from Apache Gluten/Spark executor logs. Streams multi-GB log files efficiently, deduplicates plans per stage, and organises output by Spark application ID.

Supports local files, directories, glob patterns, and object store paths (GCS, S3, Azure). Files do not need to have a `.log` extension — YARN aggregated executor logs (which have binary preambles and no extension) are handled correctly.

## Output layout

```
<output_dir>/
└── <app_id>/
    ├── stage_3/
    │   └── plan_1.json
    └── stage_5/
        ├── plan_1.json
        └── plan_2.json
```

Each `plan_N.json` is the pretty-printed Substrait plan JSON for one unique plan variant observed in that stage. Plans are deduplicated per stage across all input files — if 50 task threads execute the same plan, only one file is written.

---

## Building

### Prerequisites

- Rust toolchain — install via [rustup](https://rustup.rs/):
  ```bash
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
  ```

### Debug build (fast compile, slower binary)

```bash
cargo build
./target/debug/planminer --help
```

### Release build (optimised, recommended for production use)

```bash
cargo build --release
./target/release/planminer --help
```

The release profile enables LTO and full optimisation (`opt-level = 3`, `lto = true`, `codegen-units = 1`). Compile time is longer but the resulting binary is significantly faster and smaller.

### Install to `~/.cargo/bin`

```bash
cargo install --path .
planminer --help
```

---

## Testing

### Run all tests

```bash
cargo test
```

### Run a specific test by name

```bash
cargo test test_deduplication_same_stage
```

### Run against the bundled fixture log

```bash
cargo run -- -o /tmp/out tests/fixtures/sample.log
find /tmp/out -type f
cat /tmp/out/local-1775584533314/stage_3/plan_1.json
```

The fixture contains:
- Stage 3: one plan logged by 3 different task threads (deduped to 1 unique plan)
- Stage 5: one unique plan logged by 2 task threads (deduped to 1 unique plan)
- Interleaved unrelated log lines (correctly ignored)

---

## Specifying input paths

planminer accepts any mix of the following in a single invocation:

### Single file

```bash
planminer -o ./out /path/to/executor.log
planminer -o ./out /path/to/yarn-aggregated-log   # no extension needed
```

### Local directory (recurses automatically)

If the path is a directory, all files inside it are processed recursively:

```bash
planminer -o ./out /var/log/spark/app-20240101/
planminer -o ./out /var/log/spark/app-20240101   # trailing slash optional
```

### Glob pattern

```bash
planminer -o ./out '/var/log/spark/**/*.log'
planminer -o ./out '/var/log/spark/executor-*.log'
```

### Multiple files from different executors

All executor logs from the same Spark application can be passed at once. Plans carrying the same `AppID` are merged and deduplicated automatically:

```bash
planminer -o ./out executor-0.log executor-1.log executor-2.log
```

### Object store — single file

```bash
planminer -o ./out 'gs://my-bucket/yarn-logs/.../executor-log-filename'
planminer -o ./out 's3://my-bucket/logs/executor-0001.log'
```

### Object store — directory (all files inside)

Provide a plain prefix URL (no wildcard). planminer first checks if the path is a single object; if not found, it lists everything under that prefix:

```bash
# All executor log files for one application
planminer -o ./out \
  'gs://dataproc-temp-us-central1-.../yarn-logs/dharan/.../application_1775585585198_0001'

planminer -o ./out \
  's3://my-bucket/spark-logs/application_1234567890_0001'
```

### Object store — glob pattern

```bash
planminer -o ./out 'gs://my-bucket/logs/2024-01-01/**/*.log'
planminer -o ./out 's3://my-bucket/logs/2024-01-01/**/*.log'
```

---

## Accessing files from GCS

### Default credentials (recommended)

If you have the Google Cloud SDK installed and are authenticated, no extra flags are needed:

```bash
gcloud auth application-default login
planminer -o ./out 'gs://my-bucket/yarn-logs/.../application_1775585585198_0001'
```

The credential lookup order is:
1. `GOOGLE_APPLICATION_CREDENTIALS` environment variable (path to a service account JSON file)
2. `~/.config/gcloud/application_default_credentials.json` (written by `gcloud auth application-default login`)
3. GCE/GKE instance metadata server (when running on Google infrastructure — Dataproc, GKE, etc.)

### Explicit service account key file

```bash
planminer -o ./out \
  'gs://my-bucket/spark-logs/application_1234/' \
  --storage-options '{"google_application_credentials": "/path/to/service-account.json"}'
```

`service_account_path` is accepted as an alias for `google_application_credentials`.

---

## Accessing files from S3

### Default credentials (recommended)

The standard AWS credential chain is used when no explicit keys are supplied:

1. `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN` environment variables
2. `~/.aws/credentials` file (written by `aws configure`)
3. IAM instance profile / EKS pod identity (when running on AWS infrastructure)

```bash
# Using environment variables
export AWS_ACCESS_KEY_ID=AKIA...
export AWS_SECRET_ACCESS_KEY=...
export AWS_REGION=us-east-1
planminer -o ./out 's3://my-bucket/spark-logs/application_1234/'

# Using a named profile from ~/.aws/credentials
AWS_PROFILE=my-profile planminer -o ./out 's3://my-bucket/spark-logs/application_1234/'
```

### Explicit credentials via `--storage-options`

```bash
planminer -o ./out \
  's3://my-bucket/spark-logs/application_1234/' \
  --storage-options '{
    "aws_access_key_id":     "AKIA...",
    "aws_secret_access_key": "...",
    "aws_region":            "us-east-1"
  }'
```

With a session token (assumed role / STS):

```bash
planminer -o ./out \
  's3://my-bucket/spark-logs/application_1234/' \
  --storage-options '{
    "aws_access_key_id":     "ASIA...",
    "aws_secret_access_key": "...",
    "aws_session_token":     "...",
    "aws_region":            "us-east-1"
  }'
```

### Custom S3-compatible endpoint (MinIO, Ceph, etc.)

```bash
planminer -o ./out \
  's3://my-bucket/logs/' \
  --storage-options '{
    "aws_access_key_id":     "minioadmin",
    "aws_secret_access_key": "minioadmin",
    "endpoint_url":          "http://localhost:9000"
  }'
```

`aws_endpoint_url` is accepted as an alias for `endpoint_url`.

---

## Accessing files from Azure

```bash
planminer -o ./out \
  'az://my-container/spark-logs/application_1234/' \
  --storage-options '{
    "azure_storage_account_name": "mystorageaccount",
    "azure_storage_account_key":  "..."
  }'
```

SAS token (in query-string format):

```bash
  --storage-options '{
    "azure_storage_account_name": "mystorageaccount",
    "azure_storage_sas_token":    "sv=2021-06-08&ss=b&..."
  }'
```

Supported URL schemes: `az://`, `abfs://`, `abfss://`.

---

## Storage options key reference

| Store | Key | Description |
|-------|-----|-------------|
| S3 | `aws_access_key_id` | AWS access key |
| S3 | `aws_secret_access_key` | AWS secret key |
| S3 | `aws_session_token` | STS session token |
| S3 | `aws_region` or `region` | AWS region (e.g. `us-east-1`) |
| S3 | `endpoint_url` or `aws_endpoint_url` | Custom S3-compatible endpoint |
| GCS | `google_application_credentials` or `service_account_path` | Path to service account JSON file |
| Azure | `azure_storage_account_name` or `account` | Storage account name |
| Azure | `azure_storage_account_key` or `access_key` | Storage account key |
| Azure | `azure_storage_sas_token` or `sas_token` | SAS token in query-string format (`k=v&k2=v2`) |
