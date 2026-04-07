# planminer

Extract Substrait plans from Apache Gluten/Spark executor logs. Streams multi-GB log files efficiently, deduplicates plans per stage, and organises output by Spark application ID.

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

Each `plan_N.json` is the pretty-printed Substrait plan JSON for one unique plan variant observed in that stage.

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

### Run against multiple local files

All executor logs from a Spark application can be passed at once. Plans from the same `AppID` are merged automatically:

```bash
planminer -o ./out /var/log/spark/executor-0.log /var/log/spark/executor-1.log
# or with a glob
planminer -o ./out '/var/log/spark/executor-*.log'
```

---

## Accessing files from GCS

### Default credentials (recommended)

If you have the Google Cloud SDK installed and are authenticated, no extra flags are needed:

```bash
gcloud auth application-default login
planminer -o ./out 'gs://my-bucket/spark-logs/app-20240101/**/*.log'
```

The credential lookup order is:
1. `GOOGLE_APPLICATION_CREDENTIALS` environment variable (path to a service account JSON file)
2. `~/.config/gcloud/application_default_credentials.json` (written by `gcloud auth application-default login`)
3. GCE/GKE instance metadata server (when running on Google infrastructure)

### Explicit service account key file

```bash
planminer -o ./out \
  'gs://my-bucket/spark-logs/**/*.log' \
  --storage-options '{"google_application_credentials": "/path/to/service-account.json"}'
```

`service_account_path` is accepted as an alias for `google_application_credentials`:

```bash
--storage-options '{"service_account_path": "/path/to/service-account.json"}'
```

### Glob patterns on GCS

Wildcards work the same as local paths:

```bash
# All .log files under a prefix
planminer -o ./out 'gs://my-bucket/logs/2024-01-01/**/*.log'

# Specific executor log file
planminer -o ./out 'gs://my-bucket/logs/executor-0001.log'
```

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
planminer -o ./out 's3://my-bucket/spark-logs/**/*.log'

# Or with a profile from ~/.aws/credentials
AWS_PROFILE=my-profile planminer -o ./out 's3://my-bucket/spark-logs/**/*.log'
```

### Explicit credentials via `--storage-options`

```bash
planminer -o ./out \
  's3://my-bucket/spark-logs/**/*.log' \
  --storage-options '{
    "aws_access_key_id":     "AKIA...",
    "aws_secret_access_key": "...",
    "aws_region":            "us-east-1"
  }'
```

With a session token (assumed role / STS):

```bash
planminer -o ./out \
  's3://my-bucket/spark-logs/**/*.log' \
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
  's3://my-bucket/logs/**/*.log' \
  --storage-options '{
    "aws_access_key_id":     "minioadmin",
    "aws_secret_access_key": "minioadmin",
    "endpoint_url":          "http://localhost:9000"
  }'
```

`aws_endpoint_url` is accepted as an alias for `endpoint_url`.

### Glob patterns on S3

```bash
# All .log files under a date prefix
planminer -o ./out 's3://my-bucket/logs/2024-01-01/**/*.log'

# Specific file
planminer -o ./out 's3://my-bucket/logs/executor-0001.log'
```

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
