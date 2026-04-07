mod extractor;
mod fs;
mod models;

use anyhow::{Context, Result};
use clap::Parser;
use extractor::{extract_all, write_output};
use fs::{resolve_paths, StorageOptions};

#[derive(Parser, Debug)]
#[command(
    name = "planminer",
    version,
    about = "Extract Substrait plans from Spark/Gluten executor logs",
    long_about = None,
)]
struct Cli {
    /// Log file paths or glob patterns (local paths or object store URLs).
    ///
    /// Accepts multiple files from different executors of the same or different
    /// Spark applications. Plans are grouped by AppID and stage.
    ///
    /// Examples:
    ///   /path/to/executor.log
    ///   /logs/**/*.log
    ///   s3://my-bucket/logs/**/*.log
    ///   gs://my-bucket/executor-logs/*.log
    #[arg(required = true, value_name = "PATH")]
    paths: Vec<String>,

    /// Output directory for extracted plans.
    ///
    /// Plans are written as:
    ///   <output_dir>/<app_id>/stage_<stage_id>/plan_<N>.json
    #[arg(short = 'o', long, default_value = "./substrait_plans", value_name = "DIR")]
    output_dir: std::path::PathBuf,

    /// Storage options as a JSON object (for object store authentication).
    ///
    /// S3 keys:     aws_access_key_id, aws_secret_access_key, aws_session_token,
    ///              aws_region, endpoint_url
    /// GCS keys:    google_application_credentials
    /// Azure keys:  azure_storage_account_name, azure_storage_account_key, azure_storage_sas_token
    ///
    /// Example: --storage-options '{"aws_access_key_id":"AKIA...","aws_secret_access_key":"..."}'
    #[arg(long, value_name = "JSON", default_value = "{}")]
    storage_options: String,

    /// Disable the progress bar.
    #[arg(long)]
    no_progress: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let storage_opts: StorageOptions = serde_json::from_str(&cli.storage_options)
        .context("--storage-options must be a valid JSON object")?;

    eprintln!("Resolving paths...");
    let files = resolve_paths(&cli.paths, &storage_opts).await?;
    eprintln!("Found {} file(s) to process.", files.len());

    let collection = extract_all(&files, !cli.no_progress).await?;

    // Print summary.
    let total_plans: usize = collection
        .values()
        .flat_map(|stages| stages.values().map(|r| r.len()))
        .sum();

    eprintln!();
    eprintln!("Summary:");
    eprintln!("  Files scanned  : {}", files.len());
    eprintln!("  Apps found     : {}", collection.len());
    eprintln!("  Unique plans   : {total_plans}");

    let mut app_ids: Vec<&String> = collection.keys().collect();
    app_ids.sort();
    for app_id in &app_ids {
        let stages = &collection[*app_id];
        let mut stage_ids: Vec<&String> = stages.keys().collect();
        stage_ids.sort_by(|a, b| match (a.parse::<u64>(), b.parse::<u64>()) {
            (Ok(na), Ok(nb)) => na.cmp(&nb),
            _ => a.cmp(b),
        });
        eprintln!("  App {app_id}:");
        for stage_id in &stage_ids {
            let count = stages[*stage_id].len();
            eprintln!("    Stage {:>6} : {} unique plan(s)", stage_id, count);
        }
    }

    write_output(&collection, &cli.output_dir)?;

    eprintln!();
    eprintln!("Written to {}", cli.output_dir.display());

    Ok(())
}
