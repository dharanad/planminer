mod extractor;
mod fs;
mod models;

use anyhow::{Context, Result};
use clap::Parser;
use extractor::{extract_all, write_output, OutputFormat};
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
    /// Examples:
    ///   /path/to/executor.log
    ///   /logs/**/*.log
    ///   s3://my-bucket/logs/**/*.log
    ///   gs://my-bucket/executor-logs/*.log
    #[arg(required = true, value_name = "PATH")]
    paths: Vec<String>,

    /// Output directory for extracted plans.
    #[arg(short = 'o', long, default_value = "./substrait_plans", value_name = "DIR")]
    output_dir: std::path::PathBuf,

    /// Output format.
    ///
    ///   split    — one stage_<id>.json file per stage (default)
    ///   combined — single substrait_plans.json with all stages
    #[arg(short = 'f', long, default_value = "split", value_name = "FORMAT")]
    format: OutputFormat,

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
    eprintln!();
    eprintln!("Summary:");
    eprintln!("  Files scanned : {}", files.len());
    eprintln!("  Stages found  : {}", collection.len());

    let mut stage_ids: Vec<&String> = collection.keys().collect();
    stage_ids.sort_by(|a, b| match (a.parse::<u64>(), b.parse::<u64>()) {
        (Ok(na), Ok(nb)) => na.cmp(&nb),
        _ => a.cmp(b),
    });
    for stage_id in &stage_ids {
        let count = collection[*stage_id].len();
        eprintln!("  Stage {:>6} : {} unique plan(s)", stage_id, count);
    }

    write_output(&collection, &cli.output_dir, &cli.format)?;

    let out = cli.output_dir.display();
    match cli.format {
        OutputFormat::Split => {
            eprintln!();
            eprintln!(
                "Written {} stage file(s) to {}",
                collection.len(),
                out
            );
        }
        OutputFormat::Combined => {
            eprintln!();
            eprintln!("Written combined output to {}/substrait_plans.json", out);
        }
    }

    Ok(())
}
