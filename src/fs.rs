use anyhow::{anyhow, Context, Result};
use object_store::{local::LocalFileSystem, path::Path as OsPath, ObjectStore};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use url::Url;

pub type StorageOptions = HashMap<String, String>;

/// A resolved file ready to be read from an object store.
pub struct ResolvedFile {
    pub store: Arc<dyn ObjectStore>,
    pub path: OsPath,
    pub display: String,
}

/// Expand a list of path patterns (local globs or object-store URLs with wildcards)
/// into a flat list of `ResolvedFile`s.
pub async fn resolve_paths(
    patterns: &[String],
    storage_opts: &StorageOptions,
) -> Result<Vec<ResolvedFile>> {
    let mut resolved = Vec::new();
    for pattern in patterns {
        if is_object_store_url(pattern) {
            let mut files = resolve_object_store(pattern, storage_opts).await?;
            resolved.append(&mut files);
        } else {
            let mut files = resolve_local(pattern)?;
            resolved.append(&mut files);
        }
    }
    if resolved.is_empty() {
        anyhow::bail!("No files matched the provided path patterns");
    }
    Ok(resolved)
}

fn is_object_store_url(s: &str) -> bool {
    s.starts_with("s3://")
        || s.starts_with("gs://")
        || s.starts_with("az://")
        || s.starts_with("abfs://")
        || s.starts_with("abfss://")
        || s.starts_with("gcs://")
}

fn resolve_local(pattern: &str) -> Result<Vec<ResolvedFile>> {
    let mut files = Vec::new();
    let store = Arc::new(LocalFileSystem::new()) as Arc<dyn ObjectStore>;

    // If the pattern has no wildcard and points to a directory, recurse into it.
    // The Rust glob crate requires an explicit file component after **: use "/**/*"
    // so that files at any depth (including directly in the directory) are matched.
    let expanded;
    let effective_pattern = if !pattern.contains(['*', '?', '['])
        && std::path::Path::new(pattern).is_dir()
    {
        expanded = format!("{}/**/*", pattern.trim_end_matches('/'));
        &expanded
    } else {
        pattern
    };

    for entry in glob::glob(effective_pattern).with_context(|| format!("Invalid glob pattern: {pattern}"))? {
        let path: PathBuf = entry.with_context(|| "Error reading glob entry")?;
        if path.is_file() {
            let display = path.display().to_string();
            // object_store LocalFileSystem expects absolute paths
            let abs = path
                .canonicalize()
                .with_context(|| format!("Cannot resolve path: {display}"))?;
            let os_path = OsPath::from_filesystem_path(&abs)
                .with_context(|| format!("Cannot convert path: {display}"))?;
            files.push(ResolvedFile {
                store: Arc::clone(&store),
                path: os_path,
                display,
            });
        }
    }
    Ok(files)
}

async fn resolve_object_store(
    pattern: &str,
    storage_opts: &StorageOptions,
) -> Result<Vec<ResolvedFile>> {
    let url = Url::parse(pattern).with_context(|| format!("Invalid URL: {pattern}"))?;
    let (store, prefix, glob_suffix) = build_store_and_prefix(&url, storage_opts)?;

    use futures::StreamExt;
    use object_store::ObjectMeta;

    // When there is no wildcard, first try the path as a single file via HEAD.
    // If found, return it directly. Only fall back to directory listing if it
    // doesn't exist as a file (i.e. it's a directory-style prefix).
    if glob_suffix.is_empty() {
        let obj_path = OsPath::from(prefix.as_str());
        match store.head(&obj_path).await {
            Ok(_) => {
                let display = format!("{}://{}/{}", url.scheme(), url.host_str().unwrap_or(""), prefix);
                return Ok(vec![ResolvedFile {
                    store,
                    path: obj_path,
                    display,
                }]);
            }
            Err(object_store::Error::NotFound { .. }) => {
                // Not a file — fall through to directory listing below.
            }
            Err(e) => {
                return Err(e).context(format!("Error accessing {pattern}"));
            }
        }
    }

    // Wildcard or directory prefix: list objects and filter by glob pattern.
    // List from prefix+"/" to avoid matching sibling keys with the same prefix string.
    let list_prefix = if glob_suffix.is_empty() {
        format!("{}/", prefix.trim_end_matches('/'))
    } else {
        prefix.clone()
    };
    let glob_pattern = build_glob_pattern(&prefix, &glob_suffix);
    let mut list_stream = store.list(Some(&OsPath::from(list_prefix.as_str())));

    let mut files = Vec::new();
    while let Some(meta) = list_stream.next().await {
        let meta: ObjectMeta = meta.context("Error listing object store")?;
        let path_str = meta.location.to_string();
        if glob_matches(&path_str, &glob_pattern) {
            let display = format!("{}/{}", url.scheme(), path_str);
            files.push(ResolvedFile {
                store: Arc::clone(&store),
                path: meta.location,
                display,
            });
        }
    }
    Ok(files)
}

/// Split an object-store URL into (store, prefix_without_wildcard, glob_suffix).
fn build_store_and_prefix(
    url: &Url,
    storage_opts: &StorageOptions,
) -> Result<(Arc<dyn ObjectStore>, String, String)> {
    let scheme = url.scheme();
    let bucket = url
        .host_str()
        .ok_or_else(|| anyhow!("Missing bucket/container in URL: {url}"))?
        .to_string();
    let path = url.path().trim_start_matches('/');

    // Split path at first wildcard character.
    let (prefix, glob_suffix) = split_at_wildcard(path);

    let store: Arc<dyn ObjectStore> = match scheme {
        "s3" => build_s3_store(&bucket, storage_opts)?,
        "gs" | "gcs" => build_gcs_store(&bucket, storage_opts)?,
        "az" | "abfs" | "abfss" => build_azure_store(&bucket, storage_opts)?,
        other => anyhow::bail!("Unsupported object store scheme: {other}"),
    };

    Ok((store, prefix.to_string(), glob_suffix.to_string()))
}

fn split_at_wildcard(path: &str) -> (&str, &str) {
    if let Some(pos) = path.find(['*', '?', '[']) {
        // Walk back to the last '/' before the wildcard.
        let prefix_end = path[..pos].rfind('/').map(|i| i + 1).unwrap_or(0);
        (&path[..prefix_end], &path[prefix_end..])
    } else {
        (path, "")
    }
}

fn build_glob_pattern(prefix: &str, suffix: &str) -> String {
    if suffix.is_empty() {
        // No wildcard — treat as a directory prefix and match all objects under it.
        // Use "{prefix}/**/*" to avoid matching sibling keys and to correctly match
        // files at any depth (the Rust glob crate requires a trailing file component
        // after ** to match actual files).
        format!("{}/**/*", prefix.trim_end_matches('/'))
    } else {
        format!("{prefix}{suffix}")
    }
}

fn glob_matches(path: &str, pattern: &str) -> bool {
    glob::Pattern::new(pattern)
        .map(|p| p.matches(path))
        .unwrap_or(false)
}

fn build_s3_store(bucket: &str, opts: &StorageOptions) -> Result<Arc<dyn ObjectStore>> {
    use object_store::aws::AmazonS3Builder;
    let mut builder = AmazonS3Builder::new().with_bucket_name(bucket);
    if let Some(key) = opts.get("aws_access_key_id") {
        builder = builder.with_access_key_id(key);
    }
    if let Some(secret) = opts.get("aws_secret_access_key") {
        builder = builder.with_secret_access_key(secret);
    }
    if let Some(token) = opts.get("aws_session_token") {
        builder = builder.with_token(token);
    }
    if let Some(region) = opts.get("aws_region").or_else(|| opts.get("region")) {
        builder = builder.with_region(region);
    }
    if let Some(endpoint) = opts.get("endpoint_url").or_else(|| opts.get("aws_endpoint_url")) {
        builder = builder.with_endpoint(endpoint);
    }
    let store = builder.build().context("Failed to build S3 store")?;
    Ok(Arc::new(store))
}

fn build_gcs_store(bucket: &str, opts: &StorageOptions) -> Result<Arc<dyn ObjectStore>> {
    use object_store::gcp::GoogleCloudStorageBuilder;
    let mut builder = GoogleCloudStorageBuilder::new().with_bucket_name(bucket);
    if let Some(creds) = opts
        .get("google_application_credentials")
        .or_else(|| opts.get("service_account_path"))
    {
        builder = builder.with_service_account_path(creds);
    }
    let store = builder.build().context("Failed to build GCS store")?;
    Ok(Arc::new(store))
}

fn build_azure_store(container: &str, opts: &StorageOptions) -> Result<Arc<dyn ObjectStore>> {
    use object_store::azure::MicrosoftAzureBuilder;
    let mut builder = MicrosoftAzureBuilder::new().with_container_name(container);
    if let Some(account) = opts.get("azure_storage_account_name").or_else(|| opts.get("account")) {
        builder = builder.with_account(account);
    }
    if let Some(key) = opts.get("azure_storage_account_key").or_else(|| opts.get("access_key")) {
        builder = builder.with_access_key(key);
    }
    if let Some(sas) = opts.get("azure_storage_sas_token").or_else(|| opts.get("sas_token")) {
        // Parse "key=value&key2=value2" SAS token into query pairs.
        let pairs: Vec<(String, String)> = sas
            .split('&')
            .filter_map(|kv| {
                let mut parts = kv.splitn(2, '=');
                Some((parts.next()?.to_string(), parts.next()?.to_string()))
            })
            .collect();
        builder = builder.with_sas_authorization(pairs);
    }
    let store = builder.build().context("Failed to build Azure store")?;
    Ok(Arc::new(store))
}
