use anyhow::{anyhow, Context, Result};
use dotenvy::dotenv;
use futures::{stream, StreamExt};
use reqwest::Client;
use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::path::Path;
use std::sync::Arc;

const BASE_URL: &str = "https://physionet.org/files/mimic3wdb-matched/1.0/";

#[derive(Debug)]
struct Args {
    /// Path to RECORDS-numerics file RECORDS_FILE
    records_file: String,
    /// Output directory OUT_DIR
    out_dir: String,
    /// PhysioNet username PHYSIONET_USERNAME
    username: String,
    /// PhysioNet password PHYSIONET_PASSWORD
    password: String,
    /// Maximum concurrent HTTP requests MAX_CONNECTIONS
    max_connections: usize,
}

impl Args {
    fn from_env() -> Result<Self> {
        let cwd = std::env::current_dir()?;
        println!("Current working directory: {}", cwd.display());

        match dotenv() {
            Ok(path) => {
                println!(".env loaded from: {}", path.display());
            }
            Err(e) => {
                return Err(anyhow!(
                    "Failed to load .env from {}: {e}",
                    cwd.display()
                ));
            }
        }

        let records_file =
            env::var("RECORDS_FILE").unwrap_or_else(|_| "RECORDS-numerics".to_string());
        let out_dir =
            env::var("OUT_DIR").unwrap_or_else(|_| "mimic3_nicu_1hz".to_string());

        let username = env::var("PHYSIONET_USERNAME")
            .context("PHYSIONET_USERNAME not set in environment or .env")?;
        let password = env::var("PHYSIONET_PASSWORD")
            .context("PHYSIONET_PASSWORD not set in environment or .env")?;

        let max_connections = env::var("MAX_CONNECTIONS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(20);

        Ok(Self {
            records_file,
            out_dir,
            username,
            password,
            max_connections,
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::from_env()?;
    run(args).await
}

async fn run(args: Args) -> Result<()> {
    let subjects = read_records(&args.records_file)
        .with_context(|| "Failed to read RECORDS-numerics")?;

    println!("Found {} subjects", subjects.len());

    // Flatten record list and build record to subject map
    let mut all_records = Vec::new();
    let mut record_to_subject: HashMap<String, String> = HashMap::new();
    for (subj, recs) in &subjects {
        for r in recs {
            all_records.push(r.clone());
            record_to_subject.insert(r.clone(), subj.clone());
        }
    }
    println!("Total numeric records: {}", all_records.len());

    let record_to_subject_arc = Arc::new(record_to_subject.clone());

    let client = Client::builder().build()?;
    let client = Arc::new(client);
    let username = Arc::new(args.username);
    let password = Arc::new(args.password);

    // Phase 1: scan headers to find NICU + 1Hz subjects
    println!("Scanning header files for NICU 1Hz signals (parallel)...");

    let max_conc = args.max_connections;

    let subject_matches_init: HashMap<String, bool> =
        subjects.keys().map(|s| (s.clone(), false)).collect();
    let subject_matches = Arc::new(parking_lot::Mutex::new(subject_matches_init));

    let stream = stream::iter(all_records.into_iter().map(|rec| {
        let client = Arc::clone(&client);
        let username = Arc::clone(&username);
        let password = Arc::clone(&password);
        let record_to_subject = Arc::clone(&record_to_subject_arc);
        let subject_matches = Arc::clone(&subject_matches);

        async move {
            let url = format!("{BASE_URL}{rec}.hea");
            match fetch_text(&client, &url, &username, &password).await {
                Ok(Some(text)) => {
                    if check_nicu_1hz(&text) {
                        if let Some(subj) = record_to_subject.get(&rec) {
                            {
                                let mut guard = subject_matches.lock();
                                if let Some(entry) = guard.get_mut(subj) {
                                    *entry = true;
                                }
                            }
                            println!("  MATCH via {}", rec);
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    eprintln!("[WARN] {} -> {}", url, e);
                }
            }
        }
    }))
        .buffer_unordered(max_conc);

    stream.for_each(|_| futures::future::ready(())).await;

    let subject_matches = Arc::try_unwrap(subject_matches)
        .expect("subject_matches still has multiple owners")
        .into_inner();

    let mut nicu_subjects: Vec<String> = subject_matches
        .iter()
        .filter_map(|(s, matched)| if *matched { Some(s.clone()) } else { None })
        .collect();
    nicu_subjects.sort();

    println!("\nNICU 1Hz subjects found: {}", nicu_subjects.len());
    for s in &nicu_subjects {
        println!("  {}", s);
    }

    // Phase 2: Collect all n.hea and n.dat files
    println!("\nCollecting n.dat and n.hea files for matched subjects...");

    // All records belonging to matched subjects
    let mut recs_for_matched_subjects = Vec::new();
    for subj in &nicu_subjects {
        if let Some(recs) = subjects.get(subj) {
            recs_for_matched_subjects.extend(recs.iter().cloned());
        }
    }

    let client2 = Arc::clone(&client);
    let username2 = Arc::clone(&username);
    let password2 = Arc::clone(&password);
    let record_to_subject2 = Arc::clone(&record_to_subject_arc);

    let header_scan_stream = stream::iter(recs_for_matched_subjects.into_iter().map(
        move |rec| {
            let client = Arc::clone(&client2);
            let username = Arc::clone(&username2);
            let password = Arc::clone(&password2);
            let record_to_subject = Arc::clone(&record_to_subject2);

            async move {
                let header_url = format!("{BASE_URL}{rec}.hea");
                let text_opt = fetch_text(&client, &header_url, &username, &password).await.ok()?;
                let text = text_opt?;

                // Directory
                let dir = rec
                    .rsplit_once('/')
                    .map(|(d, _)| d.to_string())
                    .unwrap_or_else(|| "".to_string());

                // Always include the header itself which ends with XXXXXn.hea
                let mut relpaths: HashSet<String> = HashSet::new();
                if rec.ends_with('n') {
                    relpaths.insert(format!("{rec}.hea"));
                }

                // Add any filenames in the header that end with XXXXXn.dat or XXXXXn.hea
                for filename in extract_numeric_files(&text) {
                    let rel = if dir.is_empty() {
                        filename.clone()
                    } else {
                        format!("{}/{}", dir, filename)
                    };
                    relpaths.insert(rel);
                }

                let subj = match record_to_subject.get(&rec) {
                    Some(s) => s.clone(),
                    None => return None,
                };

                // Keep only XXXXXn.hea and XXXXXn.dat
                let paths: Vec<String> = relpaths
                    .into_iter()
                    .filter(|p| p.ends_with("n.hea") || p.ends_with("n.dat"))
                    .collect();

                if paths.is_empty() {
                    None
                } else {
                    Some((subj, paths))
                }
            }
        },
    ))
        .buffer_unordered(max_conc);

    let header_results: Vec<(String, Vec<String>)> = header_scan_stream
        .filter_map(|opt| async move { opt })
        .collect()
        .await;

    let mut all_rel_paths: HashSet<String> = HashSet::new();
    let mut subject_files: HashMap<String, Vec<String>> = HashMap::new();

    for (subj, paths) in header_results {
        let entry = subject_files.entry(subj.clone()).or_default();
        for p in paths {
            all_rel_paths.insert(p.clone());
            entry.push(p);
        }
    }

    println!(
        "Total unique n.hea / n.dat files to download: {}",
        all_rel_paths.len()
    );

    // Subject-level summary
    println!("\n==== Subject Extraction Summary ====\n");
    for subj in &nicu_subjects {
        println!("Subject {subj}:");
        println!("  MATCHED (NICU + 1Hz): true");
        if let Some(files) = subject_files.get(subj) {
            println!("  Files:");
            for f in files {
                println!("    {f}");
            }
        } else {
            println!("  Files: (none discovered with n.hea / n.dat)");
        }
        println!();
    }
    println!("===================================\n");

    // Phase 3: download files
    println!("\nStarting downloads...");

    let out_dir = Arc::new(args.out_dir);
    let client_dl = Arc::clone(&client);
    let username_dl = Arc::clone(&username);
    let password_dl = Arc::clone(&password);

    let download_stream = stream::iter(all_rel_paths.into_iter().map(|rel_path| {
        let client = Arc::clone(&client_dl);
        let username = Arc::clone(&username_dl);
        let password = Arc::clone(&password_dl);
        let out_dir = Arc::clone(&out_dir);

        async move {
            let url = format!("{BASE_URL}{rel_path}");
            let full_path = Path::new(&*out_dir).join(&rel_path);

            if full_path.exists() {
                return;
            }

            if let Some(parent) = full_path.parent() {
                if let Err(e) = fs::create_dir_all(parent) {
                    eprintln!("[WARN] Failed to create dirs for {:?}: {}", full_path, e);
                    return;
                }
            }

            if let Err(e) = download_file(&client, &url, &username, &password, &full_path).await {
                eprintln!("[WARN] Download failed {} -> {:?}: {}", url, full_path, e);
            }
        }
    }))
        .buffer_unordered(max_conc);

    download_stream.for_each(|_| futures::future::ready(())).await;

    println!("\nAll done.");
    Ok(())
}

/// Read RECORDS-numerics and group lines by subject key: "p09/p090012"
fn read_records(path: &str) -> Result<HashMap<String, Vec<String>>> {
    let content = fs::read_to_string(path)
        .with_context(|| format!("Failed to read {}", path))?;

    let mut map: HashMap<String, Vec<String>> = HashMap::new();

    for line in content.lines() {
        let rec = line.trim();
        if rec.is_empty() {
            continue;
        }
        let parts: Vec<_> = rec.split('/').collect();
        let subj_key = if parts.len() >= 2 {
            format!("{}/{}", parts[0], parts[1])
        } else {
            rec.to_string()
        };
        map.entry(subj_key).or_default().push(rec.to_string());
    }

    Ok(map)
}

async fn fetch_text(
    client: &Client,
    url: &str,
    username: &str,
    password: &str,
) -> Result<Option<String>> {
    let resp = client
        .get(url)
        .basic_auth(username, Some(password))
        .send()
        .await
        .with_context(|| format!("request failed: {}", url))?;

    if !resp.status().is_success() {
        eprintln!("[WARN] {} -> HTTP {}", url, resp.status());
        return Ok(None);
    }

    let text = resp
        .text()
        .await
        .with_context(|| format!("reading body failed: {}", url))?;

    Ok(Some(text))
}

async fn download_file(
    client: &Client,
    url: &str,
    username: &str,
    password: &str,
    dest: &Path,
) -> Result<()> {
    let resp = client
        .get(url)
        .basic_auth(username, Some(password))
        .send()
        .await
        .with_context(|| format!("request failed: {}", url))?;

    if !resp.status().is_success() {
        return Err(anyhow!("HTTP {} for {}", resp.status(), url));
    }

    let file = fs::File::create(dest)
        .with_context(|| format!("creating {:?}", dest))?;

    let mut stream = resp.bytes_stream();

    use tokio::fs::File as TokioFile;
    use tokio::io::{AsyncWriteExt, BufWriter};

    let mut async_file = BufWriter::new(TokioFile::from_std(file));

    while let Some(chunk) = stream.next().await {
        let bytes = chunk.with_context(|| format!("streaming {}", url))?;
        async_file.write_all(&bytes).await?;
    }
    async_file.flush().await?;

    Ok(())
}

/// Parse header text and check NICU + 1Hz conditions.
fn check_nicu_1hz(text: &str) -> bool {
    let lines: Vec<&str> = text.lines().collect();
    if lines.is_empty() {
        return false;
    }

    if !fs_1hz_check(lines[0]) {
        return false;
    }

    for line in lines.iter().rev() {
        if line.contains("Location:") {
            return line.to_lowercase().contains("nicu");
        }
    }

    false
}

/// Parse first line of header and check fs == 1Hz.
fn fs_1hz_check(first_line: &str) -> bool {
    let parts: Vec<_> = first_line.split_whitespace().collect();
    if parts.len() < 3 {
        return false;
    }

    let fs_token = parts[2];
    let fs_val = if let Some((num, den)) = fs_token.split_once('/') {
        let num: f64 = match num.parse() {
            Ok(v) => v,
            Err(_) => return false,
        };
        let den: f64 = match den.parse() {
            Ok(v) => v,
            Err(_) => return false,
        };
        if (den - 0.0).abs() < f64::EPSILON {
            return false;
        }
        num / den
    } else {
        match fs_token.parse::<f64>() {
            Ok(v) => v,
            Err(_) => return false,
        }
    };

    (fs_val - 1.0).abs() < 1e-9
}

/// From a header, extract any filenames that end with n.dat or n.hea.
/// These are on signal lines: first whitespace-separated token.
fn extract_numeric_files(text: &str) -> Vec<String> {
    let mut files = Vec::new();
    // Skip the first line (record line), look at the rest
    for line in text.lines().skip(1) {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if let Some(fname) = parts.next() {
            if fname.ends_with("n.dat") || fname.ends_with("n.hea") {
                files.push(fname.to_string());
            }
        }
    }
    files
}
