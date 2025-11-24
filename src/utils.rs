use anyhow::{Context, Result};
use reqwest::blocking;
use std::collections::HashMap;
use std::fs;
use std::path::Path;

/// Remote location for fallback download
const REMOTE_RECORDS_URL: &str =
    "https://physionet.org/content/mimic3wdb-matched/1.0/RECORDS-numerics";

/// Ensure the RECORDS file exists locally; if not, download it.
fn ensure_records_file(path: &str) -> Result<()> {
    let path_obj = Path::new(path);

    if path_obj.exists() {
        return Ok(());
    }

    eprintln!(
        "RECORDS file not found locally at {}. Downloading from {}...",
        path,
        REMOTE_RECORDS_URL
    );

    let resp = blocking::get(REMOTE_RECORDS_URL)
        .with_context(|| "Failed to download RECORDS-numerics from PhysioNet")?;

    if !resp.status().is_success() {
        anyhow::bail!(
            "Failed to download RECORDS-numerics: HTTP {}",
            resp.status()
        );
    }

    let content = resp
        .text()
        .with_context(|| "Failed to read RECORDS-numerics body")?;

    if let Some(parent) = path_obj.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create directory {:?}", parent))?;
        }
    }

    fs::write(path_obj, &content)
        .with_context(|| format!("Failed to save downloaded RECORDS file to {:?}", path_obj))?;

    println!("Downloaded and saved RECORDS-numerics to {}", path);
    Ok(())
}

/// Read RECORDS-numerics and group lines by subject key: "p09/p090012"
/// If the file doesn't exist, it is downloaded first.
pub fn read_records(path: &str) -> Result<HashMap<String, Vec<String>>> {
    ensure_records_file(path)?;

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

/// Check whether a header text matches the configured criteria:
/// - `require_nicu`: if true, Location must contain "nicu"
/// - `require_1hz`:  if true, fs must be 1 Hz
///
/// If a flag is false, that condition is skipped.
/// If both are false, any non-empty header passes.
pub fn header_matches_criteria(
    text: &str,
    require_nicu: bool,
    require_1hz: bool,
) -> bool {
    let mut lines_iter = text.lines();
    let first_line = match lines_iter.next() {
        Some(line) => line,
        None => return false,
    };

    if require_1hz && !fs_1hz_check(first_line) {
        return false;
    }

    if require_nicu && !nicu_location_check(text) {
        return false;
    }

    true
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

/// Check if the header has Location: ... NICU (case-insensitive)
fn nicu_location_check(text: &str) -> bool {
    let lines: Vec<&str> = text.lines().collect();
    for line in lines.iter().rev() {
        if line.contains("Location:") {
            return line.to_lowercase().contains("nicu");
        }
    }
    false
}

/// From a header, extract any filenames that end with n.dat or n.hea.
/// These are on signal lines: first whitespace-separated token.
pub fn extract_numeric_files(text: &str) -> Vec<String> {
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
