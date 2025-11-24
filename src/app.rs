use crate::config::Config;
use crate::physionet_client::PhysioNetClient;
use crate::subject_index::SubjectIndex;
use crate::utils::{extract_numeric_files, header_matches_criteria};
use anyhow::Result;
use futures::{stream, StreamExt};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

const BASE_URL: &str = "https://physionet.org/files/mimic3wdb-matched/1.0/";

pub struct App {
    config: Config,
    client: Arc<PhysioNetClient>,
    subject_index: Arc<SubjectIndex>,
}

impl App {
    pub fn new(config: Config) -> Result<Self> {
        let client = PhysioNetClient::new(
            config.username().to_string(),
            config.password().to_string(),
        )?;
        let subject_index = SubjectIndex::from_records_file(config.records_file())?;

        Ok(Self {
            config,
            client: Arc::new(client),
            subject_index: Arc::new(subject_index),
        })
    }

    #[allow(dead_code)]
    pub fn config(&self) -> &Config {
        &self.config
    }

    pub async fn run(&self) -> Result<()> {
        println!(
            "Found {} subjects",
            self.subject_index.subjects_map().len()
        );

        let all_records = self.subject_index.all_records();
        println!("Total numeric records: {}", all_records.len());

        let matched_subjects = self.scan_subjects(all_records).await?;

        println!(
            "\nSubjects matching configured criteria: {}",
            matched_subjects.len()
        );
        for s in &matched_subjects {
            println!("  {}", s);
        }

        let (subject_files, all_rel_paths) =
            self.collect_subject_files(&matched_subjects).await?;

        println!(
            "Total unique n.hea / n.dat files to download: {}",
            all_rel_paths.len()
        );

        // Subject-level summary
        println!("\n==== Subject Extraction Summary ====\n");
        for subj in &matched_subjects {
            println!("Subject {subj}:");
            println!("  MATCHED (criteria): true");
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

        println!("\nStarting downloads...");
        self.download_files(all_rel_paths).await?;

        println!("\nAll done.");
        Ok(())
    }

    async fn scan_subjects(&self, all_records: Vec<String>) -> Result<Vec<String>> {
        println!("Scanning header files for matching criteria (parallel)...");

        let max_conc = self.config.max_connections();

        let subject_matches_init: HashMap<String, bool> = self
            .subject_index
            .subjects_map()
            .keys()
            .map(|s| (s.clone(), false))
            .collect();
        let subject_matches = Arc::new(Mutex::new(subject_matches_init));

        let client = Arc::clone(&self.client);
        let index = Arc::clone(&self.subject_index);
        let subject_matches_arc = Arc::clone(&subject_matches);

        // Capture flags once so we don't borrow self inside async move.
        let require_nicu = self.config.check_nicu();
        let require_1hz = self.config.check_1hz();

        println!(
            "Criteria: NICU={}  1Hz={}",
            require_nicu, require_1hz
        );

        let stream = stream::iter(all_records.into_iter().map(move |rec| {
            let client = Arc::clone(&client);
            let index = Arc::clone(&index);
            let subject_matches = Arc::clone(&subject_matches_arc);

            async move {
                let url = format!("{BASE_URL}{rec}.hea");
                match client.fetch_text(&url).await {
                    Ok(Some(text)) => {
                        if header_matches_criteria(&text, require_nicu, require_1hz) {
                            if let Some(subj) = index.subject_for_record(&rec) {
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

        let mut matched_subjects: Vec<String> = subject_matches
            .iter()
            .filter_map(|(s, matched)| if *matched { Some(s.clone()) } else { None })
            .collect();
        matched_subjects.sort();

        Ok(matched_subjects)
    }

    async fn collect_subject_files(
        &self,
        matched_subjects: &[String],
    ) -> Result<(HashMap<String, Vec<String>>, HashSet<String>)> {
        println!("\nCollecting n.dat and n.hea files for matched subjects...");

        let mut recs_for_matched_subjects = Vec::new();
        for subj in matched_subjects {
            if let Some(recs) = self.subject_index.records_for_subject(subj) {
                recs_for_matched_subjects.extend(recs.iter().cloned());
            }
        }

        let max_conc = self.config.max_connections();
        let client2 = Arc::clone(&self.client);
        let index2 = Arc::clone(&self.subject_index);

        let header_scan_stream =
            stream::iter(recs_for_matched_subjects.into_iter().map(move |rec| {
                let client = Arc::clone(&client2);
                let index = Arc::clone(&index2);

                async move {
                    let header_url = format!("{BASE_URL}{rec}.hea");
                    let text_opt = client.fetch_text(&header_url).await.ok()?;
                    let text = text_opt?;

                    // Directory from record path
                    let dir = rec
                        .rsplit_once('/')
                        .map(|(d, _)| d.to_string())
                        .unwrap_or_else(|| "".to_string());

                    let mut relpaths: HashSet<String> = HashSet::new();

                    // Always include the header itself which ends with XXXXXn.hea
                    if rec.ends_with('n') {
                        relpaths.insert(format!("{rec}.hea"));
                    }

                    for filename in extract_numeric_files(&text) {
                        let rel = if dir.is_empty() {
                            filename.clone()
                        } else {
                            format!("{}/{}", dir, filename)
                        };
                        relpaths.insert(rel);
                    }

                    let subj = match index.subject_for_record(&rec) {
                        Some(s) => s.clone(),
                        None => return None,
                    };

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
            }))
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

        Ok((subject_files, all_rel_paths))
    }

    async fn download_files(&self, all_rel_paths: HashSet<String>) -> Result<()> {
        let out_dir = Arc::new(self.config.out_dir().to_string());
        let client_dl = Arc::clone(&self.client);
        let max_conc = self.config.max_connections();

        println!("[DL] Total files to download: {}", all_rel_paths.len());

        let download_stream = stream::iter(all_rel_paths.into_iter().map(|rel_path| {
            let client = Arc::clone(&client_dl);
            let out_dir = Arc::clone(&out_dir);

            async move {
                let url = format!("{BASE_URL}{rel_path}");
                let full_path = Path::new(&*out_dir).join(&rel_path);

                if full_path.exists() {
                    println!("[DL] Skipping existing file: {:?}", full_path);
                    return;
                }

                println!("[DL] Queueing: {} -> {:?}", url, full_path);

                if let Some(parent) = full_path.parent() {
                    if let Err(e) = fs::create_dir_all(parent) {
                        eprintln!("[WARN] Failed to create dirs for {:?}: {}", full_path, e);
                        return;
                    }
                }

                if let Err(e) = client.download_file(&url, &full_path).await {
                    eprintln!("[WARN] Download failed {} -> {:?}: {}", url, full_path, e);
                }
            }
        }))
            .buffer_unordered(max_conc);

        download_stream.for_each(|_| futures::future::ready(())).await;

        println!("[DL] Download phase completed.");
        Ok(())
    }
}
