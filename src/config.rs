use anyhow::{anyhow, Context, Result};
use dotenvy::dotenv;
use std::env;

#[derive(Debug)]
pub struct Config {
    records_file: String,
    out_dir: String,
    username: String,
    password: String,
    max_connections: usize,
    check_nicu: bool,
    check_1hz: bool,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let cwd = std::env::current_dir()?;
        println!("Current working directory: {}", cwd.display());

        // Make .env OPTIONAL: warn instead of failing hard.
        match dotenv() {
            Ok(path) => {
                println!(".env loaded from: {}", path.display());
            }
            Err(e) => {
                eprintln!(
                    "Warning: could not load .env from {}: {e}",
                    cwd.display()
                );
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

        // Configurable NICU / 1Hz checks (default true if not set or invalid)
        let check_nicu = env::var("CHECK_NICU")
            .ok()
            .and_then(|s| s.parse::<bool>().ok())
            .unwrap_or(true);

        let check_1hz = env::var("CHECK_1HZ")
            .ok()
            .and_then(|s| s.parse::<bool>().ok())
            .unwrap_or(true);

        Ok(Self {
            records_file,
            out_dir,
            username,
            password,
            max_connections,
            check_nicu,
            check_1hz,
        })
    }

    // Getters
    pub fn records_file(&self) -> &str {
        &self.records_file
    }

    pub fn out_dir(&self) -> &str {
        &self.out_dir
    }

    pub fn username(&self) -> &str {
        &self.username
    }

    pub fn password(&self) -> &str {
        &self.password
    }

    pub fn max_connections(&self) -> usize {
        self.max_connections
    }

    pub fn check_nicu(&self) -> bool {
        self.check_nicu
    }

    pub fn check_1hz(&self) -> bool {
        self.check_1hz
    }

    // Example setters (you get your "private with getters/setters" style)
    #[allow(dead_code)]
    pub fn set_max_connections(&mut self, value: usize) {
        self.max_connections = value;
    }

    #[allow(dead_code)]
    pub fn set_check_nicu(&mut self, value: bool) {
        self.check_nicu = value;
    }

    #[allow(dead_code)]
    pub fn set_check_1hz(&mut self, value: bool) {
        self.check_1hz = value;
    }
}
