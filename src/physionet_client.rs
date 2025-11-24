use anyhow::{Context, Result};
use futures::StreamExt;
use reqwest::Client;
use tokio::io::{AsyncWriteExt, BufWriter};

pub struct PhysioNetClient {
    client: Client,
    username: String,
    password: String,
}

impl PhysioNetClient {
    pub fn new(username: String, password: String) -> Result<Self> {
        let client = Client::builder().build()?;
        Ok(Self {
            client,
            username,
            password,
        })
    }

    pub async fn fetch_text(&self, url: &str) -> Result<Option<String>> {
        let resp = self
            .client
            .get(url)
            .basic_auth(&self.username, Some(&self.password))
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

    pub async fn download_file(&self, url: &str, dest: &std::path::Path) -> Result<()> {
        println!("[DL] Starting download: {}", url);

        let resp = self
            .client
            .get(url)
            .basic_auth(&self.username, Some(&self.password))
            .send()
            .await
            .with_context(|| format!("request failed: {}", url))?;

        if !resp.status().is_success() {
            println!("[DL] FAILED (HTTP {}) for {}", resp.status(), url);
            anyhow::bail!("HTTP {} for {}", resp.status(), url);
        }

        let file = std::fs::File::create(dest)
            .with_context(|| format!("creating {:?}", dest))?;

        use tokio::fs::File as TokioFile;

        let mut async_file = BufWriter::new(TokioFile::from_std(file));

        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let bytes = chunk.with_context(|| format!("streaming {}", url))?;
            async_file.write_all(&bytes).await?;
        }
        async_file.flush().await?;

        println!("[DL] Finished download: {} -> {:?}", url, dest);

        Ok(())
    }
}
