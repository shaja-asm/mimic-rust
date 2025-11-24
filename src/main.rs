mod config;
mod physionet_client;
mod subject_index;
mod utils;
mod app;

use anyhow::Result;
use config::Config;
use app::App;

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::from_env()?;
    let app = App::new(config)?;
    app.run().await
}
