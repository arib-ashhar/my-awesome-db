use anyhow::{Context, Result};
use clap::Parser;
use db_config::DbContext;

use crate::{cli::CliOptions, engine::DatabaseEngine};

mod cli;
mod engine;
mod io_setup;

fn db_main() -> Result<()> {
    let cliOptions = CliOptions::parse();
    let dbContext = DbContext::load_from_file(cliOptions.get_config_path())?;

    let (diskIn, diskOut) = io_setup::setup_disk_io();
    let (monitorIn, monitorOut) = io_setup::setup_monitor_io();

    let mut databaseEngine = DatabaseEngine::new(dbContext, diskIn, diskOut, monitorIn, monitorOut);
    databaseEngine.run()
}

fn main() -> Result<()> {
    db_main().with_context(|| "From Database")
}
