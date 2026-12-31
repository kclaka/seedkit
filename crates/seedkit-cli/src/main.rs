use clap::Parser;
use tracing_subscriber::EnvFilter;

mod args;
mod commands;

use args::{Cli, Command};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    // Load project defaults before resolving any datasource or CLI environment flags.
    let _ = dotenvy::dotenv();

    let cli = Cli::parse();

    // Logs go to stderr: stdout carries generated SQL, JSON, CSV, and graphs.
    // RUST_LOG takes precedence over --verbose.
    let default_level = if cli.verbose { "debug" } else { "warn" };
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_level)),
        )
        .with_writer(std::io::stderr)
        .with_target(false)
        .init();

    let seeding = matches!(cli.command, Command::Seed(_));
    let result = match cli.command {
        Command::Init(ref args) => commands::init(args).await,
        Command::Seed(options) => {
            commands::generate::run(&args::GenerateArgs {
                options,
                output: Some("direct".into()),
                format: None,
                copy: false,
                include_keys: false,
            })
            .await
        }
        Command::Generate(ref args) => commands::generate::run(args).await,
        Command::Introspect(ref args) => commands::introspect::run(args).await,
        Command::Plan(ref args) => commands::plan::run(args).await,
        Command::Preview(ref args) => commands::preview::run(args).await,
        Command::Check(ref args) => commands::check::run(args).await,
        Command::Graph(ref args) => commands::graph::run(args).await,
        Command::Sample(ref args) => commands::sample::run(args).await,
        Command::Reset(ref args) => commands::reset::run(args).await,
    };

    if let Err(err) = result {
        // The typed write error already includes the useful database context.
        // Printing its source chain would repeat driver messages and expose values.
        use seedkit_core::error::SeedKitError;
        if matches!(
            err.downcast_ref::<SeedKitError>(),
            Some(SeedKitError::Connection { .. } | SeedKitError::InsertFailed { .. })
        ) {
            eprintln!("Error: {err}");
        } else {
            eprintln!("Error: {err:#}");
        }
        if err.is::<commands::generate::LockDrift>() {
            if seeding {
                eprintln!("\nAfter reviewing the changes, run `seedkit seed --locked --force` to insert rows and update the lock.");
            } else {
                eprintln!("\nAfter reviewing the changes, run `seedkit generate --from-lock --force` to update the lock.");
            }
        }
        std::process::exit(1);
    }
}
