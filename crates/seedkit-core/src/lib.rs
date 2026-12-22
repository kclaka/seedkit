// Without live database access, the helpers only it calls go unused.
#![cfg_attr(not(feature = "database"), allow(dead_code, unused_imports))]

pub mod check;
pub mod classify;
pub mod config;
pub mod error;
pub mod generate;
pub mod graph;
pub mod llm;
pub mod lock;
pub mod output;
pub mod sample;
pub mod schema;

// Re-export key types for convenience
pub use error::{Result, SeedKitError};
pub use schema::types::{DatabaseSchema, DatabaseType};
