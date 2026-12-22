//! A database that cannot be reached is reported at once, with its address.
use std::{process::Command, time::Instant};

#[test]
fn a_refused_connection_fails_fast_and_names_the_server() {
    // Nothing listens on port 1.
    for (url, server) in [
        ("postgres://app:secret@127.0.0.1:1/shop", "PostgreSQL"),
        ("mysql://app:secret@127.0.0.1:1/shop", "MySQL"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let started = Instant::now();
        let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .env_remove("DATABASE_URL")
            .args(["plan", "--rows", "5", "--db", url])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{stderr}");
        // The pool used to retry for 30 seconds and report its own timeout.
        assert!(started.elapsed().as_secs() < 10, "{:?}", started.elapsed());
        assert!(!stderr.contains("pool timed out"), "{stderr}");
        assert!(
            stderr.contains(&format!("Failed to connect to {server} at 127.0.0.1:1")),
            "{stderr}"
        );
        assert!(!stderr.contains("secret"), "{stderr}");
    }
}
