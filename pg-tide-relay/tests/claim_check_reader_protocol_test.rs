//! The deployed relay binary reports its reader protocol without contacting a DB.

use std::process::Command;

#[test]
fn reader_protocol_probe_is_offline_and_machine_readable() {
    let temp = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pg-tide"))
        .arg("--claim-check-reader-protocol")
        .env("PG_TIDE_CONFIG", temp.path().join("missing.toml"))
        .env("PG_TIDE_POSTGRES_URL", "postgres://127.0.0.1:1/postgres")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"1\n");
    assert!(output.stderr.is_empty(), "{output:?}");
}
