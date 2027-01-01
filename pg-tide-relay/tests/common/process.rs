use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// Resolve the same compiled relay for daemon and one-shot E2E invocations.
pub fn relay_binary() -> String {
    std::env::var("PG_TIDE_E2E_RELAY_BIN")
        .or_else(|_| std::env::var("PG_TIDE_RELAY_BIN"))
        .unwrap_or_else(|_| {
            option_env!("CARGO_BIN_EXE_pg-tide")
                .unwrap_or("target/debug/pg-tide")
                .to_string()
        })
}

/// A real `pg-tide` child with bounded shutdown for ignored E2E tests.
pub struct RelayProcess {
    child: Option<Child>,
}

impl RelayProcess {
    pub fn start(database_url: &str, relay_group: &str) -> Self {
        Self::start_with_hook(database_url, relay_group, None)
    }

    pub fn start_with_hook(
        database_url: &str,
        relay_group: &str,
        hook: Option<(&str, &std::path::Path)>,
    ) -> Self {
        Self::start_with_options(database_url, relay_group, hook, false)
    }

    #[allow(dead_code)]
    pub fn start_admitted(database_url: &str, relay_group: &str) -> Self {
        Self::start_with_options(database_url, relay_group, None, true)
    }

    fn start_with_options(
        database_url: &str,
        relay_group: &str,
        hook: Option<(&str, &std::path::Path)>,
        reader_admission: bool,
    ) -> Self {
        let binary = relay_binary();
        let metrics_addr = std::env::var("PG_TIDE_BENCH_METRICS_ADDR")
            .unwrap_or_else(|_| "127.0.0.1:19090".to_string());
        let mut command = Command::new(&binary);
        if let Some((point, marker)) = hook {
            command
                .env("PG_TIDE_FAILPOINT", point)
                .env("PG_TIDE_FAILPOINT_READY", marker);
        }
        if reader_admission {
            command.arg("--claim-check-admission");
        }
        let child = command
            .args([
                "--postgres-url",
                database_url,
                "--relay-group-id",
                relay_group,
                "--metrics-addr",
                &metrics_addr,
                "--log-level",
                "warn",
                "run",
            ])
            .stdout(if reader_admission {
                Stdio::inherit()
            } else {
                Stdio::null()
            })
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap_or_else(|error| panic!("start relay binary {binary}: {error}"));
        Self { child: Some(child) }
    }

    #[cfg(feature = "test-failpoints")]
    pub fn request_shutdown(&self) {
        let pid = self.child.as_ref().unwrap().id().to_string();
        assert!(Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success());
    }

    pub async fn stop(mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let _ = child.kill();
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || child.wait()),
        )
        .await;
    }
}

impl Drop for RelayProcess {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.kill();
        }
    }
}

pub async fn wait_until<F, Fut>(timeout: Duration, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if condition().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition timed out"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
