// pg-tide — relay entry point.
// The relay backends and traits are public API used by external consumers.
// Feature-gated modules have items that are conditionally compiled;
// targeted per-item allows are used in those modules directly.

// Re-use public modules from the library target.
use pg_tide_relay::config;
use pg_tide_relay::coordinator;
use pg_tide_relay::metrics;
use pg_tide_relay::pg_tls;

mod cli;
mod cmd;
mod operator_errors;

use clap::{CommandFactory, Parser};
use futures_util::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::signal;
use tokio::sync::{mpsc, watch, RwLock};
use tracing_subscriber::EnvFilter;

use cli::{Cli, Commands, ConfigCommands, MaintenanceCommands, OutputFormat};
use config::{LogFormat, ProcessOverlay, RelayConfig};

/// v0.27.0: Emit a clap-formatted "missing required argument" error and exit
/// with code 2 when a PostgreSQL URL is absent for a command that requires it.
///
/// Using `Cli::command().error().exit()` produces the same structured output
/// as clap's own validation errors — consistent format, correct exit code, and
/// no bare `eprintln!` calls violating the project logging convention.
fn require_postgres_url(url: &str, for_cmd: &str) {
    if url.is_empty() {
        Cli::command()
            .error(
                clap::error::ErrorKind::MissingRequiredArgument,
                format!("--postgres-url (or $PG_TIDE_POSTGRES_URL) is required for `{for_cmd}`"),
            )
            .exit();
    }
}

fn emit_compatibility_success(
    decision: &pg_tide_relay::compatibility::CompatibilityDecision,
    output_format: OutputFormat,
) -> Result<(), serde_json::Error> {
    if matches!(output_format, OutputFormat::Json) {
        cmd::output::success("run", decision, output_format)
    } else {
        tracing::info!(
            event = "extension_compatibility",
            relay_version = %decision.relay_version,
            extension_version = %decision.extension_version,
            policy_version = %decision.policy_version,
            compatibility_class = %decision.compatibility_class,
            "extension compatibility check passed"
        );
        Ok(())
    }
}

fn emit_compatibility_failure(
    error: &pg_tide_relay::error::RelayError,
    output_format: OutputFormat,
) -> Result<(), serde_json::Error> {
    if matches!(output_format, OutputFormat::Json) {
        cmd::output::failure(
            "run",
            cmd::diagnostic::from_relay_error("postgres.extension", error),
            output_format,
        )
    } else {
        tracing::error!(
            event = "extension_compatibility",
            error_code = pg_tide_relay::compatibility::COMPATIBILITY_ERROR_CODE,
            error = %error,
            "extension compatibility check failed"
        );
        Ok(())
    }
}

fn exit_with_diagnostic(
    command: &str,
    component: &str,
    error: &(dyn std::error::Error + 'static),
    output_format: OutputFormat,
) -> ! {
    if matches!(output_format, OutputFormat::Json) {
        let _ = cmd::output::failure(
            command,
            cmd::diagnostic::from_boxed_error(component, error),
            output_format,
        );
    } else {
        tracing::error!(error = %error, "{command} failed");
    }
    std::process::exit(1);
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    // Like --version, this is an offline build probe. Never read config,
    // connect to PostgreSQL, or start a worker to answer it.
    if cli.claim_check_reader_protocol {
        println!(
            "{}",
            pg_tide_relay::source::outbox::CLAIM_CHECK_READER_PROTOCOL
        );
        return Ok(());
    }

    // Load config from file if provided, then overlay CLI args.
    let mut cfg = if let Some(ref config_path) = cli.config {
        let content = tokio::fs::read_to_string(config_path).await?;
        toml::from_str::<RelayConfig>(&content)?
    } else {
        RelayConfig::default()
    };

    // CLI args take precedence over file config, but only when explicitly
    // supplied.  This preserves process settings loaded from TOML.
    cfg.overlay(ProcessOverlay {
        postgres_url: cli.postgres_url.clone(),
        metrics_addr: cli.metrics_addr.clone(),
        log_format: cli.log_format.as_deref().map(|format| match format {
            "json" => LogFormat::Json,
            _ => LogFormat::Text,
        }),
        log_level: cli.log_level.clone(),
        relay_group_id: cli.relay_group_id.clone(),
        max_owned_pipelines: cli.max_pipelines,
        max_connections: cli.max_connections,
        tenant_id: cli.tenant_id.clone().map(Some),
        sweep_interval_hours: cli.sweep_interval_hours,
        ..ProcessOverlay::default()
    });
    // v0.18.0: --postgres-url-file takes precedence over --postgres-url.
    // Reads the URL from a file to avoid credential exposure in /proc/<pid>/cmdline.
    if let Some(ref url_file) = cli.postgres_url_file {
        let url = tokio::fs::read_to_string(url_file)
            .await
            .map_err(|e| format!("failed to read --postgres-url-file {url_file}: {e}"))?;
        cfg.postgres_url = url.trim().to_string();
    }
    // v0.28.0: Config mode enforcement.
    if cli.config_mode.is_some() {
        eprintln!(
            "warning: `--config-mode` is deprecated and ignored; pipeline authority is PostgreSQL"
        );
    }
    let drain_timeout = Duration::from_secs(cli.drain_timeout);

    // Expand ${ENV:VAR_NAME} placeholders in connection strings.
    cfg = cfg.resolve_env_vars();

    // Initialise tracing.
    init_tracing(&cfg);

    // Dispatch subcommands before checking postgres_url.
    match cli.command {
        Some(Commands::Run) => {}
        Some(Commands::Config(config_cmd)) => match config_cmd {
            ConfigCommands::Validate {
                pipeline,
                postgres_url,
            } => {
                let url = postgres_url
                    .or_else(|| std::env::var("PG_TIDE_POSTGRES_URL").ok())
                    .unwrap_or_else(|| cfg.postgres_url.clone());
                require_postgres_url(&url, "config validate");
                let result =
                    cmd::validate_config::run_validate_config(&url, &pipeline, cli.output_format)
                        .await;
                if let Err(error) = result {
                    exit_with_diagnostic(
                        "config validate",
                        "postgres.catalog",
                        error.as_ref(),
                        cli.output_format,
                    );
                }
                return Ok(());
            }
            ConfigCommands::Export {
                pipeline,
                postgres_url,
            } => {
                let url = postgres_url
                    .or_else(|| std::env::var("PG_TIDE_POSTGRES_URL").ok())
                    .unwrap_or_else(|| cfg.postgres_url.clone());
                require_postgres_url(&url, "config export");
                let data = match cmd::config::run_export(&url, pipeline.as_deref()).await {
                    Ok(data) => data,
                    Err(error) => {
                        exit_with_diagnostic(
                            "config export",
                            "postgres.catalog",
                            error.as_ref(),
                            cli.output_format,
                        );
                    }
                };
                if matches!(cli.output_format, OutputFormat::Json) {
                    cmd::output::success("config export", data, cli.output_format)?;
                } else {
                    let count = data["pipelines"].as_array().map_or(0, Vec::len);
                    println!("Exported {count} pipeline configuration(s).");
                }
                return Ok(());
            }
        },
        Some(Commands::MigrateConfig { postgres_url }) => {
            let url = postgres_url
                .or_else(|| std::env::var("PG_TIDE_POSTGRES_URL").ok())
                .unwrap_or_else(|| cfg.postgres_url.clone());
            require_postgres_url(&url, "migrate-config");
            if let Err(error) = cmd::migrate_config::run_migrate_config(&url).await {
                exit_with_diagnostic(
                    "migrate-config",
                    "postgres.catalog",
                    error.as_ref(),
                    cli.output_format,
                );
            }
            return Ok(());
        }
        Some(Commands::Maintenance(MaintenanceCommands::Sweep {
            outbox,
            batch_size,
            max_batches,
            dry_run,
            postgres_url,
        })) => {
            let url = postgres_url
                .or_else(|| std::env::var("PG_TIDE_POSTGRES_URL").ok())
                .unwrap_or_else(|| cfg.postgres_url.clone());
            require_postgres_url(&url, "maintenance sweep");
            let result = cmd::sweep::run_sweep_with_options(
                &url,
                outbox.as_deref(),
                batch_size,
                max_batches,
                dry_run,
                cli.output_format,
            )
            .await;
            if let Err(error) = result {
                exit_with_diagnostic(
                    "maintenance sweep",
                    "postgres.maintenance",
                    error.as_ref(),
                    cli.output_format,
                );
            }
            return Ok(());
        }
        Some(Commands::Doctor {
            postgres_url,
            bundle,
        }) => {
            let url = postgres_url
                .or_else(|| std::env::var("PG_TIDE_POSTGRES_URL").ok())
                .unwrap_or_else(|| cfg.postgres_url.clone());
            require_postgres_url(&url, "doctor");
            if let Some(bundle_path) = bundle {
                match cmd::doctor::collect_support_bundle(&url, &bundle_path).await {
                    Ok(result) => {
                        tracing::info!(
                            path = %result.path.display(),
                            healthy = result.healthy,
                            "support bundle written"
                        );
                    }
                    Err(error) => {
                        exit_with_diagnostic(
                            "doctor",
                            "support.bundle",
                            error.as_ref(),
                            cli.output_format,
                        );
                    }
                }
            }
            if let Err(error) = cmd::doctor::run_doctor(&url, cli.output_format).await {
                if matches!(cli.output_format, OutputFormat::Json) {
                    std::process::exit(1);
                }
                exit_with_diagnostic(
                    "doctor",
                    "postgres.catalog",
                    error.as_ref(),
                    cli.output_format,
                );
            }
            return Ok(());
        }
        Some(Commands::Replay(replay_cmd)) => {
            if let Err(error) = cmd::replay::run_replay_command(
                replay_cmd,
                &cfg.postgres_url,
                cli.claim_check_admission,
            )
            .await
            {
                exit_with_diagnostic("replay", "relay.replay", error.as_ref(), cli.output_format);
            }
            return Ok(());
        }
        Some(Commands::Status {
            postgres_url,
            inbox_summary,
        }) => {
            let url = postgres_url
                .or_else(|| std::env::var("PG_TIDE_POSTGRES_URL").ok())
                .unwrap_or_else(|| cfg.postgres_url.clone());
            require_postgres_url(&url, "status");
            let result = cmd::status::run_status(&url, inbox_summary, cli.output_format).await;
            if let Err(error) = result {
                exit_with_diagnostic(
                    "status",
                    "postgres.status",
                    error.as_ref(),
                    cli.output_format,
                );
            }
            return Ok(());
        }
        Some(Commands::History {
            pipeline,
            limit,
            since,
            output,
            postgres_url,
        }) => {
            let url = postgres_url
                .or_else(|| std::env::var("PG_TIDE_POSTGRES_URL").ok())
                .unwrap_or_else(|| cfg.postgres_url.clone());
            require_postgres_url(&url, "history");
            if let Err(error) =
                cmd::history::run_history(&url, &pipeline, limit, since.as_deref(), &output).await
            {
                exit_with_diagnostic(
                    "history",
                    "postgres.catalog",
                    error.as_ref(),
                    cli.output_format,
                );
            }
            return Ok(());
        }
        None => {
            eprintln!("warning: commandless relay startup is deprecated; use `run`");
        }
    }

    // v0.25.0: Handle --self-test flag: verify connectivity, schema, and
    // advisory lock, then exit 0 on success or 1 on failure.
    if cli.self_test {
        require_postgres_url(&cfg.postgres_url, "--self-test");
        if let Err(error) =
            cmd::self_test::run_self_test(&cfg.postgres_url, cli.output_format).await
        {
            if matches!(cli.output_format, OutputFormat::Json) {
                std::process::exit(1);
            }
            exit_with_diagnostic(
                "self-test",
                "postgres.catalog",
                error.as_ref(),
                cli.output_format,
            );
        }
        return Ok(());
    }

    require_postgres_url(&cfg.postgres_url, "relay daemon");
    cfg.validate()?;

    // Compatibility is checked before coordinator, LISTEN, metrics, or
    // advisory-lock startup. Unsupported extension versions fail closed.
    let (compatibility_client, compatibility_connection) =
        pg_tls::connect(&cfg.postgres_url).await?;
    tokio::spawn(async move {
        let _ = compatibility_connection.await;
    });
    let compatibility = match pg_tide_relay::compatibility::check_client(
        &compatibility_client,
        env!("CARGO_PKG_VERSION"),
    )
    .await
    {
        Ok(decision) => decision,
        Err(error) => {
            emit_compatibility_failure(error.as_ref(), cli.output_format)?;
            std::process::exit(1);
        }
    };
    emit_compatibility_success(&compatibility, cli.output_format)?;
    if cli.claim_check_admission {
        // A zero-row server read checks the authenticated login, before
        // acquiring ownership or starting the coordinator.
        pg_tide_relay::source::outbox::read_admitted_preview(
            &compatibility_client,
            "admission-probe",
            0,
            0,
            1,
        )
        .await?;
    }

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        relay_group_id = %cfg.relay_group_id,
        "pg-tide starting"
    );

    // v0.15.0: Create a deadpool-postgres connection pool for coordinator
    // metadata operations.  Workers still create their own dedicated
    // connections via pg_tls::connect (one per pipeline).
    let pool = create_coordinator_pool(&cfg.postgres_url, cfg.max_connections)?;

    // Open a dedicated LISTEN connection for hot-reload notifications.
    // poll_message drives the connection I/O and surfaces Notification events;
    // spawning the connection as a background task would silently drop them.
    let (notif_tx, notif_rx) = mpsc::channel::<()>(32);
    // Clone before the async move so the original `notif_tx` remains available
    // for the SIGHUP handler registered further below.
    let notif_tx_pg = notif_tx.clone();
    let notify_url = cfg.postgres_url.clone();
    tokio::spawn(async move {
        while !notif_tx_pg.is_closed() {
            match pg_tls::connect(&notify_url).await {
                Ok((client, mut conn)) => {
                    let listen = async {
                        client.batch_execute("LISTEN tide_relay_config").await?;
                        // Catch up with changes made before LISTEN took effect.
                        let _ = notif_tx_pg.try_send(());
                        notif_tx_pg.closed().await;
                        Ok::<(), tokio_postgres::Error>(())
                    };
                    let drive = async {
                        let mut stream = futures_util::stream::poll_fn(|cx| conn.poll_message(cx));
                        while let Some(message) = stream.next().await {
                            if let tokio_postgres::AsyncMessage::Notification(_) = message? {
                                // A queued scan also covers this notification.
                                let _ = notif_tx_pg.try_send(());
                            }
                        }
                        Ok::<(), tokio_postgres::Error>(())
                    };
                    let result = tokio::select! {
                        result = listen => result,
                        result = drive => result,
                    };
                    if let Err(error) = result {
                        tracing::warn!(%error, "notification subscription interrupted");
                    }
                }
                Err(error) => tracing::warn!(%error, "notification connection failed"),
            }
            tokio::select! {
                _ = notif_tx_pg.closed() => break,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    });

    // Start metrics + health server.
    let relay_metrics = metrics::RelayMetrics::new()?;
    let health_state = Arc::new(RwLock::new(metrics::HealthState::default()));

    metrics::start_metrics_server(
        &cfg.metrics_addr,
        Arc::clone(&relay_metrics),
        Arc::clone(&health_state),
    )
    .await?;

    // Build coordinator.
    let mut coordinator = coordinator::Coordinator::new(
        pool,
        &cfg.relay_group_id,
        Arc::clone(&relay_metrics),
        Arc::clone(&health_state),
    );
    // v0.15.0: Apply max_owned_pipelines from config.
    coordinator.set_max_owned_pipelines(cfg.max_owned_pipelines);
    coordinator.set_reader_admission(cli.claim_check_admission);
    // v0.25.0: Apply tenant_id for multi-tenant relay groups.
    if let Some(ref tid) = cfg.tenant_id {
        coordinator.set_tenant_id(tid.clone());
    }
    // v0.35.0: Apply delivery receipt sweep interval from config.
    coordinator.set_sweep_interval_hours(cfg.sweep_interval_hours);

    // Shutdown watch channel: signal handler sends true when SIGTERM/Ctrl-C arrives.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    // SIGHUP channel: sends a reload notification to the coordinator.
    let notif_tx_sighup = notif_tx.clone();
    tokio::spawn(async move {
        wait_for_shutdown().await;
        let _ = shutdown_tx.send(true);
    });

    // SIGHUP handler: force a full config reload from the database.
    #[cfg(unix)]
    tokio::spawn(async move {
        let mut sighup = match signal::unix::signal(signal::unix::SignalKind::hangup()) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!("failed to install SIGHUP handler: {e}");
                return;
            }
        };
        loop {
            sighup.recv().await;
            tracing::info!("received SIGHUP — forcing config reload");
            let _ = notif_tx_sighup.send(()).await;
        }
    });

    // Run the coordinator discovery loop (blocks until shutdown).
    coordinator
        .run(
            cfg.postgres_url.clone(),
            cfg.default_batch_size,
            Duration::from_secs(cfg.discovery_interval_secs),
            shutdown_rx,
            notif_rx,
        )
        .await?;

    tracing::info!(
        drain_timeout_secs = drain_timeout.as_secs(),
        "pg-tide shutting down — draining in-flight messages"
    );

    // Give active pipelines time to finish their current batch.
    coordinator.drain(drain_timeout).await;

    coordinator.release_all_locks().await?;

    tracing::info!("pg-tide stopped");
    Ok(())
}

fn init_tracing(cfg: &RelayConfig) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&cfg.log_level));

    match cfg.log_format {
        LogFormat::Json => {
            tracing_subscriber::fmt()
                .json()
                .with_env_filter(filter)
                .init();
        }
        LogFormat::Text => {
            tracing_subscriber::fmt().with_env_filter(filter).init();
        }
    }
}

async fn wait_for_shutdown() {
    let ctrl_c = async {
        // v0.23.0: Replace .expect() with graceful degradation so that
        // signal-registration failure on restricted seccomp profiles logs a
        // clear warning and lets the relay continue rather than panicking.
        if let Err(e) = signal::ctrl_c().await {
            tracing::warn!("Ctrl+C signal handler failed: {e}");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(e) => {
                tracing::warn!("failed to install SIGTERM handler: {e}");
                // Fall back to waiting forever on this branch so tokio::select!
                // can still fire on Ctrl+C.
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => { tracing::info!("received Ctrl+C") }
        _ = terminate => { tracing::info!("received SIGTERM") }
    }
}

// ── Connection pool helper ───────────────────────────────────────────────

/// v0.15.0: Create a deadpool-postgres connection pool for coordinator
/// metadata operations.
///
/// The pool is used for short-lived coordinator queries (pipeline discovery,
/// advisory lock management).  Workers create their own dedicated connections
/// via `pg_tls::connect`.
fn create_coordinator_pool(
    url: &str,
    max_size: usize,
) -> Result<deadpool_postgres::Pool, Box<dyn std::error::Error>> {
    let mut cfg = deadpool_postgres::Config::new();
    cfg.url = Some(url.to_string());
    cfg.pool = Some(deadpool_postgres::PoolConfig {
        max_size,
        ..Default::default()
    });
    match pg_tls::parse_ssl_mode_checked(url) {
        Ok(pg_tls::CheckedSslMode::Disable) => cfg
            .create_pool(
                Some(deadpool_postgres::Runtime::Tokio1),
                tokio_postgres::NoTls,
            )
            .map_err(|e| format!("failed to create coordinator connection pool: {e}").into()),
        Ok(pg_tls::CheckedSslMode::Require)
        | Ok(pg_tls::CheckedSslMode::VerifyCa)
        | Ok(pg_tls::CheckedSslMode::VerifyFull) => {
            #[cfg(feature = "native-tls")]
            {
                cfg.create_pool(
                    Some(deadpool_postgres::Runtime::Tokio1),
                    pg_tls::make_tls_connector_for_url(url)?,
                )
                .map_err(|e| {
                    format!("failed to create TLS coordinator connection pool: {e}").into()
                })
            }
            #[cfg(not(feature = "native-tls"))]
            {
                Err(Box::new(pg_tide_relay::error::RelayError::TlsRequired {
                    url: pg_tls::sanitize_connection_url(url),
                }))
            }
        }
        Err(error) => Err(Box::new(error)),
    }
}
