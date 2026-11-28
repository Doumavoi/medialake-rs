mod config;
mod iceberg_sink;
mod kafka;
mod maintenance;
mod metrics;
mod relay;
mod sessionizer;

use crate::config::{Cli, Command, ServeArgs};
use crate::iceberg_sink::{IcebergBatchItem, run_iceberg_flusher};
use crate::kafka::{KrafkaPublisher, connect_kafka, run_sessions_consumer};
use crate::metrics::Metrics;
use crate::relay::{EventPublisher, RelayState, build_router, run_alertmanager_poller};
use crate::sessionizer::{Sessionizer, StateStore};
use anyhow::{Context, Result};
use clap::Parser;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();

    let cli = Cli::parse();
    match cli.command {
        Command::Serve(args) => run_serve(*args).await,
        Command::Maintenance(args) => maintenance::run_maintenance(args).await,
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("medialake=info,tower_http=info,warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .json()
        .init();
}

async fn run_serve(args: ServeArgs) -> Result<()> {
    info!(
        http_addr = %args.http_addr,
        relay = !args.no_relay,
        sessions = !args.no_sessions,
        iceberg = !args.no_iceberg,
        "starting medialake-rs daemon"
    );

    let store = StateStore::open(&args.state_db_path)?;
    let metrics = Arc::new(Metrics::default());

    let kafka = connect_kafka(&args.kafka).await?;
    let producer = Arc::new(
        kafka
            .producer()
            .build()
            .await
            .context("building krafka producer")?,
    );
    let publisher: Arc<dyn EventPublisher> = Arc::new(KrafkaPublisher::new(Arc::clone(&producer)));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Optional Iceberg batch flusher
    let (iceberg_tx, iceberg_handle) = if !args.no_iceberg && !args.no_sessions {
        let (tx, rx) = mpsc::channel::<IcebergBatchItem>(4096);
        let handle = tokio::spawn(run_iceberg_flusher(
            args.iceberg.clone(),
            Duration::from_secs(args.iceberg_flush_secs),
            args.iceberg_flush_max_rows,
            rx,
            Arc::clone(&metrics),
            shutdown_rx.clone(),
        ));
        (Some(tx), Some(handle))
    } else {
        info!("Iceberg sink disabled");
        (None, None)
    };

    // Optional Alertmanager poller
    let alert_handle = if !args.no_relay {
        Some(tokio::spawn(run_alertmanager_poller(
            args.alertmanager_url.clone(),
            args.kafka.topic_alerts_events.clone(),
            Duration::from_secs(args.alertmanager_poll_secs),
            args.alert_dedupe_ttl_hours,
            store.clone(),
            Arc::clone(&publisher),
            Arc::clone(&metrics),
            shutdown_rx.clone(),
        )))
    } else {
        None
    };

    // Optional watch-sessions Kafka consumer
    let sessions_handle = if !args.no_sessions {
        let sessionizer = Sessionizer::new(store.clone(), args.session_ttl_hours);
        let kafka_clone = kafka.clone();
        let kafka_cfg = args.kafka.clone();
        let pub_clone = Arc::clone(&publisher);
        let metrics_clone = Arc::clone(&metrics);
        let rx_clone = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            if let Err(err) = run_sessions_consumer(
                kafka_clone,
                kafka_cfg,
                sessionizer,
                pub_clone,
                iceberg_tx,
                metrics_clone,
                rx_clone,
            )
            .await
            {
                error!(%err, "watch-sessions consumer exited with error");
            }
        }))
    } else {
        info!("watch-sessions consumer disabled");
        None
    };

    // HTTP server (webhooks + /healthz + /metrics)
    let app = build_router(RelayState {
        publisher: Arc::clone(&publisher),
        metrics: Arc::clone(&metrics),
        topic_media_events: args.kafka.topic_media_events.clone(),
        relay_enabled: !args.no_relay,
    });
    let listener = tokio::net::TcpListener::bind(&args.http_addr)
        .await
        .with_context(|| format!("binding HTTP server on {}", args.http_addr))?;
    info!(addr = %args.http_addr, "HTTP server listening");

    let mut http_shutdown = shutdown_rx.clone();
    let http_server = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = http_shutdown.changed().await;
    });

    tokio::select! {
        res = http_server => {
            if let Err(err) = res {
                error!(%err, "HTTP server error");
            }
        }
        _ = wait_for_signal() => {
            info!("shutdown signal received, draining tasks");
        }
    }

    let _ = shutdown_tx.send(true);

    if let Some(h) = sessions_handle {
        let _ = h.await;
    }
    if let Some(h) = alert_handle {
        let _ = h.await;
    }
    if let Some(h) = iceberg_handle {
        let _ = h.await;
    }
    let _ = producer.close().await;
    info!("medialake-rs shut down cleanly");
    Ok(())
}

async fn wait_for_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
