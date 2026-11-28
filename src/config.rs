use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "medialake",
    version,
    about = "Lightweight Rust streaming & Iceberg lakehouse daemon (replaces Flink + Redpanda Connect + Spark maintenance)"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the long-lived daemon: HTTP webhook relay + Alertmanager poller + Jellyfin sessionizer + Iceberg writer
    Serve(Box<ServeArgs>),
    /// Run daily Apache Iceberg maintenance: compaction, snapshot expiration, and daily_watch aggregate
    Maintenance(MaintenanceArgs),
}

#[derive(Debug, Clone, Args)]
pub struct KafkaConfig {
    /// Comma-separated Kafka bootstrap servers
    #[arg(
        long,
        env = "KAFKA_BROKERS",
        default_value = "lab-kafka-kafka-bootstrap.lab.svc.cluster.local:9092"
    )]
    pub kafka_brokers: String,

    /// Kafka consumer group for watch-sessions processing
    #[arg(
        long,
        env = "KAFKA_GROUP_ID",
        default_value = "medialake-watch-sessions"
    )]
    pub kafka_group_id: String,

    /// Input topic for raw media events (Jellyfin, Sonarr, Radarr)
    #[arg(long, env = "TOPIC_MEDIA_EVENTS", default_value = "media-events")]
    pub topic_media_events: String,

    /// Output topic for sessionized Jellyfin watch sessions
    #[arg(long, env = "TOPIC_WATCH_SESSIONS", default_value = "watch-sessions")]
    pub topic_watch_sessions: String,

    /// Output upsert topic for current playback state per user
    #[arg(long, env = "TOPIC_NOW_PLAYING", default_value = "now-playing")]
    pub topic_now_playing: String,

    /// Output topic for Alertmanager alerts
    #[arg(long, env = "TOPIC_ALERTS_EVENTS", default_value = "alerts-events")]
    pub topic_alerts_events: String,

    /// Start reading from earliest offset when no committed offset exists
    #[arg(long, env = "KAFKA_AUTO_OFFSET_RESET", default_value = "earliest")]
    pub kafka_auto_offset_reset: String,
}

#[derive(Debug, Clone, Args)]
pub struct IcebergConfig {
    /// Iceberg REST catalog URI (e.g. Lakekeeper)
    #[arg(
        long,
        env = "ICEBERG_REST_URI",
        default_value = "http://lakekeeper.lab.svc.cluster.local:8181/catalog"
    )]
    pub iceberg_rest_uri: String,

    /// Iceberg warehouse name
    #[arg(long, env = "ICEBERG_WAREHOUSE", default_value = "lab")]
    pub iceberg_warehouse: String,

    /// Iceberg namespace (database)
    #[arg(long, env = "ICEBERG_NAMESPACE", default_value = "lab")]
    pub iceberg_namespace: String,

    /// S3-compatible endpoint (e.g. SeaweedFS)
    #[arg(
        long,
        env = "S3_ENDPOINT",
        default_value = "http://seaweedfs.lab.svc.cluster.local:8333"
    )]
    pub s3_endpoint: String,

    /// S3 region
    #[arg(long, env = "S3_REGION", default_value = "us-east-1")]
    pub s3_region: String,

    /// S3 access key ID
    #[arg(long, env = "AWS_ACCESS_KEY_ID", default_value = "")]
    pub s3_access_key_id: String,

    /// S3 secret access key
    #[arg(long, env = "AWS_SECRET_ACCESS_KEY", default_value = "")]
    pub s3_secret_access_key: String,

    /// Use S3 path-style access
    #[arg(long, env = "S3_PATH_STYLE_ACCESS", default_value_t = true)]
    pub s3_path_style_access: bool,
}

#[derive(Debug, Clone, Args)]
pub struct ServeArgs {
    /// HTTP bind address for webhooks, /healthz, and /metrics
    #[arg(long, env = "HTTP_ADDR", default_value = "0.0.0.0:4195")]
    pub http_addr: String,

    /// Path to persistent redb state database (pending starts + alert dedupe)
    #[arg(
        long,
        env = "STATE_DB_PATH",
        default_value = "/data/medialake-state.redb"
    )]
    pub state_db_path: PathBuf,

    /// Pending PlaybackStart TTL in hours (matches Flink table.exec.state.ttl)
    #[arg(long, env = "SESSION_TTL_HOURS", default_value_t = 24)]
    pub session_ttl_hours: u64,

    /// Alertmanager base URL (empty disables alert polling)
    #[arg(
        long,
        env = "ALERTMANAGER_URL",
        default_value = "http://kube-prometheus-stack-alertmanager.monitoring.svc.cluster.local:9093"
    )]
    pub alertmanager_url: String,

    /// Alertmanager poll interval in seconds
    #[arg(long, env = "ALERTMANAGER_POLL_SECS", default_value_t = 60)]
    pub alertmanager_poll_secs: u64,

    /// Alert deduplication TTL in hours
    #[arg(long, env = "ALERT_DEDUPE_TTL_HOURS", default_value_t = 72)]
    pub alert_dedupe_ttl_hours: u64,

    /// Iceberg batch flush interval in seconds
    #[arg(long, env = "ICEBERG_FLUSH_SECS", default_value_t = 300)]
    pub iceberg_flush_secs: u64,

    /// Iceberg batch flush threshold in buffered rows
    #[arg(long, env = "ICEBERG_FLUSH_MAX_ROWS", default_value_t = 1000)]
    pub iceberg_flush_max_rows: usize,

    /// Disable webhook ingestion endpoints (/jellyfin, /sonarr, /radarr) and Alertmanager poller
    #[arg(long, env = "NO_RELAY", default_value_t = false)]
    pub no_relay: bool,

    /// Disable Kafka consumer / watch-sessions stream processor
    #[arg(long, env = "NO_SESSIONS", default_value_t = false)]
    pub no_sessions: bool,

    /// Disable Iceberg sink writes (useful for dry testing Kafka-only topics)
    #[arg(long, env = "NO_ICEBERG", default_value_t = false)]
    pub no_iceberg: bool,

    #[command(flatten)]
    pub kafka: KafkaConfig,

    #[command(flatten)]
    pub iceberg: IcebergConfig,
}

#[derive(Debug, Clone, Args)]
pub struct MaintenanceArgs {
    /// Expire snapshots older than this many days
    #[arg(long, env = "EXPIRE_OLDER_THAN_DAYS", default_value_t = 7)]
    pub expire_older_than_days: i64,

    /// Minimum number of recent snapshots to retain
    #[arg(long, env = "RETAIN_LAST_SNAPSHOTS", default_value_t = 10)]
    pub retain_last_snapshots: i32,

    /// Minimum files in a partition before triggering compaction
    #[arg(long, env = "COMPACT_MIN_FILES", default_value_t = 2)]
    pub compact_min_files: usize,

    /// Recalculate daily_watch over the last N days
    #[arg(long, env = "DAILY_WATCH_LOOKBACK_DAYS", default_value_t = 3)]
    pub daily_watch_lookback_days: i64,

    /// Log planned maintenance actions without committing changes
    #[arg(long, env = "DRY_RUN", default_value_t = false)]
    pub dry_run: bool,

    #[command(flatten)]
    pub iceberg: IcebergConfig,
}
