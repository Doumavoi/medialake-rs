use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

/// Lightweight lock-free Prometheus metrics registry.
#[derive(Default)]
pub struct Metrics {
    pub webhook_jellyfin_total: AtomicU64,
    pub webhook_sonarr_total: AtomicU64,
    pub webhook_radarr_total: AtomicU64,
    pub webhook_errors_total: AtomicU64,
    pub alerts_forwarded_total: AtomicU64,
    pub alerts_poll_errors_total: AtomicU64,
    pub events_consumed_total: AtomicU64,
    pub sessions_emitted_total: AtomicU64,
    pub now_playing_emitted_total: AtomicU64,
    pub active_pending_starts: AtomicI64,
    pub iceberg_commits_total: AtomicU64,
    pub iceberg_commit_errors_total: AtomicU64,
    pub iceberg_rows_written_total: AtomicU64,
}

impl Metrics {
    pub fn inc_webhook(&self, source: &str) {
        match source {
            "jellyfin" => self.webhook_jellyfin_total.fetch_add(1, Ordering::Relaxed),
            "sonarr" => self.webhook_sonarr_total.fetch_add(1, Ordering::Relaxed),
            "radarr" => self.webhook_radarr_total.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
    }

    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(2048);
        out.push_str("# HELP medialake_webhooks_total Total webhooks received by source.\n");
        out.push_str("# TYPE medialake_webhooks_total counter\n");
        out.push_str(&format!(
            "medialake_webhooks_total{{source=\"jellyfin\"}} {}\n",
            self.webhook_jellyfin_total.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "medialake_webhooks_total{{source=\"sonarr\"}} {}\n",
            self.webhook_sonarr_total.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "medialake_webhooks_total{{source=\"radarr\"}} {}\n",
            self.webhook_radarr_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP medialake_webhook_errors_total Total webhook forwarding errors.\n");
        out.push_str("# TYPE medialake_webhook_errors_total counter\n");
        out.push_str(&format!(
            "medialake_webhook_errors_total {}\n",
            self.webhook_errors_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP medialake_alerts_forwarded_total Total Alertmanager alerts forwarded to Kafka.\n");
        out.push_str("# TYPE medialake_alerts_forwarded_total counter\n");
        out.push_str(&format!(
            "medialake_alerts_forwarded_total {}\n",
            self.alerts_forwarded_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP medialake_alerts_poll_errors_total Total Alertmanager poll errors.\n");
        out.push_str("# TYPE medialake_alerts_poll_errors_total counter\n");
        out.push_str(&format!(
            "medialake_alerts_poll_errors_total {}\n",
            self.alerts_poll_errors_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP medialake_events_consumed_total Total Kafka media-events consumed.\n");
        out.push_str("# TYPE medialake_events_consumed_total counter\n");
        out.push_str(&format!(
            "medialake_events_consumed_total {}\n",
            self.events_consumed_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP medialake_sessions_emitted_total Total watch sessions emitted.\n");
        out.push_str("# TYPE medialake_sessions_emitted_total counter\n");
        out.push_str(&format!(
            "medialake_sessions_emitted_total {}\n",
            self.sessions_emitted_total.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP medialake_now_playing_emitted_total Total now-playing updates emitted.\n",
        );
        out.push_str("# TYPE medialake_now_playing_emitted_total counter\n");
        out.push_str(&format!(
            "medialake_now_playing_emitted_total {}\n",
            self.now_playing_emitted_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP medialake_active_pending_starts Current number of pending PlaybackStart entries.\n");
        out.push_str("# TYPE medialake_active_pending_starts gauge\n");
        out.push_str(&format!(
            "medialake_active_pending_starts {}\n",
            self.active_pending_starts.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP medialake_iceberg_commits_total Total Iceberg table commits.\n");
        out.push_str("# TYPE medialake_iceberg_commits_total counter\n");
        out.push_str(&format!(
            "medialake_iceberg_commits_total {}\n",
            self.iceberg_commits_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP medialake_iceberg_commit_errors_total Total Iceberg commit errors.\n");
        out.push_str("# TYPE medialake_iceberg_commit_errors_total counter\n");
        out.push_str(&format!(
            "medialake_iceberg_commit_errors_total {}\n",
            self.iceberg_commit_errors_total.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP medialake_iceberg_rows_written_total Total rows committed to Iceberg.\n",
        );
        out.push_str("# TYPE medialake_iceberg_rows_written_total counter\n");
        out.push_str(&format!(
            "medialake_iceberg_rows_written_total {}\n",
            self.iceberg_rows_written_total.load(Ordering::Relaxed)
        ));

        out
    }
}
