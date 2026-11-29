use crate::metrics::Metrics;
use crate::sessionizer::StateStore;
use anyhow::Result;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;
use tracing::{error, info, warn};

/// Abstract message sink so HTTP relay and Alertmanager poller are trivially testable without Kafka.
pub trait EventPublisher: Send + Sync {
    fn publish<'a>(
        &'a self,
        topic: &'a str,
        key: &'a str,
        payload: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

#[derive(Clone)]
pub struct RelayState {
    pub publisher: Arc<dyn EventPublisher>,
    pub metrics: Arc<Metrics>,
    pub topic_media_events: String,
    pub relay_enabled: bool,
}

pub fn build_router(state: RelayState) -> Router {
    let mut router = Router::new()
        .route("/healthz", get(healthz))
        .route("/ready", get(healthz))
        .route("/ping", get(healthz))
        .route("/metrics", get(metrics_handler));

    if state.relay_enabled {
        router = router
            .route("/jellyfin", post(webhook_jellyfin))
            .route("/sonarr", post(webhook_sonarr))
            .route("/radarr", post(webhook_radarr));
    }

    router.with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn metrics_handler(State(state): State<RelayState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics.render_prometheus(),
    )
}

async fn webhook_jellyfin(State(state): State<RelayState>, body: Bytes) -> impl IntoResponse {
    handle_webhook(state, "jellyfin", body).await
}

async fn webhook_sonarr(State(state): State<RelayState>, body: Bytes) -> impl IntoResponse {
    handle_webhook(state, "sonarr", body).await
}

async fn webhook_radarr(State(state): State<RelayState>, body: Bytes) -> impl IntoResponse {
    handle_webhook(state, "radarr", body).await
}

/// The reception time, or the time the sender says the event happened
/// (`occurred_at_ms`, set on events it had to hold back and resend). Ignored
/// when it is in the future or more than 7 days old.
fn event_time(payload: &Value, now: DateTime<Utc>) -> DateTime<Utc> {
    payload
        .get("occurred_at_ms")
        .and_then(Value::as_str)
        .and_then(|ms| ms.parse().ok())
        .and_then(DateTime::from_timestamp_millis)
        .filter(|at| *at <= now && now - *at <= TimeDelta::days(7))
        .unwrap_or(now)
}

async fn handle_webhook(state: RelayState, source: &str, body: Bytes) -> impl IntoResponse {
    // Match Redpanda Connect behavior: parse JSON or fall back to raw UTF-8 string
    let payload: Value = serde_json::from_slice(&body)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&body).into_owned()));

    let envelope = json!({
        "source": source,
        "received_at": event_time(&payload, Utc::now())
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        "payload": payload,
    });

    let serialized = match serde_json::to_vec(&envelope) {
        Ok(b) => b,
        Err(err) => {
            error!(source, %err, "failed to serialize webhook envelope");
            state
                .metrics
                .webhook_errors_total
                .fetch_add(1, Ordering::Relaxed);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "serialization_failed" })),
            );
        }
    };

    if let Err(err) = state
        .publisher
        .publish(&state.topic_media_events, source, serialized)
        .await
    {
        error!(source, %err, "failed to publish webhook to kafka");
        state
            .metrics
            .webhook_errors_total
            .fetch_add(1, Ordering::Relaxed);
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": "kafka_publish_failed" })),
        );
    }

    state.metrics.inc_webhook(source);
    (StatusCode::OK, Json(json!({ "ok": true })))
}

/// Periodically polls Alertmanager active alerts, deduplicates by `{fingerprint}-{startsAt}` with TTL,
/// and forwards new alerts to Kafka `alerts-events`.
#[allow(clippy::too_many_arguments)]
pub async fn run_alertmanager_poller(
    alertmanager_url: String,
    topic_alerts_events: String,
    poll_interval: Duration,
    dedupe_ttl_hours: u64,
    store: StateStore,
    publisher: Arc<dyn EventPublisher>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    let base = alertmanager_url.trim().trim_end_matches('/');
    if base.is_empty() {
        info!("alertmanager poller disabled (empty ALERTMANAGER_URL)");
        return;
    }

    let endpoint = format!("{base}/api/v2/alerts?active=true&silenced=false&inhibited=false");
    let ttl_ms = (dedupe_ttl_hours as i64) * 3_600 * 1_000;
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(err) => {
            error!(%err, "failed to create HTTP client for alertmanager poller");
            return;
        }
    };

    info!(
        endpoint,
        poll_secs = poll_interval.as_secs(),
        "starting alertmanager poller"
    );
    let mut ticker = tokio::time::interval(poll_interval);
    let mut polls: u64 = 0;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                info!("stopping alertmanager poller");
                break;
            }
            _ = ticker.tick() => {
                polls += 1;
                if let Err(err) = poll_once(&client, &endpoint, &topic_alerts_events, ttl_ms, &store, &publisher, &metrics).await {
                    warn!(%err, "alertmanager poll failed");
                    metrics.alerts_poll_errors_total.fetch_add(1, Ordering::Relaxed);
                }
                if polls.is_multiple_of(60) {
                    let now_ms = Utc::now().timestamp_millis();
                    if let Err(err) = store.purge_expired_alerts(now_ms, ttl_ms) {
                        warn!(%err, "failed to purge expired alert dedupe keys");
                    }
                }
            }
        }
    }
}

async fn poll_once(
    client: &reqwest::Client,
    endpoint: &str,
    topic: &str,
    ttl_ms: i64,
    store: &StateStore,
    publisher: &Arc<dyn EventPublisher>,
    metrics: &Arc<Metrics>,
) -> Result<()> {
    let resp = client.get(endpoint).send().await?.error_for_status()?;
    let alerts: Vec<Value> = resp.json().await?;
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let now_iso = now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);

    for alert in alerts {
        let fp = alert
            .get("fingerprint")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let starts_at = alert
            .get("startsAt")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let dedupe_key = format!("{fp}-{starts_at}");

        if !store.check_and_mark_alert(&dedupe_key, now_ms, ttl_ms)? {
            continue;
        }

        let envelope = json!({
            "source": "alertmanager",
            "received_at": now_iso,
            "payload": alert,
        });
        let bytes = serde_json::to_vec(&envelope)?;
        publisher.publish(topic, fp, bytes).await?;
        metrics
            .alerts_forwarded_total
            .fetch_add(1, Ordering::Relaxed);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use std::sync::Mutex;
    use tower::ServiceExt;

    #[derive(Default)]
    struct MockPublisher {
        records: Mutex<Vec<(String, String, Vec<u8>)>>,
    }

    impl EventPublisher for MockPublisher {
        fn publish<'a>(
            &'a self,
            topic: &'a str,
            key: &'a str,
            payload: Vec<u8>,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
            self.records
                .lock()
                .unwrap()
                .push((topic.to_owned(), key.to_owned(), payload));
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn jellyfin_webhook_wraps_envelope_and_publishes() {
        let pub_mock = Arc::new(MockPublisher::default());
        let metrics = Arc::new(Metrics::default());
        let app = build_router(RelayState {
            publisher: pub_mock.clone(),
            metrics: metrics.clone(),
            topic_media_events: "media-events-test".to_owned(),
            relay_enabled: true,
        });

        let req = Request::builder()
            .method("POST")
            .uri("/jellyfin")
            .body(Body::from(r#"{"event":"PlaybackStart","user":"quentin"}"#))
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let sent = pub_mock.records.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "media-events-test");
        assert_eq!(sent[0].1, "jellyfin");

        let v: Value = serde_json::from_slice(&sent[0].2).unwrap();
        assert_eq!(v["source"], "jellyfin");
        assert_eq!(v["payload"]["user"], "quentin");
        assert!(v["received_at"].as_str().unwrap().ends_with('Z'));
        assert_eq!(metrics.webhook_jellyfin_total.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_resent_event_keeps_the_time_it_happened() {
        let now = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();
        let at = |ms: i64| event_time(&json!({ "occurred_at_ms": ms.to_string() }), now);
        let hour_ago = now - TimeDelta::hours(1);
        assert_eq!(at(hour_ago.timestamp_millis()), hour_ago);
        // Future, too old, unreadable or absent: the reception time.
        assert_eq!(at(now.timestamp_millis() + 1), now);
        assert_eq!(at((now - TimeDelta::days(8)).timestamp_millis()), now);
        assert_eq!(event_time(&json!({ "occurred_at_ms": "soon" }), now), now);
        assert_eq!(event_time(&json!("plain text"), now), now);
    }

    #[tokio::test]
    async fn non_json_webhook_body_falls_back_to_string() {
        let pub_mock = Arc::new(MockPublisher::default());
        let app = build_router(RelayState {
            publisher: pub_mock.clone(),
            metrics: Arc::new(Metrics::default()),
            topic_media_events: "media-events".to_owned(),
            relay_enabled: true,
        });

        let req = Request::builder()
            .method("POST")
            .uri("/radarr")
            .body(Body::from("plain text payload"))
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let sent = pub_mock.records.lock().unwrap();
        let v: Value = serde_json::from_slice(&sent[0].2).unwrap();
        assert_eq!(v["source"], "radarr");
        assert_eq!(v["payload"], "plain text payload");
    }
}
