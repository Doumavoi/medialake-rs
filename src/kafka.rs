use crate::config::KafkaConfig;
use crate::iceberg_sink::IcebergBatchItem;
use crate::metrics::Metrics;
use crate::relay::EventPublisher;
use crate::sessionizer::Sessionizer;
use anyhow::{Context, Result};
use chrono::Utc;
use krafka::consumer::{AutoOffsetReset, GroupProtocol};
use krafka::producer::Producer;
use krafka::{Kafka, Record};
use serde_json::json;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

/// Thin wrapper around `krafka::Producer` implementing `EventPublisher`.
#[derive(Clone)]
pub struct KrafkaPublisher {
    producer: Arc<Producer>,
}

impl KrafkaPublisher {
    pub fn new(producer: Arc<Producer>) -> Self {
        Self { producer }
    }
}

impl EventPublisher for KrafkaPublisher {
    fn publish<'a>(
        &'a self,
        topic: &'a str,
        key: &'a str,
        payload: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let producer = Arc::clone(&self.producer);
        let topic = topic.to_owned();
        let key = key.to_owned();
        Box::pin(async move {
            let _ = producer
                .send(Record::new(topic, payload).key(key))
                .await
                .context("krafka producer send failed")?;
            Ok(())
        })
    }
}

pub async fn connect_kafka(cfg: &KafkaConfig) -> Result<Kafka> {
    info!(brokers = %cfg.kafka_brokers, "connecting to kafka");
    let kafka = Kafka::builder(&cfg.kafka_brokers)
        .client_id("medialake-rs")
        .connect()
        .await
        .with_context(|| format!("connecting to kafka brokers {}", cfg.kafka_brokers))?;
    Ok(kafka)
}

/// Runs the continuous Kafka consumer loop replacing Flink `watch-sessions`.
#[allow(clippy::too_many_arguments)]
pub async fn run_sessions_consumer(
    kafka: Kafka,
    cfg: KafkaConfig,
    sessionizer: Sessionizer,
    publisher: Arc<dyn EventPublisher>,
    iceberg_tx: Option<mpsc::Sender<IcebergBatchItem>>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let reset = match cfg.kafka_auto_offset_reset.to_lowercase().as_str() {
        "latest" => AutoOffsetReset::Latest,
        _ => AutoOffsetReset::Earliest,
    };

    let consumer = kafka
        .consumer(&cfg.kafka_group_id)
        .group_protocol(GroupProtocol::Consumer)
        .auto_offset_reset(reset)
        .enable_auto_commit(false)
        .build()
        .await
        .context("building krafka consumer")?;

    consumer
        .subscribe([cfg.topic_media_events.as_str()])
        .await
        .with_context(|| format!("subscribing to {}", cfg.topic_media_events))?;

    info!(
        topic = %cfg.topic_media_events,
        group = %cfg.kafka_group_id,
        out_sessions = %cfg.topic_watch_sessions,
        out_now_playing = %cfg.topic_now_playing,
        "watch-sessions consumer started"
    );

    if let Ok(cnt) = sessionizer.store().count_pending_starts() {
        metrics
            .active_pending_starts
            .store(cnt as i64, Ordering::Relaxed);
    }

    let mut purge_ticker = tokio::time::interval(Duration::from_secs(300));
    purge_ticker.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                info!("stopping watch-sessions consumer");
                break;
            }
            _ = purge_ticker.tick() => {
                let now_ms = Utc::now().timestamp_millis();
                match sessionizer.store().purge_expired_starts(now_ms, sessionizer.ttl_ms()) {
                    Ok(removed) if removed > 0 => info!(removed, "purged expired pending playback starts"),
                    Ok(_) => {}
                    Err(err) => warn!(%err, "failed to purge expired pending starts"),
                }
                if let Ok(cnt) = sessionizer.store().count_pending_starts() {
                    metrics.active_pending_starts.store(cnt as i64, Ordering::Relaxed);
                }
            }
            recv_res = consumer.recv() => {
                match recv_res {
                    Ok(Some(record)) => {
                        let Some(raw_line) = record.value_str() else {
                            let _ = consumer.commit().await;
                            continue;
                        };

                        metrics.events_consumed_total.fetch_add(1, Ordering::Relaxed);
                        let now_ms = Utc::now().timestamp_millis();

                        match sessionizer.process_raw_line(raw_line, now_ms) {
                            Ok(res) => {
                                if let Some(np) = res.now_playing {
                                    // Match Flink upsert-kafka JSON key format `{"usr": "..."}`
                                    let key = json!({ "usr": np.usr }).to_string();
                                    let payload = serde_json::to_vec(&np)?;
                                    if let Err(err) = publisher.publish(&cfg.topic_now_playing, &key, payload).await {
                                        error!(%err, "failed to publish now-playing update");
                                        continue;
                                    }
                                    metrics.now_playing_emitted_total.fetch_add(1, Ordering::Relaxed);
                                }

                                if let Some(ws) = res.watch_session {
                                    let key = format!("{}:{}", ws.usr, ws.item_id);
                                    let payload = serde_json::to_vec(&ws)?;
                                    if let Err(err) = publisher.publish(&cfg.topic_watch_sessions, &key, payload).await {
                                        error!(%err, "failed to publish watch-session");
                                        continue;
                                    }
                                    metrics.sessions_emitted_total.fetch_add(1, Ordering::Relaxed);
                                    debug!(user = %ws.usr, title = %ws.title, watched_s = ws.watched_s, "emitted watch session");

                                    if let Some(tx) = &iceberg_tx
                                        && let Err(err) = tx.send(IcebergBatchItem::WatchSession(ws)).await
                                    {
                                        warn!(%err, "iceberg channel closed while sending watch_session");
                                    }
                                }

                                if let Some(raw) = res.raw_event
                                    && let Some(tx) = &iceberg_tx
                                    && let Err(err) = tx.send(IcebergBatchItem::RawEvent(raw)).await
                                {
                                    warn!(%err, "iceberg channel closed while sending raw_event");
                                }

                                if let Ok(cnt) = sessionizer.store().count_pending_starts() {
                                    metrics.active_pending_starts.store(cnt as i64, Ordering::Relaxed);
                                }

                                if let Err(err) = consumer.commit().await {
                                    warn!(%err, "failed to commit kafka offset");
                                }
                            }
                            Err(err) => {
                                error!(%err, "error processing media-events record");
                            }
                        }
                    }
                    Ok(None) => {
                        info!("kafka consumer stream ended");
                        break;
                    }
                    Err(err) => {
                        warn!(%err, "kafka consumer recv error, backing off 2s");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                }
            }
        }
    }

    let _ = consumer.close().await;
    Ok(())
}
