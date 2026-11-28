use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

const PENDING_STARTS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("pending_starts");
const SEEN_ALERTS_TABLE: TableDefinition<&str, i64> = TableDefinition::new("seen_alerts");

const TICKS_PER_SECOND: f64 = 10_000_000.0;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PendingStart {
    pub started_at: String,
    pub start_position_s: f64,
    pub stored_at_ms: i64,
}

/// Output payload for Kafka topic `watch-sessions` (matches ClickHouse `lab.kafka_watch_sessions`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WatchSession {
    pub usr: String,
    pub item_id: String,
    pub title: String,
    pub series: String,
    pub media_type: String,
    pub device: String,
    pub client: String,
    pub started_at: String,
    pub stopped_at: String,
    pub start_position_s: f64,
    pub position_s: f64,
    pub runtime_s: f64,
    pub completed: bool,
    pub watched_s: f64,
}

/// Output payload for Kafka topic `now-playing` (matches ClickHouse `lab.kafka_now_playing`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NowPlaying {
    pub usr: String,
    pub state: String,
    pub item_id: String,
    pub title: String,
    pub series: String,
    pub media_type: String,
    pub device: String,
    pub client: String,
    pub position_s: f64,
    pub runtime_s: f64,
    pub event_at: String,
}

/// Raw event row destined for Iceberg `lake.lab.events_raw`.
#[derive(Debug, Clone, PartialEq)]
pub struct RawEventRow {
    pub received_at_us: i64,
    pub event_day: NaiveDate,
    pub source: String,
    pub payload_json: String,
}

#[derive(Debug, Default, PartialEq)]
pub struct ProcessResult {
    pub raw_event: Option<RawEventRow>,
    pub now_playing: Option<NowPlaying>,
    pub watch_session: Option<WatchSession>,
}

/// Embedded persistent KV store (redb) shared by sessionizer and alert deduplication.
#[derive(Clone)]
pub struct StateStore {
    db: Arc<Database>,
}

impl StateStore {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating state directory {}", parent.display()))?;
        }
        let db = Database::create(path)
            .with_context(|| format!("opening redb state database at {}", path.display()))?;
        // Ensure tables exist up front
        let write_txn = db.begin_write()?;
        {
            let _ = write_txn.open_table(PENDING_STARTS_TABLE)?;
            let _ = write_txn.open_table(SEEN_ALERTS_TABLE)?;
        }
        write_txn.commit()?;
        Ok(Self { db: Arc::new(db) })
    }

    pub fn put_pending_start(&self, key: &str, start: &PendingStart) -> Result<()> {
        let bytes = serde_json::to_vec(start)?;
        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(PENDING_STARTS_TABLE)?;
            table.insert(key, bytes.as_slice())?;
        }
        write_txn.commit()?;
        Ok(())
    }

    pub fn take_pending_start(&self, key: &str) -> Result<Option<PendingStart>> {
        let write_txn = self.db.begin_write()?;
        let found = {
            let mut table = write_txn.open_table(PENDING_STARTS_TABLE)?;
            match table.remove(key)? {
                Some(guard) => {
                    let parsed: PendingStart = serde_json::from_slice(guard.value())?;
                    Some(parsed)
                }
                None => None,
            }
        };
        write_txn.commit()?;
        Ok(found)
    }

    pub fn count_pending_starts(&self) -> Result<usize> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(PENDING_STARTS_TABLE)?;
        Ok(table.len()? as usize)
    }

    /// Purge expired pending starts older than `ttl_ms`. Returns number removed.
    pub fn purge_expired_starts(&self, now_ms: i64, ttl_ms: i64) -> Result<usize> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(PENDING_STARTS_TABLE)?;
        let mut expired = Vec::new();
        for entry in table.iter()? {
            let (k, v) = entry?;
            if let Ok(start) = serde_json::from_slice::<PendingStart>(v.value())
                && now_ms - start.stored_at_ms > ttl_ms
            {
                expired.push(k.value().to_owned());
            }
        }
        drop(table);
        drop(read_txn);

        if expired.is_empty() {
            return Ok(0);
        }
        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(PENDING_STARTS_TABLE)?;
            for k in &expired {
                let _ = table.remove(k.as_str())?;
            }
        }
        write_txn.commit()?;
        Ok(expired.len())
    }

    /// Returns `true` if the alert key has NOT been seen within `ttl_ms` (and records it).
    pub fn check_and_mark_alert(&self, key: &str, now_ms: i64, ttl_ms: i64) -> Result<bool> {
        let write_txn = self.db.begin_write()?;
        let is_new = {
            let mut table = write_txn.open_table(SEEN_ALERTS_TABLE)?;
            let fresh = match table.get(key)? {
                Some(ts) => now_ms - ts.value() > ttl_ms,
                None => true,
            };
            if fresh {
                table.insert(key, now_ms)?;
            }
            fresh
        };
        write_txn.commit()?;
        Ok(is_new)
    }

    pub fn purge_expired_alerts(&self, now_ms: i64, ttl_ms: i64) -> Result<usize> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(SEEN_ALERTS_TABLE)?;
        let mut expired = Vec::new();
        for entry in table.iter()? {
            let (k, v) = entry?;
            if now_ms - v.value() > ttl_ms {
                expired.push(k.value().to_owned());
            }
        }
        drop(table);
        drop(read_txn);

        if expired.is_empty() {
            return Ok(0);
        }
        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(SEEN_ALERTS_TABLE)?;
            for k in &expired {
                let _ = table.remove(k.as_str())?;
            }
        }
        write_txn.commit()?;
        Ok(expired.len())
    }
}

/// Pure Jellyfin sessionizer implementing the exact semantics of `flink-sql-prod` (`sessions.sql`):
/// - Stop without preceding Start -> ignored
/// - Start, Start, Stop           -> latest Start wins
/// - watched_s = clamp(position_s - start_position_s, 0.0, if runtime_s > 0 { runtime_s } else { position_s })
/// - Pending Starts expire after `ttl_ms` (default 24h)
pub struct Sessionizer {
    store: StateStore,
    ttl_ms: i64,
}

impl Sessionizer {
    pub fn new(store: StateStore, ttl_hours: u64) -> Self {
        Self {
            store,
            ttl_ms: (ttl_hours as i64) * 3_600 * 1_000,
        }
    }

    pub fn store(&self) -> &StateStore {
        &self.store
    }

    pub fn ttl_ms(&self) -> i64 {
        self.ttl_ms
    }

    /// Process a single raw JSON line from Kafka `media-events`.
    pub fn process_raw_line(&self, raw_line: &str, now_ms: i64) -> Result<ProcessResult> {
        let mut out = ProcessResult::default();
        let Ok(root) = serde_json::from_str::<Value>(raw_line) else {
            return Ok(out);
        };

        let received_at = root
            .get("received_at")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let source = root
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or_default();

        if let Some((ts_us, day)) = parse_timestamp_us_and_day(received_at) {
            out.raw_event = Some(RawEventRow {
                received_at_us: ts_us,
                event_day: day,
                source: source.to_owned(),
                payload_json: raw_line.to_owned(),
            });
        }

        if source != "jellyfin" {
            return Ok(out);
        }

        let Some(payload) = root.get("payload").and_then(Value::as_object) else {
            return Ok(out);
        };

        let ev = json_str(payload.get("event"));
        if ev != "PlaybackStart" && ev != "PlaybackStop" {
            return Ok(out);
        }

        let usr = json_str(payload.get("user"));
        let item_id = json_str(payload.get("item_id"));
        let title = json_str(payload.get("item"));
        let series = json_str(payload.get("series"));
        let media_type = json_str(payload.get("type"));
        let device = json_str(payload.get("device"));
        let client = json_str(payload.get("client"));
        let position_s = parse_ticks(payload.get("position_ticks")) / TICKS_PER_SECOND;
        let runtime_s = parse_ticks(payload.get("runtime_ticks")) / TICKS_PER_SECOND;
        let completed = parse_bool(payload.get("played_to_completion"));

        let state = if ev == "PlaybackStart" {
            "playing"
        } else {
            "stopped"
        };

        out.now_playing = Some(NowPlaying {
            usr: usr.clone(),
            state: state.to_owned(),
            item_id: item_id.clone(),
            title: title.clone(),
            series: series.clone(),
            media_type: media_type.clone(),
            device: device.clone(),
            client: client.clone(),
            position_s,
            runtime_s,
            event_at: received_at.to_owned(),
        });

        let key = format!("{usr}\x1f{item_id}");
        if ev == "PlaybackStart" {
            let pending = PendingStart {
                started_at: received_at.to_owned(),
                start_position_s: position_s,
                stored_at_ms: now_ms,
            };
            self.store.put_pending_start(&key, &pending)?;
        } else if let Some(pending) = self.store.take_pending_start(&key)?
            && now_ms - pending.stored_at_ms <= self.ttl_ms
        {
            let max_dur = if runtime_s > 0.0 {
                runtime_s
            } else {
                position_s
            };
            let watched_s = (position_s - pending.start_position_s)
                .max(0.0)
                .min(max_dur);

            out.watch_session = Some(WatchSession {
                usr,
                item_id,
                title,
                series,
                media_type,
                device,
                client,
                started_at: pending.started_at,
                stopped_at: received_at.to_owned(),
                start_position_s: pending.start_position_s,
                position_s,
                runtime_s,
                completed,
                watched_s,
            });
        }

        Ok(out)
    }
}

/// Parse an ISO-8601 timestamp string (RFC3339 or `YYYY-MM-DD[T ]HH:MM:SS[.fff]`) into
/// microseconds since Unix epoch (Iceberg TIMESTAMP) and NaiveDate (partition day).
pub fn parse_timestamp_us_and_day(s: &str) -> Option<(i64, NaiveDate)> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        let utc = dt.with_timezone(&Utc);
        return Some((utc.timestamp_micros(), utc.date_naive()));
    }
    // Fallback matching Flink's `REPLACE(SUBSTR(s, 1, 23), 'T', ' ')`
    let normalized = trimmed.replace('T', " ");
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(&normalized, fmt) {
            let utc = ndt.and_utc();
            return Some((utc.timestamp_micros(), ndt.date()));
        }
    }
    if trimmed.len() >= 19 {
        let prefix = trimmed[..trimmed.len().min(23)].replace('T', " ");
        for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"] {
            if let Ok(ndt) = NaiveDateTime::parse_from_str(&prefix, fmt) {
                let utc = ndt.and_utc();
                return Some((utc.timestamp_micros(), ndt.date()));
            }
        }
    }
    None
}

fn json_str(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

fn parse_ticks(v: Option<&Value>) -> f64 {
    match v {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(Value::String(s)) => s.trim().parse::<i64>().unwrap_or(0) as f64,
        _ => 0.0,
    }
}

fn parse_bool(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s.trim().eq_ignore_ascii_case("true"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    fn jellyfin_event(
        received_at: &str,
        event: &str,
        user: &str,
        item_id: &str,
        pos_ticks: i64,
        runtime_ticks: i64,
        completed: &str,
    ) -> String {
        json!({
            "source": "jellyfin",
            "received_at": received_at,
            "payload": {
                "event": event,
                "user": user,
                "item_id": item_id,
                "item": "Dune",
                "series": "",
                "type": "Movie",
                "device": "Apple TV",
                "client": "Infuse",
                "position_ticks": pos_ticks.to_string(),
                "runtime_ticks": runtime_ticks.to_string(),
                "played_to_completion": completed
            }
        })
        .to_string()
    }

    #[test]
    fn stop_without_start_is_ignored_but_updates_now_playing() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let sess = Sessionizer::new(store, 24);

        let line = jellyfin_event(
            "2026-11-28T20:00:00.000Z",
            "PlaybackStop",
            "quentin",
            "item-1",
            12_000_000_000,
            72_000_000_000,
            "false",
        );
        let res = sess.process_raw_line(&line, 1_000).unwrap();
        assert!(res.raw_event.is_some());
        assert!(res.watch_session.is_none());
        let np = res.now_playing.unwrap();
        assert_eq!(np.usr, "quentin");
        assert_eq!(np.state, "stopped");
    }

    #[test]
    fn start_start_stop_uses_latest_start_and_clamps_watched_s() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let sess = Sessionizer::new(store, 24);

        let s1 = jellyfin_event(
            "2026-11-28T20:00:00.000Z",
            "PlaybackStart",
            "quentin",
            "item-1",
            100 * 10_000_000,
            3600 * 10_000_000,
            "false",
        );
        let s2 = jellyfin_event(
            "2026-11-28T20:05:00.000Z",
            "PlaybackStart",
            "quentin",
            "item-1",
            300 * 10_000_000,
            3600 * 10_000_000,
            "false",
        );
        let stop = jellyfin_event(
            "2026-11-28T20:25:00.000Z",
            "PlaybackStop",
            "quentin",
            "item-1",
            1500 * 10_000_000,
            3600 * 10_000_000,
            "True",
        );

        assert!(
            sess.process_raw_line(&s1, 10_000)
                .unwrap()
                .watch_session
                .is_none()
        );
        let r2 = sess.process_raw_line(&s2, 20_000).unwrap();
        assert_eq!(r2.now_playing.unwrap().state, "playing");
        assert!(r2.watch_session.is_none());

        let r3 = sess.process_raw_line(&stop, 30_000).unwrap();
        let ws = r3.watch_session.expect("expected watch session");
        assert_eq!(ws.started_at, "2026-11-28T20:05:00.000Z");
        assert_eq!(ws.stopped_at, "2026-11-28T20:25:00.000Z");
        assert_eq!(ws.start_position_s, 300.0);
        assert_eq!(ws.position_s, 1500.0);
        assert_eq!(ws.watched_s, 1200.0);
        assert!(ws.completed);
    }

    #[test]
    fn rewind_stop_clamps_watched_s_to_zero() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let sess = Sessionizer::new(store, 24);

        let start = jellyfin_event(
            "2026-11-28T20:00:00.000Z",
            "PlaybackStart",
            "quentin",
            "item-2",
            500 * 10_000_000,
            1000 * 10_000_000,
            "false",
        );
        let stop = jellyfin_event(
            "2026-11-28T20:01:00.000Z",
            "PlaybackStop",
            "quentin",
            "item-2",
            200 * 10_000_000,
            1000 * 10_000_000,
            "false",
        );
        sess.process_raw_line(&start, 1_000).unwrap();
        let ws = sess
            .process_raw_line(&stop, 2_000)
            .unwrap()
            .watch_session
            .unwrap();
        assert_eq!(ws.watched_s, 0.0);
    }

    #[test]
    fn pending_start_expires_after_ttl() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let sess = Sessionizer::new(store, 24);

        let start = jellyfin_event(
            "2026-11-28T20:00:00.000Z",
            "PlaybackStart",
            "quentin",
            "item-3",
            0,
            1000 * 10_000_000,
            "false",
        );
        let stop = jellyfin_event(
            "2026-11-30T00:00:00.000Z",
            "PlaybackStop",
            "quentin",
            "item-3",
            500 * 10_000_000,
            1000 * 10_000_000,
            "false",
        );
        sess.process_raw_line(&start, 1_000).unwrap();
        let after_25h = 1_000 + 25 * 3_600 * 1_000;
        let res = sess.process_raw_line(&stop, after_25h).unwrap();
        assert!(res.watch_session.is_none());
    }

    #[test]
    fn pending_start_survives_database_reopen() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("persist.redb");

        {
            let store = StateStore::open(&db_path).unwrap();
            let sess = Sessionizer::new(store, 24);
            let start = jellyfin_event(
                "2026-11-28T20:00:00.000Z",
                "PlaybackStart",
                "alice",
                "movie-42",
                60 * 10_000_000,
                3600 * 10_000_000,
                "false",
            );
            sess.process_raw_line(&start, 1_000).unwrap();
        }

        let store2 = StateStore::open(&db_path).unwrap();
        let sess2 = Sessionizer::new(store2, 24);
        let stop = jellyfin_event(
            "2026-11-28T20:30:00.000Z",
            "PlaybackStop",
            "alice",
            "movie-42",
            1860 * 10_000_000,
            3600 * 10_000_000,
            "false",
        );
        let ws = sess2
            .process_raw_line(&stop, 2_000)
            .unwrap()
            .watch_session
            .unwrap();
        assert_eq!(ws.watched_s, 1800.0);
        assert_eq!(ws.usr, "alice");
    }

    #[test]
    fn sonarr_event_produces_raw_row_only() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
        let sess = Sessionizer::new(store, 24);

        let line = json!({
            "source": "sonarr",
            "received_at": "2026-11-28T18:10:00.123Z",
            "payload": { "eventType": "Download", "series": { "title": "Severance" } }
        })
        .to_string();
        let res = sess.process_raw_line(&line, 1_000).unwrap();
        let raw = res.raw_event.expect("raw row expected");
        assert_eq!(raw.source, "sonarr");
        assert_eq!(
            raw.event_day,
            NaiveDate::from_ymd_opt(2026, 11, 28).unwrap()
        );
        assert!(res.now_playing.is_none());
        assert!(res.watch_session.is_none());
    }

    #[test]
    fn alert_dedupe_respects_ttl() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("alerts.redb")).unwrap();
        let ttl = 72 * 3_600 * 1_000;
        assert!(store.check_and_mark_alert("fp1-2026", 1_000, ttl).unwrap());
        assert!(!store.check_and_mark_alert("fp1-2026", 5_000, ttl).unwrap());
        assert!(
            store
                .check_and_mark_alert("fp1-2026", 1_000 + ttl + 1, ttl)
                .unwrap()
        );
    }
}
