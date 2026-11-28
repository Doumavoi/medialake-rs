use crate::config::IcebergConfig;
use crate::metrics::Metrics;
use crate::sessionizer::{RawEventRow, WatchSession, parse_timestamp_us_and_day};
use anyhow::{Context, Result, anyhow};
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use chrono::{NaiveDate, Utc};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::{
    S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
};
use iceberg::spec::{
    DataFile, DataFileFormat, FormatVersion, Literal, MAIN_BRANCH, ManifestEntry, ManifestFile,
    ManifestListWriter, ManifestStatus, ManifestWriterBuilder, NestedField, Operation,
    PartitionKey, PrimitiveType, Schema, Snapshot, SnapshotReference, SnapshotRetention,
    SnapshotSummaryCollector, Struct, Summary, Transform, Type, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
use iceberg::{
    Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent, TableRequirement,
    TableUpdate,
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};
use uuid::Uuid;

pub const TABLE_EVENTS_RAW: &str = "events_raw";
pub const TABLE_WATCH_SESSIONS: &str = "watch_sessions";
pub const TABLE_DAILY_WATCH: &str = "daily_watch";

/// Days between 1970-01-01 and `date` (Arrow Date32 & Iceberg Date representation).
pub fn naive_date_to_days(date: NaiveDate) -> i32 {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("unix epoch valid");
    (date - epoch).num_days() as i32
}

pub fn days_to_naive_date(days: i32) -> Option<NaiveDate> {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    epoch.checked_add_signed(chrono::Duration::days(days as i64))
}

#[derive(Debug, Clone)]
pub enum IcebergBatchItem {
    RawEvent(RawEventRow),
    WatchSession(WatchSession),
}

#[derive(Debug, Clone)]
pub struct DailyWatchRow {
    pub day: NaiveDate,
    pub usr: String,
    pub sessions: i64,
    pub watched_min: f64,
    pub completed: i64,
}

/// Connects to Lakekeeper REST Catalog backed by SeaweedFS S3 via OpenDAL.
pub async fn connect_catalog(cfg: &IcebergConfig) -> Result<RestCatalog> {
    let mut props = HashMap::new();
    props.insert(
        REST_CATALOG_PROP_URI.to_string(),
        cfg.iceberg_rest_uri.clone(),
    );
    props.insert(
        REST_CATALOG_PROP_WAREHOUSE.to_string(),
        cfg.iceberg_warehouse.clone(),
    );
    props.insert(S3_ENDPOINT.to_string(), cfg.s3_endpoint.clone());
    props.insert(S3_REGION.to_string(), cfg.s3_region.clone());
    props.insert(
        S3_PATH_STYLE_ACCESS.to_string(),
        cfg.s3_path_style_access.to_string(),
    );
    if !cfg.s3_access_key_id.is_empty() {
        props.insert(S3_ACCESS_KEY_ID.to_string(), cfg.s3_access_key_id.clone());
    }
    if !cfg.s3_secret_access_key.is_empty() {
        props.insert(
            S3_SECRET_ACCESS_KEY.to_string(),
            cfg.s3_secret_access_key.clone(),
        );
    }

    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load("lake", props)
        .await
        .with_context(|| {
            format!(
                "connecting to Iceberg REST catalog {}",
                cfg.iceberg_rest_uri
            )
        })?;

    Ok(catalog)
}

pub async fn ensure_namespace(catalog: &RestCatalog, ns_name: &str) -> Result<NamespaceIdent> {
    let ns = NamespaceIdent::new(ns_name.to_owned());
    if !catalog.namespace_exists(&ns).await? {
        info!(namespace = ns_name, "creating Iceberg namespace");
        catalog.create_namespace(&ns, HashMap::new()).await?;
    }
    Ok(ns)
}

pub async fn ensure_events_raw_table(catalog: &RestCatalog, ns_name: &str) -> Result<Table> {
    let ns = ensure_namespace(catalog, ns_name).await?;
    let ident = TableIdent::new(ns.clone(), TABLE_EVENTS_RAW.to_owned());
    if catalog.table_exists(&ident).await? {
        return Ok(catalog.load_table(&ident).await?);
    }

    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "received_at", Type::Primitive(PrimitiveType::Timestamp))
                .into(),
            NestedField::optional(2, "event_day", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(3, "source", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(4, "payload_json", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()?;

    let partition_spec = UnboundPartitionSpec::builder()
        .add_partition_field(2, "event_day", Transform::Identity)?
        .build();

    let creation = TableCreation::builder()
        .name(TABLE_EVENTS_RAW.to_owned())
        .schema(schema)
        .partition_spec(partition_spec)
        .build();

    info!(table = %ident, "creating Iceberg table");
    Ok(catalog.create_table(&ns, creation).await?)
}

pub async fn ensure_watch_sessions_table(catalog: &RestCatalog, ns_name: &str) -> Result<Table> {
    let ns = ensure_namespace(catalog, ns_name).await?;
    let ident = TableIdent::new(ns.clone(), TABLE_WATCH_SESSIONS.to_owned());
    if catalog.table_exists(&ident).await? {
        return Ok(catalog.load_table(&ident).await?);
    }

    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "usr", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(2, "item_id", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "title", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(4, "series", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(5, "media_type", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(6, "device", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(7, "client", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(8, "started_at", Type::Primitive(PrimitiveType::Timestamp))
                .into(),
            NestedField::optional(9, "stopped_at", Type::Primitive(PrimitiveType::Timestamp))
                .into(),
            NestedField::optional(10, "stopped_day", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(
                11,
                "start_position_s",
                Type::Primitive(PrimitiveType::Double),
            )
            .into(),
            NestedField::optional(12, "position_s", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(13, "runtime_s", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(14, "completed", Type::Primitive(PrimitiveType::Boolean)).into(),
            NestedField::optional(15, "watched_s", Type::Primitive(PrimitiveType::Double)).into(),
        ])
        .build()?;

    let partition_spec = UnboundPartitionSpec::builder()
        .add_partition_field(10, "stopped_day", Transform::Identity)?
        .build();

    let creation = TableCreation::builder()
        .name(TABLE_WATCH_SESSIONS.to_owned())
        .schema(schema)
        .partition_spec(partition_spec)
        .build();

    info!(table = %ident, "creating Iceberg table");
    Ok(catalog.create_table(&ns, creation).await?)
}

pub async fn ensure_daily_watch_table(catalog: &RestCatalog, ns_name: &str) -> Result<Table> {
    let ns = ensure_namespace(catalog, ns_name).await?;
    let ident = TableIdent::new(ns.clone(), TABLE_DAILY_WATCH.to_owned());
    if catalog.table_exists(&ident).await? {
        return Ok(catalog.load_table(&ident).await?);
    }

    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "day", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(2, "usr", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "sessions", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(4, "watched_min", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(5, "completed", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()?;

    let partition_spec = UnboundPartitionSpec::builder()
        .add_partition_field(1, "day", Transform::Identity)?
        .build();

    let creation = TableCreation::builder()
        .name(TABLE_DAILY_WATCH.to_owned())
        .schema(schema)
        .partition_spec(partition_spec)
        .build();

    info!(table = %ident, "creating Iceberg table");
    Ok(catalog.create_table(&ns, creation).await?)
}

/// Write partitioned RecordBatches (keyed by Date32 day) to Parquet DataFiles via Iceberg FanoutWriter.
pub async fn write_partitioned_batches(
    table: &Table,
    batches_by_day: Vec<(i32, RecordBatch)>,
    file_prefix: &str,
) -> Result<Vec<DataFile>> {
    if batches_by_day.is_empty() {
        return Ok(Vec::new());
    }

    let location_gen = DefaultLocationGenerator::new(table.metadata())?;
    let file_name_gen = DefaultFileNameGenerator::new(
        format!("{file_prefix}-{}", Uuid::new_v4()),
        None,
        DataFileFormat::Parquet,
    );
    let writer_props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let parquet_builder =
        ParquetWriterBuilder::new(writer_props, table.metadata().current_schema().clone());
    let rolling_builder = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        table.file_io().clone(),
        location_gen,
        file_name_gen,
    );
    let data_file_builder = DataFileWriterBuilder::new(rolling_builder);
    let mut fanout = FanoutWriter::new(data_file_builder);

    let partition_spec = table.metadata().default_partition_spec().clone();
    let schema = table.metadata().current_schema().clone();

    for (day_i32, batch) in batches_by_day {
        let pkey = PartitionKey::new(
            (*partition_spec).clone(),
            schema.clone(),
            Struct::from_iter([Some(Literal::date(day_i32))]),
        );
        fanout.write(pkey, batch).await?;
    }

    let data_files = fanout.close().await?;
    Ok(data_files)
}

/// Append `RawEventRow`s into `lake.<ns>.events_raw` (grouped by `event_day`).
pub async fn append_raw_events(
    catalog: &RestCatalog,
    ns_name: &str,
    rows: &[RawEventRow],
) -> Result<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let table = ensure_events_raw_table(catalog, ns_name).await?;
    let arrow_schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);

    let mut by_day: BTreeMap<i32, Vec<&RawEventRow>> = BTreeMap::new();
    for r in rows {
        by_day
            .entry(naive_date_to_days(r.event_day))
            .or_default()
            .push(r);
    }

    let mut batches = Vec::with_capacity(by_day.len());
    for (day_i32, group) in by_day {
        let received_at: ArrayRef = Arc::new(TimestampMicrosecondArray::from_iter_values(
            group.iter().map(|r| r.received_at_us),
        ));
        let event_day: ArrayRef = Arc::new(Date32Array::from_iter_values(std::iter::repeat_n(
            day_i32,
            group.len(),
        )));
        let source: ArrayRef = Arc::new(StringArray::from_iter_values(
            group.iter().map(|r| r.source.as_str()),
        ));
        let payload_json: ArrayRef = Arc::new(StringArray::from_iter_values(
            group.iter().map(|r| r.payload_json.as_str()),
        ));

        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![received_at, event_day, source, payload_json],
        )?;
        batches.push((day_i32, batch));
    }

    let data_files = write_partitioned_batches(&table, batches, "events-raw").await?;
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(data_files).apply(tx)?;
    tx.commit(catalog).await?;
    Ok(rows.len())
}

/// Append `WatchSession`s into `lake.<ns>.watch_sessions` (grouped by `stopped_day`).
pub async fn append_watch_sessions(
    catalog: &RestCatalog,
    ns_name: &str,
    rows: &[WatchSession],
) -> Result<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let table = ensure_watch_sessions_table(catalog, ns_name).await?;
    let arrow_schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);

    struct ParsedRow<'a> {
        ws: &'a WatchSession,
        started_us: Option<i64>,
        stopped_us: Option<i64>,
        stopped_day_i32: i32,
    }

    let mut by_day: BTreeMap<i32, Vec<ParsedRow<'_>>> = BTreeMap::new();
    for ws in rows {
        let started_us = parse_timestamp_us_and_day(&ws.started_at).map(|(us, _)| us);
        let (stopped_us, stopped_day) = match parse_timestamp_us_and_day(&ws.stopped_at) {
            Some((us, d)) => (Some(us), d),
            None => (None, Utc::now().date_naive()),
        };
        let day_i32 = naive_date_to_days(stopped_day);
        by_day.entry(day_i32).or_default().push(ParsedRow {
            ws,
            started_us,
            stopped_us,
            stopped_day_i32: day_i32,
        });
    }

    let mut batches = Vec::with_capacity(by_day.len());
    for (day_i32, group) in by_day {
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(
                group.iter().map(|r| r.ws.usr.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                group.iter().map(|r| r.ws.item_id.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                group.iter().map(|r| r.ws.title.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                group.iter().map(|r| r.ws.series.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                group.iter().map(|r| r.ws.media_type.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                group.iter().map(|r| r.ws.device.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                group.iter().map(|r| r.ws.client.as_str()),
            )),
            Arc::new(TimestampMicrosecondArray::from(
                group.iter().map(|r| r.started_us).collect::<Vec<_>>(),
            )),
            Arc::new(TimestampMicrosecondArray::from(
                group.iter().map(|r| r.stopped_us).collect::<Vec<_>>(),
            )),
            Arc::new(Date32Array::from_iter_values(
                group.iter().map(|r| r.stopped_day_i32),
            )),
            Arc::new(Float64Array::from_iter_values(
                group.iter().map(|r| r.ws.start_position_s),
            )),
            Arc::new(Float64Array::from_iter_values(
                group.iter().map(|r| r.ws.position_s),
            )),
            Arc::new(Float64Array::from_iter_values(
                group.iter().map(|r| r.ws.runtime_s),
            )),
            Arc::new(BooleanArray::from_iter(
                group.iter().map(|r| Some(r.ws.completed)),
            )),
            Arc::new(Float64Array::from_iter_values(
                group.iter().map(|r| r.ws.watched_s),
            )),
        ];

        let batch = RecordBatch::try_new(arrow_schema.clone(), cols)?;
        batches.push((day_i32, batch));
    }

    let data_files = write_partitioned_batches(&table, batches, "watch-sessions").await?;
    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(data_files).apply(tx)?;
    tx.commit(catalog).await?;
    Ok(rows.len())
}

/// Build partitioned Arrow batches for `lake.<ns>.daily_watch`.
pub fn build_daily_watch_batches(
    table: &Table,
    rows: &[DailyWatchRow],
) -> Result<Vec<(i32, RecordBatch)>> {
    let arrow_schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    let mut by_day: BTreeMap<i32, Vec<&DailyWatchRow>> = BTreeMap::new();
    for r in rows {
        by_day.entry(naive_date_to_days(r.day)).or_default().push(r);
    }

    let mut batches = Vec::with_capacity(by_day.len());
    for (day_i32, group) in by_day {
        let cols: Vec<ArrayRef> = vec![
            Arc::new(Date32Array::from_iter_values(std::iter::repeat_n(
                day_i32,
                group.len(),
            ))),
            Arc::new(StringArray::from_iter_values(
                group.iter().map(|r| r.usr.as_str()),
            )),
            Arc::new(Int64Array::from_iter_values(
                group.iter().map(|r| r.sessions),
            )),
            Arc::new(Float64Array::from_iter_values(
                group.iter().map(|r| r.watched_min),
            )),
            Arc::new(Int64Array::from_iter_values(
                group.iter().map(|r| r.completed),
            )),
        ];
        batches.push((day_i32, RecordBatch::try_new(arrow_schema.clone(), cols)?));
    }
    Ok(batches)
}

/// Atomically replaces a set of existing data file paths with `added_files` in a single new Iceberg
/// snapshot (used for both compaction `Operation::Replace` and partition overwrite `Operation::Overwrite`).
pub async fn commit_replace_files(
    cfg: &IcebergConfig,
    catalog: &RestCatalog,
    table: &Table,
    operation: Operation,
    removed_paths: &HashSet<String>,
    added_files: Vec<DataFile>,
) -> Result<Table> {
    let metadata = table.metadata();
    let current_snapshot = metadata.current_snapshot();
    let parent_snapshot_id = metadata.current_snapshot_id();
    let next_seq_num = metadata.next_sequence_number();
    let commit_uuid = Uuid::new_v4();
    let snapshot_id = generate_snapshot_id(table);
    let metadata_dir = metadata
        .metadata_location()
        .map_err(|e| anyhow!("metadata_location error: {e}"))?;

    let mut new_manifests: Vec<ManifestFile> = Vec::new();
    let mut summary_collector = SnapshotSummaryCollector::default();
    let mut manifest_idx: u64 = 0;

    // 1. Carry forward existing manifests, rewriting any manifest that references a removed file.
    if let Some(snap) = current_snapshot {
        let manifest_list = table.manifest_list_reader(snap).load().await?;
        for mf in manifest_list.entries() {
            let manifest = table.manifest_reader().read(mf).await?;
            let entries = manifest.entries();
            let touches_removed = entries
                .iter()
                .any(|e| e.is_alive() && removed_paths.contains(e.data_file().file_path()));

            if !touches_removed {
                new_manifests.push(mf.clone());
                continue;
            }

            // Rewrite this manifest keeping surviving entries as Existing and marking removed as Deleted
            let mut surviving_or_deleted: Vec<ManifestEntry> = Vec::with_capacity(entries.len());
            for entry in entries {
                if !entry.is_alive() {
                    continue;
                }
                let path = entry.data_file().file_path();
                if removed_paths.contains(path) {
                    summary_collector.remove_file(
                        entry.data_file(),
                        metadata.current_schema().clone(),
                        metadata.default_partition_spec().clone(),
                    );
                    let mut del = (**entry).clone();
                    del.status = ManifestStatus::Deleted;
                    del.snapshot_id = Some(snapshot_id);
                    surviving_or_deleted.push(del);
                } else {
                    let mut keep = (**entry).clone();
                    keep.status = ManifestStatus::Existing;
                    surviving_or_deleted.push(keep);
                }
            }

            let rewritten = write_manifest(
                table,
                &metadata_dir,
                commit_uuid,
                manifest_idx,
                snapshot_id,
                next_seq_num,
                surviving_or_deleted,
            )
            .await?;
            manifest_idx += 1;
            new_manifests.push(rewritten);
        }
    }

    // 2. Write a new manifest for added files (if any).
    if !added_files.is_empty() {
        let mut added_entries = Vec::with_capacity(added_files.len());
        for df in added_files {
            summary_collector.add_file(
                &df,
                metadata.current_schema().clone(),
                metadata.default_partition_spec().clone(),
            );
            added_entries.push(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .snapshot_id(snapshot_id)
                    .sequence_number(next_seq_num)
                    .data_file(df)
                    .build(),
            );
        }
        let added_mf = write_manifest(
            table,
            &metadata_dir,
            commit_uuid,
            manifest_idx,
            snapshot_id,
            next_seq_num,
            added_entries,
        )
        .await?;
        new_manifests.push(added_mf);
    }

    // 3. Write new manifest list.
    let manifest_list_path = format!(
        "{metadata_dir}/snap-{snapshot_id}-0-{commit_uuid}.{}",
        DataFileFormat::Avro
    );
    let output_file = table.file_io().new_output(manifest_list_path.clone())?;
    let writer = output_file.writer().await?;
    let mut ml_writer = match metadata.format_version() {
        FormatVersion::V1 => ManifestListWriter::v1(writer, snapshot_id, parent_snapshot_id),
        FormatVersion::V2 => {
            ManifestListWriter::v2(writer, snapshot_id, parent_snapshot_id, next_seq_num)
        }
        FormatVersion::V3 => ManifestListWriter::v3(
            writer,
            snapshot_id,
            parent_snapshot_id,
            next_seq_num,
            Some(metadata.next_row_id()),
        ),
    };
    ml_writer.add_manifests(new_manifests.into_iter())?;
    let _ = ml_writer.close().await?;

    // 4. Build summary + snapshot and commit via Iceberg REST Catalog commit endpoint.
    let summary = Summary {
        operation,
        additional_properties: summary_collector.build(),
    };

    let new_snapshot = Snapshot::builder()
        .with_manifest_list(manifest_list_path)
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(parent_snapshot_id)
        .with_sequence_number(next_seq_num)
        .with_summary(summary)
        .with_schema_id(metadata.current_schema_id())
        .with_timestamp_ms(Utc::now().timestamp_millis())
        .build();

    let requirements = vec![TableRequirement::RefSnapshotIdMatch {
        r#ref: MAIN_BRANCH.to_owned(),
        snapshot_id: parent_snapshot_id,
    }];
    let updates = vec![
        TableUpdate::AddSnapshot {
            snapshot: new_snapshot,
        },
        TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_owned(),
            reference: SnapshotReference::new(
                snapshot_id,
                SnapshotRetention::branch(None, None, None),
            ),
        },
    ];

    rest_commit_table(cfg, table.identifier(), requirements, updates).await?;
    Ok(catalog.load_table(table.identifier()).await?)
}

/// Posts a standard Iceberg REST Catalog table commit (`POST /v1/{prefix}/namespaces/{ns}/tables/{name}`).
async fn rest_commit_table(
    cfg: &IcebergConfig,
    ident: &TableIdent,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let base = cfg.iceberg_rest_uri.trim_end_matches('/');

    // Discover optional catalog prefix from /v1/config (Lakekeeper returns warehouse UUID prefix).
    let config_url = format!("{base}/v1/config");
    let config_resp: serde_json::Value = client
        .get(&config_url)
        .query(&[("warehouse", cfg.iceberg_warehouse.as_str())])
        .send()
        .await
        .with_context(|| format!("fetching REST catalog config from {config_url}"))?
        .error_for_status()?
        .json()
        .await?;

    let prefix = config_resp
        .pointer("/overrides/prefix")
        .or_else(|| config_resp.pointer("/defaults/prefix"))
        .and_then(serde_json::Value::as_str);

    let ns_path = ident.namespace().to_url_string();
    let table_name = ident.name();
    let commit_url = match prefix {
        Some(p) if !p.is_empty() => {
            format!("{base}/v1/{p}/namespaces/{ns_path}/tables/{table_name}")
        }
        _ => format!("{base}/v1/namespaces/{ns_path}/tables/{table_name}"),
    };

    let body = serde_json::json!({
        "requirements": requirements,
        "updates": updates,
    });

    let resp = client.post(&commit_url).json(&body).send().await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(anyhow!(
            "Iceberg REST commit to {commit_url} failed ({status}): {text}"
        ));
    }
    Ok(())
}

async fn write_manifest(
    table: &Table,
    metadata_dir: &str,
    commit_uuid: Uuid,
    idx: u64,
    snapshot_id: i64,
    default_seq_num: i64,
    entries: Vec<ManifestEntry>,
) -> Result<ManifestFile> {
    let path = format!(
        "{metadata_dir}/{commit_uuid}-m{idx}.{}",
        DataFileFormat::Avro
    );
    let output_file = table.file_io().new_output(path)?;
    let metadata = table.metadata();
    let builder = ManifestWriterBuilder::new(
        output_file,
        Some(snapshot_id),
        metadata.current_schema().clone(),
        (**metadata.default_partition_spec()).clone(),
    );
    let mut writer = match metadata.format_version() {
        FormatVersion::V1 => builder.build_v1(),
        FormatVersion::V2 => builder.build_v2_data(),
        FormatVersion::V3 => builder.build_v3_data(),
    };
    for entry in entries {
        let seq = entry.sequence_number().unwrap_or(default_seq_num);
        let file_seq = entry.file_sequence_number.or(Some(seq));
        let entry_snap = entry.snapshot_id.unwrap_or(snapshot_id);
        match entry.status {
            ManifestStatus::Added => writer.add_file(entry.data_file, seq)?,
            ManifestStatus::Existing => {
                writer.add_existing_file(entry.data_file, entry_snap, seq, file_seq)?;
            }
            ManifestStatus::Deleted => {
                writer.add_delete_file(entry.data_file, seq, file_seq)?;
            }
        }
    }
    Ok(writer.write_manifest_file().await?)
}

fn generate_snapshot_id(table: &Table) -> i64 {
    loop {
        let candidate = (Uuid::new_v4().as_u128() & (i64::MAX as u128)) as i64;
        if candidate > 0 && table.metadata().snapshot_by_id(candidate).is_none() {
            return candidate;
        }
    }
}

/// Background Iceberg batch flusher: accumulates raw events & watch sessions in memory and flushes
/// only non-empty batches on timer, row threshold, or graceful shutdown (zero empty commits!).
pub async fn run_iceberg_flusher(
    cfg: IcebergConfig,
    flush_interval: Duration,
    max_rows: usize,
    mut rx: mpsc::Receiver<IcebergBatchItem>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    let catalog = match connect_catalog(&cfg).await {
        Ok(c) => c,
        Err(err) => {
            error!(%err, "failed to connect to Iceberg REST catalog; Iceberg sink disabled");
            return;
        }
    };

    if let Err(err) = ensure_events_raw_table(&catalog, &cfg.iceberg_namespace).await {
        warn!(%err, "initial ensure_events_raw_table failed (will retry on flush)");
    }
    if let Err(err) = ensure_watch_sessions_table(&catalog, &cfg.iceberg_namespace).await {
        warn!(%err, "initial ensure_watch_sessions_table failed (will retry on flush)");
    }

    info!(
        uri = %cfg.iceberg_rest_uri,
        warehouse = %cfg.iceberg_warehouse,
        namespace = %cfg.iceberg_namespace,
        flush_secs = flush_interval.as_secs(),
        max_rows,
        "Iceberg batch flusher started"
    );

    let mut raw_buf: Vec<RawEventRow> = Vec::new();
    let mut sess_buf: Vec<WatchSession> = Vec::new();
    let mut ticker = tokio::time::interval(flush_interval);
    ticker.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                info!("draining Iceberg buffer before shutdown");
                while let Ok(item) = rx.try_recv() {
                    push_item(item, &mut raw_buf, &mut sess_buf);
                }
                flush_buffers(&catalog, &cfg.iceberg_namespace, &mut raw_buf, &mut sess_buf, &metrics).await;
                break;
            }
            _ = ticker.tick() => {
                flush_buffers(&catalog, &cfg.iceberg_namespace, &mut raw_buf, &mut sess_buf, &metrics).await;
            }
            maybe_item = rx.recv() => {
                match maybe_item {
                    Some(item) => {
                        push_item(item, &mut raw_buf, &mut sess_buf);
                        if raw_buf.len() + sess_buf.len() >= max_rows {
                            flush_buffers(&catalog, &cfg.iceberg_namespace, &mut raw_buf, &mut sess_buf, &metrics).await;
                        }
                    }
                    None => {
                        flush_buffers(&catalog, &cfg.iceberg_namespace, &mut raw_buf, &mut sess_buf, &metrics).await;
                        break;
                    }
                }
            }
        }
    }
}

fn push_item(
    item: IcebergBatchItem,
    raw_buf: &mut Vec<RawEventRow>,
    sess_buf: &mut Vec<WatchSession>,
) {
    match item {
        IcebergBatchItem::RawEvent(r) => raw_buf.push(r),
        IcebergBatchItem::WatchSession(ws) => sess_buf.push(ws),
    }
}

async fn flush_buffers(
    catalog: &RestCatalog,
    ns_name: &str,
    raw_buf: &mut Vec<RawEventRow>,
    sess_buf: &mut Vec<WatchSession>,
    metrics: &Arc<Metrics>,
) {
    if !raw_buf.is_empty() {
        match append_raw_events(catalog, ns_name, raw_buf).await {
            Ok(n) => {
                info!(
                    table = TABLE_EVENTS_RAW,
                    rows = n,
                    "committed Iceberg batch"
                );
                metrics
                    .iceberg_commits_total
                    .fetch_add(1, Ordering::Relaxed);
                metrics
                    .iceberg_rows_written_total
                    .fetch_add(n as u64, Ordering::Relaxed);
                raw_buf.clear();
            }
            Err(err) => {
                error!(table = TABLE_EVENTS_RAW, rows = raw_buf.len(), %err, "Iceberg commit failed (will retry)");
                metrics
                    .iceberg_commit_errors_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    if !sess_buf.is_empty() {
        match append_watch_sessions(catalog, ns_name, sess_buf).await {
            Ok(n) => {
                info!(
                    table = TABLE_WATCH_SESSIONS,
                    rows = n,
                    "committed Iceberg batch"
                );
                metrics
                    .iceberg_commits_total
                    .fetch_add(1, Ordering::Relaxed);
                metrics
                    .iceberg_rows_written_total
                    .fetch_add(n as u64, Ordering::Relaxed);
                sess_buf.clear();
            }
            Err(err) => {
                error!(table = TABLE_WATCH_SESSIONS, rows = sess_buf.len(), %err, "Iceberg commit failed (will retry)");
                metrics
                    .iceberg_commit_errors_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}
