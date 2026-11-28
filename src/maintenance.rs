use crate::config::{IcebergConfig, MaintenanceArgs};
use crate::iceberg_sink::{
    DailyWatchRow, TABLE_EVENTS_RAW, TABLE_WATCH_SESSIONS, build_daily_watch_batches,
    commit_replace_files, connect_catalog, days_to_naive_date, ensure_daily_watch_table,
    naive_date_to_days, write_partitioned_batches,
};
use anyhow::{Context, Result};
use arrow_array::{Array, BooleanArray, Date32Array, Float64Array, StringArray};
use chrono::{Duration, Utc};
use futures::TryStreamExt;
use iceberg::expr::Reference;
use iceberg::spec::{Datum, Literal, Operation, PrimitiveLiteral};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, TableIdent};
use iceberg_catalog_rest::RestCatalog;
use std::collections::{BTreeMap, HashSet};
use tracing::{info, warn};

/// Runs daily Iceberg maintenance replacing the Spark CronJob:
/// 1. Compact small Parquet files per partition (`events_raw`, `watch_sessions`)
/// 2. Expire snapshots older than `expire_older_than_days` (keeping `retain_last_snapshots`) + delete unreferenced files one by one
/// 3. Recompute `daily_watch` idempotently over the last `daily_watch_lookback_days`
pub async fn run_maintenance(args: MaintenanceArgs) -> Result<()> {
    let catalog = connect_catalog(&args.iceberg).await?;
    let ns = &args.iceberg.iceberg_namespace;

    info!(
        namespace = %ns,
        dry_run = args.dry_run,
        compact_min_files = args.compact_min_files,
        expire_days = args.expire_older_than_days,
        retain_last = args.retain_last_snapshots,
        lookback_days = args.daily_watch_lookback_days,
        "starting Iceberg maintenance"
    );

    for table_name in [TABLE_EVENTS_RAW, TABLE_WATCH_SESSIONS] {
        let ident = TableIdent::from_strs([ns.as_str(), table_name])?;
        if !catalog.table_exists(&ident).await? {
            info!(table = %ident, "table does not exist yet, skipping");
            continue;
        }
        let table = catalog.load_table(&ident).await?;
        let table = compact_table(
            &args.iceberg,
            &catalog,
            table,
            args.compact_min_files,
            args.dry_run,
        )
        .await?;
        expire_and_cleanup(
            &catalog,
            table,
            args.expire_older_than_days,
            args.retain_last_snapshots as usize,
            args.dry_run,
        )
        .await?;
    }

    recompute_daily_watch(
        &args.iceberg,
        &catalog,
        ns,
        args.daily_watch_lookback_days,
        args.dry_run,
    )
    .await?;

    info!("Iceberg maintenance complete");
    Ok(())
}

/// Compacts partitions that have >= `min_files` live Parquet data files into a single Parquet file per partition.
async fn compact_table(
    cfg: &IcebergConfig,
    catalog: &RestCatalog,
    table: Table,
    min_files: usize,
    dry_run: bool,
) -> Result<Table> {
    let Some(snap) = table.metadata().current_snapshot() else {
        info!(table = %table.identifier(), "no snapshots, skipping compaction");
        return Ok(table);
    };

    // Group live data files by partition day (first partition field = Date32)
    let mut files_by_day: BTreeMap<i32, Vec<String>> = BTreeMap::new();
    let manifest_list = table.manifest_list_reader(snap).load().await?;
    for mf in manifest_list.entries() {
        let manifest = table.manifest_reader().read(mf).await?;
        for entry in manifest.entries() {
            if !entry.is_alive() {
                continue;
            }
            if let Some(day_i32) = extract_partition_day(entry.data_file().partition()) {
                files_by_day
                    .entry(day_i32)
                    .or_default()
                    .push(entry.data_file().file_path().to_owned());
            }
        }
    }

    let candidate_days: Vec<(i32, Vec<String>)> = files_by_day
        .into_iter()
        .filter(|(_, paths)| paths.len() >= min_files)
        .collect();

    if candidate_days.is_empty() {
        info!(table = %table.identifier(), "no partitions need compaction");
        return Ok(table);
    }

    let total_input_files: usize = candidate_days.iter().map(|(_, p)| p.len()).sum();
    info!(
        table = %table.identifier(),
        partitions = candidate_days.len(),
        input_files = total_input_files,
        dry_run,
        "compacting fragmented partitions"
    );

    if dry_run {
        return Ok(table);
    }

    // Identify partition column name from default partition spec
    let part_col_name = table
        .metadata()
        .default_partition_spec()
        .fields()
        .first()
        .and_then(|pf| table.metadata().current_schema().field_by_id(pf.source_id))
        .map(|f| f.name.clone())
        .context("table has no date partition column")?;

    let mut removed_paths = HashSet::new();
    let mut batches_to_write = Vec::new();

    for (day_i32, paths) in candidate_days {
        let filter = Reference::new(&part_col_name).equal_to(Datum::date(day_i32));
        let scan = table.scan().with_filter(filter).build()?;
        let batches: Vec<_> = scan.to_arrow().await?.try_collect().await?;
        for b in batches {
            if b.num_rows() > 0 {
                batches_to_write.push((day_i32, b));
            }
        }
        removed_paths.extend(paths);
    }

    let new_files = write_partitioned_batches(&table, batches_to_write, "compact").await?;
    let new_count = new_files.len();
    let updated = commit_replace_files(
        cfg,
        catalog,
        &table,
        Operation::Replace,
        &removed_paths,
        new_files,
    )
    .await?;

    info!(
        table = %updated.identifier(),
        removed = removed_paths.len(),
        added = new_count,
        "compaction committed"
    );
    Ok(updated)
}

/// Expires old snapshots and deletes newly unreferenced data/manifest files one by one
/// (compatible with SeaweedFS without bulk S3 DeleteObjects).
async fn expire_and_cleanup(
    catalog: &RestCatalog,
    table: Table,
    older_than_days: i64,
    retain_last: usize,
    dry_run: bool,
) -> Result<()> {
    let cutoff_ms = (Utc::now() - Duration::days(older_than_days)).timestamp_millis();
    let before_ids: HashSet<i64> = table
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();

    if before_ids.len() <= retain_last {
        info!(
            table = %table.identifier(),
            snapshots = before_ids.len(),
            retain_last,
            "not enough snapshots to expire"
        );
        return Ok(());
    }

    // Collect all files referenced before expiration so we know which ones become orphaned afterwards.
    let files_before = collect_all_referenced_files(&table).await?;

    if dry_run {
        let expirable = table
            .metadata()
            .snapshots()
            .filter(|s| s.timestamp_ms() < cutoff_ms)
            .count();
        info!(
            table = %table.identifier(),
            total_snapshots = before_ids.len(),
            older_than_cutoff = expirable,
            "dry-run: skipping snapshot expiration"
        );
        return Ok(());
    }

    let tx = Transaction::new(&table);
    let tx = tx
        .expire_snapshots()
        .expire_older_than_ms(cutoff_ms)
        .retain_last(retain_last.max(1))
        .apply(tx)?;
    let updated = tx.commit(catalog).await?;

    let after_ids: HashSet<i64> = updated
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    let expired_count = before_ids.len().saturating_sub(after_ids.len());
    info!(
        table = %updated.identifier(),
        expired_snapshots = expired_count,
        remaining_snapshots = after_ids.len(),
        "snapshot expiration committed"
    );

    if expired_count == 0 {
        return Ok(());
    }

    // Delete files no longer referenced by any remaining snapshot (one by one for SeaweedFS compatibility).
    let files_after = collect_all_referenced_files(&updated).await?;
    let mut deleted = 0usize;
    for path in files_before.difference(&files_after) {
        if let Err(err) = updated.file_io().delete(path).await {
            warn!(path, %err, "failed to delete unreferenced file (continuing)");
        } else {
            deleted += 1;
        }
    }
    info!(
        table = %updated.identifier(),
        deleted_files = deleted,
        "cleaned up unreferenced S3 files"
    );
    Ok(())
}

async fn collect_all_referenced_files(table: &Table) -> Result<HashSet<String>> {
    let mut paths = HashSet::new();
    for snap in table.metadata().snapshots() {
        paths.insert(snap.manifest_list().to_owned());
        if let Ok(ml) = table.manifest_list_reader(snap).load().await {
            for mf in ml.entries() {
                paths.insert(mf.manifest_path.clone());
                if let Ok(manifest) = table.manifest_reader().read(mf).await {
                    for entry in manifest.entries() {
                        if entry.is_alive() {
                            paths.insert(entry.data_file().file_path().to_owned());
                        }
                    }
                }
            }
        }
    }
    Ok(paths)
}

/// Recomputes `lake.<ns>.daily_watch` over `[today - lookback_days ..= today]` idempotently.
async fn recompute_daily_watch(
    cfg: &IcebergConfig,
    catalog: &RestCatalog,
    ns: &str,
    lookback_days: i64,
    dry_run: bool,
) -> Result<()> {
    let sessions_ident = TableIdent::from_strs([ns, TABLE_WATCH_SESSIONS])?;
    if !catalog.table_exists(&sessions_ident).await? {
        info!("watch_sessions table does not exist yet, skipping daily_watch");
        return Ok(());
    }
    let sessions_table = catalog.load_table(&sessions_ident).await?;
    let daily_table = ensure_daily_watch_table(catalog, ns).await?;

    let cutoff_date = Utc::now().date_naive() - Duration::days(lookback_days);
    let cutoff_day_i32 = naive_date_to_days(cutoff_date);

    let filter =
        Reference::new("stopped_day").greater_than_or_equal_to(Datum::date(cutoff_day_i32));
    let scan = sessions_table
        .scan()
        .select(["stopped_day", "usr", "watched_s", "completed"])
        .with_filter(filter)
        .build()?;

    let batches: Vec<_> = scan.to_arrow().await?.try_collect().await?;

    // Aggregate (stopped_day, usr) -> (sessions, sum_watched_s, completed_count)
    let mut agg: BTreeMap<(i32, String), (i64, f64, i64)> = BTreeMap::new();
    for batch in batches {
        let day_col = batch
            .column_by_name("stopped_day")
            .and_then(|c| c.as_any().downcast_ref::<Date32Array>())
            .context("missing Date32 stopped_day column")?;
        let usr_col = batch
            .column_by_name("usr")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .context("missing String usr column")?;
        let watched_col = batch
            .column_by_name("watched_s")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .context("missing Float64 watched_s column")?;
        let completed_col = batch
            .column_by_name("completed")
            .and_then(|c| c.as_any().downcast_ref::<BooleanArray>())
            .context("missing Boolean completed column")?;

        for row in 0..batch.num_rows() {
            if day_col.is_null(row) || usr_col.is_null(row) {
                continue;
            }
            let day = day_col.value(row);
            if day < cutoff_day_i32 {
                continue;
            }
            let usr = usr_col.value(row).to_owned();
            let watched = if watched_col.is_null(row) {
                0.0
            } else {
                watched_col.value(row)
            };
            let comp = if !completed_col.is_null(row) && completed_col.value(row) {
                1
            } else {
                0
            };
            let entry = agg.entry((day, usr)).or_insert((0, 0.0, 0));
            entry.0 += 1;
            entry.1 += watched;
            entry.2 += comp;
        }
    }

    let rows: Vec<DailyWatchRow> = agg
        .into_iter()
        .filter_map(|((day_i32, usr), (sessions, watched_s, completed))| {
            let day = days_to_naive_date(day_i32)?;
            let watched_min = ((watched_s / 60.0) * 10.0).round() / 10.0;
            Some(DailyWatchRow {
                day,
                usr,
                sessions,
                watched_min,
                completed,
            })
        })
        .collect();

    // Find existing files in daily_watch for partitions >= cutoff_day_i32 to overwrite cleanly
    let mut removed_paths = HashSet::new();
    if let Some(snap) = daily_table.metadata().current_snapshot() {
        let ml = daily_table.manifest_list_reader(snap).load().await?;
        for mf in ml.entries() {
            let manifest = daily_table.manifest_reader().read(mf).await?;
            for entry in manifest.entries() {
                if !entry.is_alive() {
                    continue;
                }
                if let Some(day_i32) = extract_partition_day(entry.data_file().partition())
                    && day_i32 >= cutoff_day_i32
                {
                    removed_paths.insert(entry.data_file().file_path().to_owned());
                }
            }
        }
    }

    info!(
        table = %daily_table.identifier(),
        cutoff = %cutoff_date,
        aggregated_rows = rows.len(),
        replaced_files = removed_paths.len(),
        dry_run,
        "recomputed daily_watch aggregate"
    );

    if dry_run || (rows.is_empty() && removed_paths.is_empty()) {
        return Ok(());
    }

    let batches = build_daily_watch_batches(&daily_table, &rows)?;
    let added_files = write_partitioned_batches(&daily_table, batches, "daily-watch").await?;
    commit_replace_files(
        cfg,
        catalog,
        &daily_table,
        Operation::Overwrite,
        &removed_paths,
        added_files,
    )
    .await?;

    info!(
        table = %daily_table.identifier(),
        rows = rows.len(),
        "daily_watch overwrite committed"
    );
    Ok(())
}

fn extract_partition_day(partition: &iceberg::spec::Struct) -> Option<i32> {
    match partition.fields().first()?.as_ref()? {
        Literal::Primitive(PrimitiveLiteral::Int(d)) => Some(*d),
        _ => None,
    }
}
