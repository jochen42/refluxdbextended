//! Regression test: two writes for one primary key are one row, before and
//! after a compaction.
//!
//! The planner deduplicates only chunks that share a partition id
//! (`iox_query::physical_optimizer::dedup::split::SplitDedup`). A compaction
//! output has a different `chunk_time` than the gen1 files that hold later
//! writes for the same timestamps, so a partition id derived from `chunk_time`
//! left those rows as two rows, and the next compaction wrote both into one
//! file for good.
//!
//! Lives in its own test binary for the same reason as `compaction_e2e.rs`:
//! `ParquetFileId::new` increments a global counter that other tests assert on.

use arrow::array::RecordBatch;
use futures_util::StreamExt;
use influxdb3_cache::distinct_cache::DistinctCacheProvider;
use influxdb3_cache::last_cache::LastCacheProvider;
use influxdb3_catalog::catalog::Catalog;
use influxdb3_shutdown::ShutdownManager;
use influxdb3_types::DatabaseName;
use influxdb3_wal::WalConfig;
use influxdb3_write::compaction::{CompactionConfig, CompactionService};
use influxdb3_write::paths::CompactionInfoFilePath;
use influxdb3_write::persister::Persister;
use influxdb3_write::write_buffer::{WriteBufferImpl, WriteBufferImplArgs};
use influxdb3_write::{Bufferer, ChunkContainer, ChunkFilter, Precision, WriteBuffer};
use iox_query::exec::Executor;
use iox_query::frontend::reorg::ReorgPlanner;
use iox_time::MockProvider;
use metric::Registry;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const DB: &str = "testdb";
const TABLE: &str = "testtable";

/// Write one line and force a snapshot, so that the line is in its own gen1
/// parquet file when this returns.
async fn write_and_snapshot(write_buffer: &Arc<WriteBufferImpl>, lp: &str) {
    write_no_snapshot(write_buffer, lp).await;
    if let Some((snapshot_done, _details, permit)) = write_buffer.wal().force_flush_buffer().await {
        snapshot_done.await.expect("snapshot did not complete");
        drop(permit);
    }
}

/// Write one line and leave it in the buffer.
async fn write_no_snapshot(write_buffer: &Arc<WriteBufferImpl>, lp: &str) {
    write_buffer
        .write_lp(
            DatabaseName::new(DB).unwrap(),
            lp,
            iox_time::Time::from_timestamp_nanos(0),
            false,
            Precision::Nanosecond,
            false,
        )
        .await
        .unwrap();
}

/// Read the table the way a query does: all chunks of the write buffer
/// (buffer and parquet) through a plan with deduplication.
async fn read_table(
    write_buffer: &Arc<WriteBufferImpl>,
    catalog: &Arc<Catalog>,
    executor: &Arc<Executor>,
) -> RecordBatch {
    let db_schema = catalog.db_schema(DB).unwrap();
    let table_def = db_schema.table_definition(TABLE).unwrap();
    let ctx = executor.new_context();
    let filter = ChunkFilter::new(&table_def, &[]).unwrap();
    let chunks = write_buffer
        .get_table_chunks(
            Arc::clone(&db_schema),
            Arc::clone(&table_def),
            &filter,
            None,
            &ctx.inner().state(),
        )
        .unwrap();
    let logical_plan = ReorgPlanner::new()
        .compact_plan(
            data_types::TableId::new(0),
            Arc::from(TABLE),
            &table_def.schema,
            chunks,
            table_def.sort_key.clone(),
        )
        .unwrap();
    let physical_plan = ctx.create_physical_plan(&logical_plan).await.unwrap();
    let batches = ctx.collect(physical_plan).await.unwrap();
    arrow::compute::concat_batches(&table_def.schema.as_arrow(), &batches).unwrap()
}

/// Number of rows that have a value in `column`.
fn values_in(batch: &RecordBatch, column: &str) -> usize {
    let col = batch
        .column_by_name(column)
        .unwrap_or_else(|| panic!("no column {column}"));
    col.len() - col.null_count()
}

/// A clock for the compactor that is past the time of every row of the tests.
/// A window goes up to its generation only when its time is past.
fn compaction_clock() -> Arc<dyn iox_time::TimeProvider> {
    Arc::new(MockProvider::new(iox_time::Time::from_timestamp_nanos(
        1_000_000_000_000_000,
    )))
}

/// Run every compaction job the service finds now. Returns the number of jobs.
async fn compact(service: &CompactionService) -> usize {
    let jobs = service.identify_compaction_jobs().await.unwrap();
    let n = jobs.len();
    for job in jobs {
        service.execute_compaction_job(job).await.unwrap();
    }
    n
}

/// The parts of a node that writes, compacts and answers queries.
struct TestEnv {
    object_store: Arc<dyn ObjectStore>,
    catalog: Arc<Catalog>,
    persister: Arc<Persister>,
    metric_registry: Arc<Registry>,
    executor: Arc<Executor>,
    write_buffer: Arc<WriteBufferImpl>,
}

async fn setup() -> TestEnv {
    let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let time_provider: Arc<dyn iox_time::TimeProvider> =
        Arc::new(MockProvider::new(iox_time::Time::from_timestamp_nanos(0)));
    let catalog = Catalog::new(
        "test-host",
        Arc::clone(&object_store),
        Arc::clone(&time_provider),
        Default::default(),
    )
    .await
    .unwrap();
    let persister = Arc::new(Persister::new(
        Arc::clone(&object_store),
        "test-host",
        Arc::clone(&time_provider),
        None,
    ));
    let last_cache = LastCacheProvider::new_from_catalog(Arc::clone(&catalog))
        .await
        .unwrap();
    let distinct_cache =
        DistinctCacheProvider::new_from_catalog(Arc::clone(&time_provider), Arc::clone(&catalog))
            .await
            .unwrap();
    let metric_registry = Arc::new(Registry::default());

    // One executor for the write buffer, the compactor, and the reads. Its
    // runtime resolves iox://influxdb3/ to the object store of the test.
    let executor = Arc::new(Executor::new_testing());
    {
        let ctx = executor.new_context();
        datafusion_util::config::register_iox_object_store(
            ctx.inner().runtime_env(),
            "influxdb3",
            Arc::clone(&object_store),
        );
    }

    let write_buffer = WriteBufferImpl::new(WriteBufferImplArgs {
        persister: Arc::clone(&persister),
        catalog: Arc::clone(&catalog),
        last_cache,
        distinct_cache,
        time_provider: Arc::clone(&time_provider),
        executor: Arc::clone(&executor),
        wal_config: WalConfig::test_config(),
        parquet_cache: None,
        metric_registry: Arc::clone(&metric_registry),
        snapshotted_wal_files_to_keep: 10,
        query_file_limit: None,
        n_snapshots_to_load_on_start: std::num::NonZeroU64::new(1).unwrap(),
        shutdown: ShutdownManager::new_testing().register("test"),
        wal_replay_concurrency_limit: 1,
        parquet_snapshot_concurrency_limit: std::num::NonZeroUsize::new(1).unwrap(),
        shared_inventory: None,
    })
    .await
    .unwrap();

    catalog.create_database(DB).await.unwrap();

    // A first table, so that the table of the test does not have the id 0.
    // The buffer chunks of upstream have the table id in their partition id and
    // the parquet chunks have 0 there, so table 0 alone hides a difference.
    write_and_snapshot(&write_buffer, "othertable x=1i 5").await;

    TestEnv {
        object_store,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    }
}

/// The two cases run in one test, one after the other. `Executor::new_testing`
/// shares one executor in the process, and that executor does its IO on the
/// runtime of the test that made it. A second `#[tokio::test]` in this binary
/// loses that runtime when the first test ends.
#[tokio::test]
async fn writes_for_one_key_are_one_row() {
    a_buffered_write_and_a_persisted_write_for_one_key_are_one_row().await;
    two_writes_for_one_key_are_one_row_before_and_after_compaction().await;
    the_later_write_of_a_field_wins_before_and_after_compaction().await;
    overlapping_files_are_merged_into_files_that_do_not_overlap().await;
    a_merge_waits_and_a_late_file_does_not_start_the_wait_again().await;
    a_compacted_file_of_an_old_version_is_written_again().await;
    the_later_write_wins_also_when_the_older_rows_were_compacted_later().await;
    manifests_of_jobs_that_run_together_have_ids_in_the_order_of_publication().await;
    the_cold_gc_deletes_replaced_files_after_the_window().await;
    the_inventory_checkpoint_has_only_tombstones_above_the_wal_file_mark().await;
}

/// A row in the buffer and a row in a parquet file for one primary key are one
/// row. No compaction runs here.
async fn a_buffered_write_and_a_persisted_write_for_one_key_are_one_row() {
    let TestEnv {
        catalog,
        executor,
        write_buffer,
        ..
    } = setup().await;

    for ts in [10, 20, 30] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i {ts}")).await;
    }
    let table_def = catalog
        .db_schema(DB)
        .unwrap()
        .table_definition(TABLE)
        .unwrap();
    assert_ne!(table_def.table_id.get(), 0);

    write_no_snapshot(&write_buffer, &format!("{TABLE} b=2i 20")).await;
    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 3, "buffer and parquet: one row per key");
    assert_eq!(values_in(&batch, "a"), 3);
    assert_eq!(values_in(&batch, "b"), 1);
}

/// Writes for one primary key before and after a compaction are one row, in
/// the query and in the files of the next compactions.
async fn two_writes_for_one_key_are_one_row_before_and_after_compaction() {
    let TestEnv {
        object_store,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();

    let mut gen_durations = HashMap::new();
    gen_durations.insert(1, Duration::from_nanos(1));
    gen_durations.insert(2, Duration::from_nanos(100));
    gen_durations.insert(3, Duration::from_nanos(100_000));
    let compaction_service = CompactionService::new(
        CompactionConfig {
            enabled: true,
            interval: Duration::from_secs(1),
            max_files_per_run: 10,
            min_files_for_compaction: 2,
            max_concurrent_compactions: 4,
            generation_durations: gen_durations,
            delete_grace: Duration::ZERO,
            keep_generations_trailing_window: Duration::ZERO,
            cold_gc_enabled: false,
            cold_gc_max_deletes_per_run: 5000,
            consumer_convergence: None,
            checkpoint_every_n_cycles: 0,
            claim_ttl: Duration::from_secs(60),
            gen1_open_chunk_grace: None,
            merge_overlaps_after: None,
            rewrite_compacted_before: None,
        },
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        compaction_clock(),
        ShutdownManager::new_testing().register("test"),
        Arc::clone(&metric_registry),
    );

    // Step 1: five keys with field a in the gen2 window [100, 200), each in
    // its own gen1 file, and one key in a later window. All are in the gen1
    // chunk that starts at 0.
    for ts in [110, 120, 130, 140, 150, 250] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i {ts}")).await;
    }
    let table_id = catalog
        .db_schema(DB)
        .unwrap()
        .table_definition(TABLE)
        .unwrap()
        .table_id;
    assert_ne!(table_id.get(), 0);
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(files.len(), 6, "expected gen1 files");
    assert!(files.iter().all(|f| f.chunk_time == 0));

    // Step 2: the window [100, 200) is over, its files become one gen2 file.
    // Its chunk time is 100, not 0.
    assert_eq!(compact(&compaction_service).await, 1);
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(files.len(), 2, "one gen2 file and the gen1 file at 250");
    let gen2: Vec<_> = files.iter().filter(|f| f.path.contains("/gen2/")).collect();
    assert_eq!(gen2.len(), 1);
    assert_eq!(gen2[0].row_count, 5);
    assert_ne!(gen2[0].chunk_time, 0);

    // Step 3: field b for four of the five keys, in new gen1 files (chunk time 0).
    for ts in [120, 130, 140, 150] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} b=2i {ts}")).await;
    }
    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(
        batch.num_rows(),
        6,
        "gen2 file and later gen1 files: one row per key"
    );
    assert_eq!(values_in(&batch, "a"), 6);
    assert_eq!(values_in(&batch, "b"), 4);

    // Step 4: field c for one key, left in the buffer.
    write_no_snapshot(&write_buffer, &format!("{TABLE} c=3i 130")).await;
    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 6, "buffer and parquet: one row per key");
    assert_eq!(values_in(&batch, "c"), 1);

    // Step 5: compact until nothing is left to do. The later gen1 files become
    // a second gen2 file in the same window.
    if let Some((snapshot_done, _details, permit)) = write_buffer.wal().force_flush_buffer().await {
        snapshot_done.await.expect("snapshot did not complete");
        drop(permit);
    }
    let mut rounds = 0;
    while compact(&compaction_service).await > 0 {
        rounds += 1;
        assert!(rounds < 10, "compaction does not settle");
    }
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(
        files.iter().filter(|f| f.path.contains("/gen2/")).count(),
        2,
        "files: {files:?}"
    );
    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 6, "two gen2 files: one row per key");

    // Step 6: a key in the next gen3 window. The gen3 window [0, 100000) is
    // over, and all its files become one gen3 file.
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i 150000")).await;
    let mut rounds = 0;
    while compact(&compaction_service).await > 0 {
        rounds += 1;
        assert!(rounds < 10, "compaction does not settle");
    }
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(files.len(), 2, "one gen3 file and the gen1 file at 150000");
    let rows_in_files: u64 = files.iter().map(|f| f.row_count).sum();
    assert_eq!(
        rows_in_files, 7,
        "compaction merged the rows of each key; files: {files:?}"
    );

    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 7, "after compaction: one row per key");
    assert_eq!(values_in(&batch, "a"), 7);
    assert_eq!(values_in(&batch, "b"), 4);
    assert_eq!(values_in(&batch, "c"), 1);
}

/// The value of field `a` in the row with this time.
fn a_at(batch: &RecordBatch, time: i64) -> Option<i64> {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{Int64Type, TimestampNanosecondType};
    let times = batch
        .column_by_name("time")
        .unwrap()
        .as_primitive::<TimestampNanosecondType>();
    let a = batch
        .column_by_name("a")
        .unwrap()
        .as_primitive::<Int64Type>();
    let rows: Vec<usize> = (0..batch.num_rows())
        .filter(|i| times.value(*i) == time)
        .collect();
    assert_eq!(rows.len(), 1, "one row for time {time}");
    (!a.is_null(rows[0])).then(|| a.value(rows[0]))
}

/// A client writes a field of a key again with a new value after the first
/// row was compacted. The later write wins, in the query and in the files of
/// the next compactions. The file with the later write starts at a lower time
/// than the compacted file with the first write.
async fn the_later_write_of_a_field_wins_before_and_after_compaction() {
    let TestEnv {
        object_store,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();

    let mut gen_durations = HashMap::new();
    gen_durations.insert(1, Duration::from_nanos(1));
    gen_durations.insert(2, Duration::from_nanos(100));
    gen_durations.insert(3, Duration::from_nanos(100_000));
    let compaction_service = CompactionService::new(
        CompactionConfig {
            enabled: true,
            interval: Duration::from_secs(1),
            max_files_per_run: 10,
            min_files_for_compaction: 2,
            max_concurrent_compactions: 4,
            generation_durations: gen_durations,
            delete_grace: Duration::ZERO,
            keep_generations_trailing_window: Duration::ZERO,
            cold_gc_enabled: false,
            cold_gc_max_deletes_per_run: 5000,
            consumer_convergence: None,
            checkpoint_every_n_cycles: 0,
            claim_ttl: Duration::from_secs(60),
            gen1_open_chunk_grace: None,
            merge_overlaps_after: None,
            rewrite_compacted_before: None,
        },
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        compaction_clock(),
        ShutdownManager::new_testing().register("test"),
        Arc::clone(&metric_registry),
    );

    // First values for the keys 20 to 50 and a key in a later gen2 window.
    // The keys 20 to 50 become one gen2 file.
    for ts in [20, 30, 40, 50, 150] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i {ts}")).await;
    }
    assert_eq!(compact(&compaction_service).await, 1);
    let table_id = catalog
        .db_schema(DB)
        .unwrap()
        .table_definition(TABLE)
        .unwrap()
        .table_id;
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(files.len(), 2);
    let gen2: Vec<_> = files.iter().filter(|f| f.path.contains("/gen2/")).collect();
    assert_eq!(gen2.len(), 1);
    assert_eq!((gen2[0].min_time, gen2[0].max_time), (20, 50));

    // A new key at 10 and a new value for the key 30, in later gen1 files.
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=9i 10")).await;
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=2i 30")).await;

    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 6);
    assert_eq!(a_at(&batch, 30), Some(2), "query: the later write wins");

    // The two gen1 files become a second gen2 file that starts at 10, before
    // the first gen2 file.
    let mut rounds = 0;
    while compact(&compaction_service).await > 0 {
        rounds += 1;
        assert!(rounds < 10, "compaction does not settle");
    }
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(
        files.iter().filter(|f| f.path.contains("/gen2/")).count(),
        2,
        "files: {files:?}"
    );
    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 6);
    assert_eq!(
        a_at(&batch, 30),
        Some(2),
        "two gen2 files: the later write wins"
    );

    // A key in the next gen3 window: the two gen2 files and the gen1 file at
    // 150 become one gen3 file.
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i 150000")).await;
    let mut rounds = 0;
    while compact(&compaction_service).await > 0 {
        rounds += 1;
        assert!(rounds < 10, "compaction does not settle");
    }
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(files.len(), 2, "files after the compactions: {files:?}");
    let gen3: Vec<_> = files.iter().filter(|f| f.path.contains("/gen3/")).collect();
    assert_eq!(gen3.len(), 1);
    assert_eq!(gen3[0].row_count, 6);

    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 7);
    assert_eq!(
        a_at(&batch, 30),
        Some(2),
        "after compaction: the later write wins"
    );
}

/// A row arrives after the rows around it were compacted, so its gen1 file
/// overlaps the compacted file in time. The merge writes files that do not
/// overlap, one for each window of the compacted file's generation, and the
/// late row replaces the row it was written over.
async fn overlapping_files_are_merged_into_files_that_do_not_overlap() {
    let TestEnv {
        object_store,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();

    let compaction_service = CompactionService::new(
        merge_config(Duration::ZERO),
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        compaction_clock(),
        ShutdownManager::new_testing().register("test"),
        Arc::clone(&metric_registry),
    );
    let files = || {
        let table_id = catalog
            .db_schema(DB)
            .unwrap()
            .table_definition(TABLE)
            .unwrap()
            .table_id;
        let mut files = write_buffer.persisted_files().get_files(db_id, table_id);
        files.sort_by_key(|f| f.min_time);
        files
    };

    // Two rows in each of the gen2 windows [0, 100) and [100, 200), and one
    // row in a later window: one gen2 file for each of the two windows.
    for ts in [20, 40, 130, 160, 350] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i {ts}")).await;
    }
    assert_eq!(compact(&compaction_service).await, 2);
    assert_eq!(files().len(), 3);
    assert_eq!((files()[1].min_time, files()[1].max_time), (130, 160));

    // A late file with a new value for the key 160 and a new key at 240: it
    // overlaps the second gen2 file and reaches into the window [200, 300).
    // And a late row before the first gen2 file, which overlaps nothing.
    write_and_snapshot(
        &write_buffer,
        &format!("{TABLE} a=2i 160\n{TABLE} a=2i 240"),
    )
    .await;
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=9i 10")).await;
    assert_eq!(files().len(), 5);

    // One job: the gen2 file and the gen1 file that overlaps it.
    assert_eq!(compact(&compaction_service).await, 1);
    let after = files();
    let ranges: Vec<(i64, i64, u64)> = after
        .iter()
        .map(|f| (f.min_time, f.max_time, f.row_count))
        .collect();
    assert_eq!(
        ranges,
        vec![
            (10, 10, 1),
            (20, 40, 2),
            (130, 160, 2),
            (240, 240, 1),
            (350, 350, 1)
        ],
        "one file for each window with rows, and the files that overlapped nothing"
    );
    for pair in after.windows(2) {
        assert!(
            pair[0].max_time < pair[1].min_time,
            "files overlap: {pair:?}"
        );
    }
    assert_eq!(
        after.iter().filter(|f| f.path.contains("/gen2/")).count(),
        3
    );

    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 7);
    assert_eq!(a_at(&batch, 160), Some(2), "the late write wins");
    assert_eq!(a_at(&batch, 130), Some(1));

    // Nothing overlaps any more: no further merge. The late row at 10 is
    // alone in its window and stays.
    assert_eq!(compact(&compaction_service).await, 0);
}

/// A compactor that merges overlapping files after `quiet`. Windows: gen2 100
/// ns, gen3 100,000 ns.
fn merge_config(quiet: Duration) -> CompactionConfig {
    let mut gen_durations = HashMap::new();
    gen_durations.insert(1, Duration::from_nanos(1));
    gen_durations.insert(2, Duration::from_nanos(100));
    gen_durations.insert(3, Duration::from_nanos(100_000));
    CompactionConfig {
        enabled: true,
        interval: Duration::from_secs(1),
        max_files_per_run: 10,
        min_files_for_compaction: 2,
        max_concurrent_compactions: 4,
        generation_durations: gen_durations,
        delete_grace: Duration::ZERO,
        keep_generations_trailing_window: Duration::ZERO,
        cold_gc_enabled: false,
        cold_gc_max_deletes_per_run: 5000,
        consumer_convergence: None,
        checkpoint_every_n_cycles: 0,
        claim_ttl: Duration::from_secs(60),
        gen1_open_chunk_grace: None,
        merge_overlaps_after: Some(quiet),
        rewrite_compacted_before: None,
    }
}

/// The merge of a compacted file with late files waits for the quiet time.
/// The wait counts from the first late file: a table that gets a late row
/// every few minutes is still merged. While the files wait, no other
/// compaction takes them.
async fn a_merge_waits_and_a_late_file_does_not_start_the_wait_again() {
    let TestEnv {
        object_store,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();
    let clock = Arc::new(MockProvider::new(iox_time::Time::from_timestamp_nanos(
        1_000_000_000_000_000,
    )));
    let compaction_service = CompactionService::new(
        merge_config(Duration::from_secs(600)),
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        Arc::clone(&clock) as Arc<dyn iox_time::TimeProvider>,
        ShutdownManager::new_testing().register("test"),
        Arc::clone(&metric_registry),
    );
    let file_count = || {
        let table_id = catalog
            .db_schema(DB)
            .unwrap()
            .table_definition(TABLE)
            .unwrap()
            .table_id;
        write_buffer
            .persisted_files()
            .get_files(db_id, table_id)
            .len()
    };

    for ts in [20, 40, 130, 160, 350] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i {ts}")).await;
    }
    assert_eq!(compact(&compaction_service).await, 2);
    assert_eq!(file_count(), 3);

    // Two late rows inside the gen2 file of the window [100, 200). They are
    // two gen1 files in a window that is over, but they wait for the merge.
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=2i 130")).await;
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=2i 160")).await;
    assert_eq!(compact(&compaction_service).await, 0);
    assert_eq!(file_count(), 5);

    // Five minutes later a third late row comes for the same gen2 file.
    clock.inc(Duration::from_secs(300));
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=3i 150")).await;
    assert_eq!(compact(&compaction_service).await, 0);
    assert_eq!(file_count(), 6);

    // Ten minutes after the first late row: one merge with all of them.
    clock.inc(Duration::from_secs(300));
    assert_eq!(compact(&compaction_service).await, 1);
    assert_eq!(file_count(), 3, "the merged gen2 file took the late files");

    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 6);
    assert_eq!(a_at(&batch, 20), Some(1));
    assert_eq!(a_at(&batch, 130), Some(2));
    assert_eq!(a_at(&batch, 150), Some(3));
    assert_eq!(a_at(&batch, 160), Some(2));
    assert_eq!(compact(&compaction_service).await, 0);
}

/// Compacted files from a version with the partition id defect hold two rows
/// for a key. No other file overlaps them, so neither a query nor a compaction
/// deduplicates them. With `rewrite_compacted_before` the compactor writes
/// them again, once, as files with one row for each key: one file for each
/// window, also where one old file ends and the next starts in a window.
async fn a_compacted_file_of_an_old_version_is_written_again() {
    let TestEnv {
        object_store,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();

    // Four rows, to have the table and its schema.
    for ts in [20, 130, 170, 240] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i {ts}")).await;
    }
    let table_id = catalog
        .db_schema(DB)
        .unwrap()
        .table_definition(TABLE)
        .unwrap()
        .table_id;
    let rows = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(rows.num_rows(), 4);

    // The files of the old version, written by compactions at 1000 s and
    // 1001 s: one with the rows at 20 and 130 twice, one with the row at 170
    // once and the row at 240 twice. Both reach into the gen2 window
    // [100, 200). They take the place of the gen1 files.
    let persisted = write_buffer.persisted_files();
    let gen1_files = persisted.get_files(db_id, table_id);
    assert_eq!(gen1_files.len(), 4);
    persisted.remove_persisted_files(&db_id, &table_id, &gen1_files);
    for (written_at, picks, min_time, max_time) in [
        (1_000, vec![0, 0, 1, 1], 20, 130),
        (1_001, vec![2, 3, 3], 170, 240),
    ] {
        let picks = arrow::array::UInt32Array::from(picks);
        let batch = arrow::compute::take_record_batch(&rows, &picks).unwrap();
        let mut bytes = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let compaction_id =
            uuid::Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, written_at, 0));
        let path = format!(
            "{}/dbs/{DB}-{}/{TABLE}-{}/gen2/1970-01-01/00-00/{compaction_id}.parquet",
            persister.node_identifier_prefix(),
            db_id.get(),
            table_id.get(),
        );
        let old_file = influxdb3_write::ParquetFile {
            id: influxdb3_id::ParquetFileId::new(),
            path: path.as_str().into(),
            size_bytes: bytes.len() as u64,
            row_count: batch.num_rows() as u64,
            chunk_time: 0,
            min_time,
            max_time,
        };
        object_store
            .put(&object_store::path::Path::from(path), bytes.into())
            .await
            .unwrap();
        persisted.add_persisted_file(&db_id, &table_id, &old_file);
    }

    // A query reads both rows of a key.
    let before = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(before.num_rows(), 7);

    let service = |rewrite_compacted_before: Option<iox_time::Time>| {
        let mut config = merge_config(Duration::ZERO);
        config.merge_overlaps_after = None;
        config.rewrite_compacted_before = rewrite_compacted_before;
        CompactionService::new(
            config,
            Arc::clone(&catalog),
            Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
            Arc::clone(&persister),
            Arc::clone(&executor),
            Arc::clone(&object_store),
            Arc::new(MockProvider::new(iox_time::Time::from_timestamp_nanos(
                1_000_000_000_000_000,
            ))) as Arc<dyn iox_time::TimeProvider>,
            ShutdownManager::new_testing().register("test"),
            Arc::clone(&metric_registry),
        )
    };
    let seconds = |s: i64| iox_time::Time::from_timestamp_nanos(s * 1_000_000_000);

    // Without the option, and with a time before the files were written, the
    // files stay.
    assert_eq!(compact(&service(None)).await, 0);
    assert_eq!(compact(&service(Some(seconds(500)))).await, 0);
    assert_eq!(persisted.get_files(db_id, table_id).len(), 2);

    // With a time after them: one job for both, one file for each gen2 window.
    let rewriting = service(Some(seconds(2_000)));
    assert_eq!(compact(&rewriting).await, 1);
    let mut after = persisted.get_files(db_id, table_id);
    after.sort_by_key(|f| f.min_time);
    let ranges: Vec<(i64, i64, u64)> = after
        .iter()
        .map(|f| (f.min_time, f.max_time, f.row_count))
        .collect();
    assert_eq!(ranges, vec![(20, 20, 1), (130, 170, 2), (240, 240, 1)]);
    let rows = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(rows.num_rows(), 4);

    // The new files are not written again, also not by a compactor that
    // starts later with the same time.
    assert_eq!(compact(&rewriting).await, 0);
    assert_eq!(compact(&service(Some(seconds(2_000)))).await, 0);
}

/// Old versions left compacted files that overlap, and the file with the older
/// rows can be the one that was compacted later. The later write wins, in a
/// query and in the file that the repair writes.
async fn the_later_write_wins_also_when_the_older_rows_were_compacted_later() {
    let TestEnv {
        object_store,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();

    // The first write of the key 130 has the value 1, the second the value 2.
    let mut versions = Vec::new();
    for lp in [
        format!("{TABLE} a=1i 120\n{TABLE} a=1i 130"),
        format!("{TABLE} a=2i 130\n{TABLE} a=2i 140"),
    ] {
        write_and_snapshot(&write_buffer, &lp).await;
        let table_id = catalog
            .db_schema(DB)
            .unwrap()
            .table_definition(TABLE)
            .unwrap()
            .table_id;
        let persisted = write_buffer.persisted_files();
        let gen1 = persisted.get_files(db_id, table_id);
        assert_eq!(gen1.len(), 1);
        let rows = read_table(&write_buffer, &catalog, &executor).await;
        persisted.remove_persisted_files(&db_id, &table_id, &gen1);
        versions.push((table_id, gen1, rows));
    }
    let table_id = versions[0].0;
    let persisted = write_buffer.persisted_files();

    // The second write is compacted first, so its file has the lower id.
    let mut compactions = Vec::new();
    for (written_at, (_, gen1, rows)) in [(1_000, &versions[1]), (1_001, &versions[0])] {
        let mut bytes = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut bytes, rows.schema(), None).unwrap();
        writer.write(rows).unwrap();
        writer.close().unwrap();
        let compaction_id =
            uuid::Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, written_at, 0));
        let path = format!(
            "{}/dbs/{DB}-{}/{TABLE}-{}/gen2/1970-01-01/00-00/{compaction_id}.parquet",
            persister.node_identifier_prefix(),
            db_id.get(),
            table_id.get(),
        );
        let file = influxdb3_write::ParquetFile {
            id: influxdb3_id::ParquetFileId::new(),
            path: path.as_str().into(),
            size_bytes: bytes.len() as u64,
            row_count: rows.num_rows() as u64,
            chunk_time: 0,
            min_time: gen1[0].min_time,
            max_time: gen1[0].max_time,
        };
        object_store
            .put(&object_store::path::Path::from(path), bytes.into())
            .await
            .unwrap();
        persisted.add_persisted_file(&db_id, &table_id, &file);
        compactions.push((file, gen1.clone()));
    }

    // The ids alone give the older value.
    let rows = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(a_at(&rows, 130), Some(1));
    for (file, inputs) in &compactions {
        persisted.trace_compaction(std::slice::from_ref(file), inputs);
    }
    let rows = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(a_at(&rows, 130), Some(2));

    let mut config = merge_config(Duration::ZERO);
    config.rewrite_compacted_before = Some(iox_time::Time::from_timestamp_nanos(2_000_000_000_000));
    let repair = CompactionService::new(
        config,
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        Arc::new(MockProvider::new(iox_time::Time::from_timestamp_nanos(
            3_000_000_000_000,
        ))) as Arc<dyn iox_time::TimeProvider>,
        ShutdownManager::new_testing().register("test"),
        Arc::clone(&metric_registry),
    );
    assert_eq!(compact(&repair).await, 1);
    assert_eq!(persisted.get_files(db_id, table_id).len(), 1);
    let rows = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(rows.num_rows(), 3);
    assert_eq!(a_at(&rows, 120), Some(1));
    assert_eq!(a_at(&rows, 130), Some(2));
    assert_eq!(a_at(&rows, 140), Some(2));
}

/// Two jobs run at the same time: a long job that starts first and a short job
/// that publishes first. A querier applies the manifests with an id above the
/// last id it applied. Thus the manifest that is published later must have the
/// higher id; if not, a querier that reads between the two never applies it.
async fn manifests_of_jobs_that_run_together_have_ids_in_the_order_of_publication() {
    let TestEnv {
        object_store,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;

    let mut gen_durations = HashMap::new();
    gen_durations.insert(1, Duration::from_nanos(1));
    gen_durations.insert(2, Duration::from_nanos(100));
    gen_durations.insert(3, Duration::from_nanos(100_000));
    let compaction_service = CompactionService::new(
        CompactionConfig {
            enabled: true,
            interval: Duration::from_secs(1),
            max_files_per_run: 100,
            min_files_for_compaction: 2,
            max_concurrent_compactions: 4,
            generation_durations: gen_durations,
            delete_grace: Duration::ZERO,
            keep_generations_trailing_window: Duration::ZERO,
            cold_gc_enabled: false,
            cold_gc_max_deletes_per_run: 5000,
            consumer_convergence: None,
            checkpoint_every_n_cycles: 0,
            claim_ttl: Duration::from_secs(60),
            gen1_open_chunk_grace: None,
            merge_overlaps_after: None,
            rewrite_compacted_before: None,
        },
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        compaction_clock(),
        ShutdownManager::new_testing().register("test"),
        Arc::clone(&metric_registry),
    );

    // 40 files in the gen2 window [0, 100), 2 files in the window [100, 200),
    // and one row in a later window.
    for ts in (10..50).chain([110, 120, 250]) {
        write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i {ts}")).await;
    }
    let mut jobs = compaction_service.identify_compaction_jobs().await.unwrap();
    assert_eq!(jobs.len(), 2);
    let short = jobs.pop().unwrap();
    let long = jobs.pop().unwrap();
    assert_eq!((long.files.len(), short.files.len()), (40, 2));
    let (long, short) = tokio::join!(
        compaction_service.execute_compaction_job(long),
        compaction_service.execute_compaction_job(short),
    );
    long.unwrap();
    short.unwrap();

    let dir = CompactionInfoFilePath::dir(persister.node_identifier_prefix());
    let mut list = object_store.list(Some(dir.as_ref()));
    let mut manifests = Vec::new();
    while let Some(item) = list.next().await {
        let meta = item.unwrap();
        manifests.push((meta.last_modified, meta.location.to_string()));
    }
    assert_eq!(manifests.len(), 2);
    manifests.sort();
    assert!(
        manifests[0].1 < manifests[1].1,
        "the manifest that was published later has the lower id: {manifests:?}"
    );
}

/// The cold GC deletes the files that compaction replaced: gen1 files and
/// compacted files. A replaced file stays for the trailing window, also when
/// the compactor starts again in that time. This compactor has no shared
/// inventory, like a node in mode `all`.
async fn the_cold_gc_deletes_replaced_files_after_the_window() {
    let TestEnv {
        object_store,
        catalog,
        persister,
        executor,
        write_buffer,
        ..
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();

    let window = Duration::from_secs(3);
    // The cold GC compares the time of the objects in the store with its
    // clock, so this compactor has the clock of the system. All windows of
    // the rows are then over.
    let new_service = || {
        CompactionService::new(
            CompactionConfig {
                cold_gc_enabled: true,
                keep_generations_trailing_window: window,
                ..merge_config(Duration::ZERO)
            },
            Arc::clone(&catalog),
            Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
            Arc::clone(&persister),
            Arc::clone(&executor),
            Arc::clone(&object_store),
            Arc::new(iox_time::SystemProvider::new()) as Arc<dyn iox_time::TimeProvider>,
            ShutdownManager::new_testing().register("test"),
            Arc::new(Registry::new()),
        )
    };
    let compaction_service = new_service();
    let files = || {
        let table_id = catalog
            .db_schema(DB)
            .unwrap()
            .table_definition(TABLE)
            .unwrap()
            .table_id;
        let mut files = write_buffer.persisted_files().get_files(db_id, table_id);
        files.sort_by_key(|f| f.min_time);
        files
    };
    let exists = |path: String| {
        let object_store = Arc::clone(&object_store);
        async move {
            object_store
                .head(&object_store::path::Path::from(path))
                .await
                .is_ok()
        }
    };

    // Two gen2 files, for the windows [0, 100) and [100, 200). Their four gen1
    // inputs are replaced.
    for ts in [20, 40, 130, 160, 350] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} a=1i {ts}")).await;
    }
    let mut replaced: Vec<String> = files()
        .iter()
        .filter(|f| f.max_time <= 160)
        .map(|f| f.path.to_string())
        .collect();
    assert_eq!(replaced.len(), 4);
    assert_eq!(compact(&compaction_service).await, 2);
    assert_eq!(files().len(), 3);

    // A late file overlaps the second gen2 file: a merge job replaces both.
    let second_gen2 = files()[1].path.to_string();
    assert!(second_gen2.contains("/gen2/"));
    write_and_snapshot(
        &write_buffer,
        &format!("{TABLE} a=2i 160\n{TABLE} a=2i 240"),
    )
    .await;
    replaced.extend(
        files()
            .iter()
            .filter(|f| f.min_time == 160)
            .map(|f| f.path.to_string()),
    );
    replaced.push(second_gen2.clone());
    assert_eq!(replaced.len(), 6);
    assert_eq!(compact(&compaction_service).await, 1);
    assert!(files().iter().all(|f| f.path.as_ref() != second_gen2));

    // The jobs do not delete their inputs; that is the work of the cold GC.
    // Inside the window it deletes nothing.
    assert_eq!(compaction_service.cold_gc_sweep().await, 0);
    for path in &replaced {
        assert!(
            exists(path.clone()).await,
            "deleted inside the window: {path}"
        );
    }

    // A compactor that starts inside the window deletes nothing too.
    drop(compaction_service);
    let compaction_service = new_service();
    assert_eq!(compaction_service.cold_gc_sweep().await, 0);
    assert!(exists(second_gen2.clone()).await);

    // After the window: the five gen1 files and the gen2 file are deleted.
    tokio::time::sleep(window + Duration::from_millis(500)).await;
    assert_eq!(compaction_service.cold_gc_sweep().await, 6);
    for path in &replaced {
        assert!(!exists(path.clone()).await, "not deleted: {path}");
    }
    for file in files() {
        assert!(
            exists(file.path.to_string()).await,
            "a live file is deleted: {}",
            file.path
        );
    }
    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 6);
    assert_eq!(a_at(&batch, 160), Some(2));

    // Nothing is left to delete, and the cursor for the manifests is written.
    assert_eq!(compaction_service.cold_gc_sweep().await, 0);
    assert!(
        exists(format!(
            "{}/cold-gc/replaced-cursor",
            persister.node_identifier_prefix()
        ))
        .await
    );
}

/// The compactor writes the tombstones of replaced gen1 files into the
/// inventory checkpoint, for nodes that start from it. A tombstone carries the
/// WAL file number from the name of its file, and it is of no use when the
/// checkpoint covers that WAL file. The compactor compared it with the
/// snapshot number of the writer, which is much lower than the WAL file
/// number, so every tombstone stayed: a checkpoint of prod had 1.9 million of
/// them after six months.
async fn the_inventory_checkpoint_has_only_tombstones_above_the_wal_file_mark() {
    use influxdb3_write::inventory_poller::InventoryWatermarks;
    use influxdb3_write::shared_inventory::SharedInventory;

    let TestEnv {
        object_store,
        catalog,
        persister,
        executor,
        write_buffer,
        ..
    } = setup().await;
    let inventory = SharedInventory::new(Arc::clone(&object_store));

    // Two tombstones of the writer w1, for the WAL files 1800 and 2500.
    let below = "w1/dbs/1/0/2026-01-10/09-00/0000001800.parquet".to_string();
    let above = "w1/dbs/1/0/2026-01-10/09-00/0000002500.parquet".to_string();
    write_buffer
        .persisted_files()
        .seed_tombstones(vec![(below, 1800), (above.clone(), 2500)], vec![]);

    // The compactor has applied the snapshots of w1 up to number 3; that
    // snapshot covers the WAL files up to 2000.
    let node = "w1".to_string();
    let watermarks = InventoryWatermarks::shared(
        HashMap::from([(node.clone(), 3)]),
        HashMap::from([(node.clone(), 2000)]),
        None,
    );
    let service = CompactionService::new(
        merge_config(Duration::ZERO),
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        compaction_clock(),
        ShutdownManager::new_testing().register("test"),
        Arc::new(Registry::new()),
    )
    .with_shared_inventory(inventory.clone())
    .with_inventory_watermarks(watermarks);

    service.write_inventory_checkpoint().await.unwrap();

    let checkpoint = inventory.load_latest_checkpoint().await.unwrap().unwrap();
    assert_eq!(checkpoint.wal_high_water.get(&node), Some(&3));
    assert_eq!(checkpoint.wal_file_high_water.get(&node), Some(&2000));
    // The tombstone for WAL file 1800 is gone. The one for 2500 stays: a
    // snapshot above the checkpoint can still list its file.
    assert_eq!(checkpoint.tombstones, vec![(above, 2500)]);
    // The files of the node are in the checkpoint.
    let files: usize = checkpoint
        .merged_snapshot
        .databases
        .iter()
        .flat_map(|(_, db)| db.tables.iter())
        .map(|(_, files)| files.len())
        .sum();
    assert!(files > 0);
}
