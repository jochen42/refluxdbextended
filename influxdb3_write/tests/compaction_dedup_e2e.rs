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
use influxdb3_cache::distinct_cache::DistinctCacheProvider;
use influxdb3_cache::last_cache::LastCacheProvider;
use influxdb3_catalog::catalog::Catalog;
use influxdb3_shutdown::ShutdownManager;
use influxdb3_types::DatabaseName;
use influxdb3_wal::WalConfig;
use influxdb3_write::compaction::{CompactionConfig, CompactionService};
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
    time_provider: Arc<dyn iox_time::TimeProvider>,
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
        time_provider,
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
        time_provider,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();

    let mut gen_durations = HashMap::new();
    gen_durations.insert(1, Duration::from_nanos(1));
    gen_durations.insert(2, Duration::from_nanos(1));
    gen_durations.insert(3, Duration::from_nanos(1));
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
        },
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        Arc::clone(&time_provider),
        ShutdownManager::new_testing().register("test"),
        Arc::clone(&metric_registry),
    );

    // Step 1: five keys with field a, each in its own gen1 file. All are in the
    // gen1 chunk that starts at 0.
    for ts in [10, 20, 30, 40, 50] {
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
    assert!(files.len() >= 2, "expected gen1 files, got {}", files.len());
    assert!(files.iter().all(|f| f.chunk_time == 0));

    // Step 2: gen1 -> gen2. The output starts at t=10, so its chunk time is 10,
    // not 0.
    assert_eq!(compact(&compaction_service).await, 1);
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(files.len(), 1, "one gen2 file");
    assert!(files[0].path.contains("/gen2/"));
    assert_ne!(files[0].chunk_time, 0);

    // Step 3: field b for four of the five keys, in new gen1 files (chunk time 0).
    for ts in [20, 30, 40, 50] {
        write_and_snapshot(&write_buffer, &format!("{TABLE} b=2i {ts}")).await;
    }
    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(
        batch.num_rows(),
        5,
        "gen2 file and later gen1 files: one row per key"
    );
    assert_eq!(values_in(&batch, "a"), 5);
    assert_eq!(values_in(&batch, "b"), 4);

    // Step 4: field c for one key, left in the buffer.
    write_no_snapshot(&write_buffer, &format!("{TABLE} c=3i 30")).await;
    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 5, "buffer and parquet: one row per key");
    assert_eq!(values_in(&batch, "c"), 1);

    // Step 5: compact until nothing is left to do. The later gen1 files become
    // a second gen2 file with a different chunk time, then the two gen2 files
    // become one gen3 file.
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
    let rows_in_files: u64 = files.iter().map(|f| f.row_count).sum();
    assert_eq!(
        rows_in_files, 5,
        "compaction merged the rows of each key; files: {files:?}"
    );

    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 5, "after compaction: one row per key");
    assert_eq!(values_in(&batch, "a"), 5);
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
        time_provider,
        catalog,
        persister,
        metric_registry,
        executor,
        write_buffer,
    } = setup().await;
    let db_id = catalog.db_name_to_id(DB).unwrap();

    let mut gen_durations = HashMap::new();
    gen_durations.insert(1, Duration::from_nanos(1));
    gen_durations.insert(2, Duration::from_nanos(1));
    gen_durations.insert(3, Duration::from_nanos(1));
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
        },
        Arc::clone(&catalog),
        Arc::clone(&write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&persister),
        Arc::clone(&executor),
        Arc::clone(&object_store),
        Arc::clone(&time_provider),
        ShutdownManager::new_testing().register("test"),
        Arc::clone(&metric_registry),
    );

    // First values for the keys 20 to 50, compacted to one gen2 file that
    // starts at 20.
    for ts in [20, 30, 40, 50] {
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
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].min_time, 20);

    // A new key at 10 and a new value for the key 30, in later gen1 files.
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=9i 10")).await;
    write_and_snapshot(&write_buffer, &format!("{TABLE} a=2i 30")).await;

    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 5);
    assert_eq!(a_at(&batch, 30), Some(2), "query: the later write wins");

    // The two gen1 files become a gen2 file that starts at 10, before the
    // first gen2 file. Then the two gen2 files become one gen3 file.
    let mut rounds = 0;
    while compact(&compaction_service).await > 0 {
        rounds += 1;
        assert!(rounds < 10, "compaction does not settle");
    }
    let files = write_buffer.persisted_files().get_files(db_id, table_id);
    assert_eq!(files.len(), 1, "one file after the compactions: {files:?}");
    assert_eq!(files[0].row_count, 5);

    let batch = read_table(&write_buffer, &catalog, &executor).await;
    assert_eq!(batch.num_rows(), 5);
    assert_eq!(
        a_at(&batch, 30),
        Some(2),
        "after compaction: the later write wins"
    );
}
