//! End-to-end tests for the publication of compaction manifests and for the
//! deletion of the files that compaction replaced.

use async_trait::async_trait;
use bytes::Bytes;
use data_types::NamespaceName;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use influxdb3_cache::distinct_cache::DistinctCacheProvider;
use influxdb3_cache::last_cache::LastCacheProvider;
use influxdb3_catalog::catalog::Catalog;
use influxdb3_shutdown::ShutdownManager;
use influxdb3_wal::WalConfig;
use influxdb3_write::compaction::{CompactionConfig, CompactionService};
use influxdb3_write::paths::CompactionInfoFilePath;
use influxdb3_write::persister::Persister;
use influxdb3_write::write_buffer::{WriteBufferImpl, WriteBufferImplArgs};
use influxdb3_write::{Bufferer, ParquetFile, Precision, WriteBuffer};
use iox_query::exec::Executor;
use iox_time::MockProvider;
use metric::Registry;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

const DB: &str = "testdb";

struct TestEnv {
    object_store: Arc<dyn ObjectStore>,
    catalog: Arc<Catalog>,
    persister: Arc<Persister>,
    executor: Arc<Executor>,
    write_buffer: Arc<WriteBufferImpl>,
}

/// An object store that holds back the writes to some paths until the test
/// opens the gate.
#[derive(Debug)]
struct GatedStore {
    inner: Arc<dyn ObjectStore>,
    /// A write to a path that contains all of these parts waits at the gate.
    held: Vec<&'static str>,
    /// One permit for each write that came to the gate.
    reached: Semaphore,
    gate: Semaphore,
}

impl GatedStore {
    fn new(held: Vec<&'static str>) -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            held,
            reached: Semaphore::new(0),
            gate: Semaphore::new(0),
        }
    }

    async fn pass(&self, location: &ObjPath) {
        if !self.held.is_empty()
            && self
                .held
                .iter()
                .all(|part| location.as_ref().contains(part))
        {
            self.reached.add_permits(1);
            let _permit = self.gate.acquire().await.unwrap();
        }
    }
}

impl std::fmt::Display for GatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GatedStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for GatedStore {
    async fn put(&self, location: &ObjPath, bytes: PutPayload) -> object_store::Result<PutResult> {
        self.pass(location).await;
        self.inner.put(location, bytes).await
    }

    async fn put_opts(
        &self,
        location: &ObjPath,
        bytes: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.pass(location).await;
        self.inner.put_opts(location, bytes, opts).await
    }

    async fn put_multipart(
        &self,
        location: &ObjPath,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.pass(location).await;
        self.inner.put_multipart(location).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.pass(location).await;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get(&self, location: &ObjPath) -> object_store::Result<GetResult> {
        self.inner.get(location).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_range(
        &self,
        location: &ObjPath,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        self.inner.get_range(location, range).await
    }

    async fn get_ranges(
        &self,
        location: &ObjPath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    async fn head(&self, location: &ObjPath) -> object_store::Result<ObjectMeta> {
        self.inner.head(location).await
    }

    async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn delete_stream<'a>(
        &'a self,
        locations: BoxStream<'a, object_store::Result<ObjPath>>,
    ) -> BoxStream<'a, object_store::Result<ObjPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjPath>,
        offset: &ObjPath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn rename(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.rename(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }

    async fn rename_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
        self.inner.rename_if_not_exists(from, to).await
    }
}

async fn setup() -> TestEnv {
    setup_with(Arc::new(InMemory::new())).await
}

async fn setup_with(object_store: Arc<dyn ObjectStore>) -> TestEnv {
    let time_provider: Arc<dyn iox_time::TimeProvider> =
        Arc::new(MockProvider::new(iox_time::Time::from_timestamp_nanos(0)));
    let catalog = Arc::new(
        Catalog::new(
            "test-host",
            Arc::clone(&object_store),
            Arc::clone(&time_provider),
            Default::default(),
        )
        .await
        .unwrap(),
    );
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
    let write_buffer = WriteBufferImpl::new(WriteBufferImplArgs {
        persister: Arc::clone(&persister),
        catalog: Arc::clone(&catalog),
        last_cache,
        distinct_cache,
        time_provider: Arc::clone(&time_provider),
        executor: Arc::new(Executor::new_testing()),
        wal_config: WalConfig::test_config(),
        parquet_cache: None,
        metric_registry: Arc::new(Registry::default()),
        snapshotted_wal_files_to_keep: 10,
        query_file_limit: None,
        n_snapshots_to_load_on_start: std::num::NonZeroU64::new(1).unwrap(),
        shutdown: ShutdownManager::new_testing().register(),
        wal_replay_concurrency_limit: 1,
        parquet_snapshot_concurrency_limit: std::num::NonZeroUsize::new(1).unwrap(),
        shared_inventory: None,
    })
    .await
    .unwrap();
    catalog.create_database(DB).await.unwrap();

    // The compactor reads parquet through DataFusion, which resolves
    // iox://influxdb3/ via the executor runtime's object store registry.
    let executor = Arc::new(Executor::new_testing());
    {
        let ctx = executor.new_context();
        let runtime_env = ctx.inner().runtime_env();
        datafusion_util::config::register_iox_object_store(
            runtime_env,
            "influxdb3",
            Arc::clone(&object_store),
        );
    }
    TestEnv {
        object_store,
        catalog,
        persister,
        executor,
        write_buffer,
    }
}

/// Write the lines and wait until they are in a parquet file.
async fn write_and_snapshot(write_buffer: &Arc<WriteBufferImpl>, lp: &str) {
    write_buffer
        .write_lp(
            NamespaceName::new(DB).unwrap(),
            lp,
            iox_time::Time::from_timestamp_nanos(0),
            false,
            Precision::Nanosecond,
            false,
        )
        .await
        .unwrap();
    if let Some((snapshot_done, _details, permit)) = write_buffer.wal().force_flush_buffer().await {
        snapshot_done.await.expect("snapshot did not complete");
        drop(permit);
    }
}

/// gen1, gen2 and gen3 with a duration of 1 ns: files of a generation go up
/// as soon as there are two of them.
fn config() -> CompactionConfig {
    let mut gen_durations = HashMap::new();
    gen_durations.insert(1, Duration::from_nanos(1));
    gen_durations.insert(2, Duration::from_nanos(1));
    gen_durations.insert(3, Duration::from_nanos(1));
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
    }
}

fn service(
    env: &TestEnv,
    config: CompactionConfig,
    clock: Arc<dyn iox_time::TimeProvider>,
) -> CompactionService {
    CompactionService::new(
        config,
        Arc::clone(&env.catalog),
        Arc::clone(&env.write_buffer) as Arc<dyn WriteBuffer>,
        Arc::clone(&env.persister),
        Arc::clone(&env.executor),
        Arc::clone(&env.object_store),
        clock,
        ShutdownManager::new_testing().register(),
        Arc::new(Registry::default()),
    )
}

fn files(env: &TestEnv, table: &str) -> Vec<ParquetFile> {
    let db_id = env.catalog.db_name_to_id(DB).unwrap();
    let table_id = env
        .catalog
        .db_schema(DB)
        .unwrap()
        .table_definition(table)
        .unwrap()
        .table_id;
    env.write_buffer
        .persisted_files()
        .get_files(db_id, table_id)
}

async fn exists(env: &TestEnv, path: &str) -> bool {
    env.object_store.head(&ObjPath::from(path)).await.is_ok()
}

/// The cases run in one test, one after the other: `Executor::new_testing`
/// shares one executor in the process, and that executor does its IO on the
/// runtime of the test that made it.
#[tokio::test]
async fn manifests_and_replaced_files() {
    manifests_of_jobs_that_run_together_have_ids_in_the_order_of_publication().await;
    the_cold_gc_deletes_replaced_files_after_the_window().await;
}

/// Two jobs run at the same time. The output file of the first job is made,
/// with its name, but the write to the store is held back. The second job
/// starts after that, runs to its end and publishes its manifest. Then the
/// first job publishes. A querier applies the manifests with an id above the
/// last id it applied. Thus the manifest that is published later must have the
/// higher id; if not, a querier that reads between the two never applies it.
async fn manifests_of_jobs_that_run_together_have_ids_in_the_order_of_publication() {
    // Hold back the gen2 file of the table `first`.
    let store = Arc::new(GatedStore::new(vec!["/first-", "/gen2/"]));
    let env = setup_with(Arc::clone(&store) as Arc<dyn ObjectStore>).await;
    let clock: Arc<dyn iox_time::TimeProvider> =
        Arc::new(MockProvider::new(iox_time::Time::from_timestamp_nanos(0)));
    let compaction_service = service(&env, config(), clock);

    for table in ["first", "second"] {
        for ts in [10, 20, 30] {
            write_and_snapshot(&env.write_buffer, &format!("{table} a=1i {ts}")).await;
        }
    }
    let mut jobs = compaction_service.identify_compaction_jobs().await.unwrap();
    assert_eq!(jobs.len(), 2);
    jobs.sort_by(|a, b| a.table_name.cmp(&b.table_name));
    let second = jobs.pop().unwrap();
    let first = jobs.pop().unwrap();
    assert_eq!(
        (first.table_name.as_ref(), second.table_name.as_ref()),
        ("first", "second")
    );

    let first_job = compaction_service.execute_compaction_job(first);
    let second_job = async {
        // Wait until the first job writes its file.
        store.reached.acquire().await.unwrap().forget();
        let result = compaction_service.execute_compaction_job(second).await;
        store.gate.add_permits(100);
        result
    };
    let (first, second) = tokio::join!(first_job, second_job);
    first.unwrap();
    second.unwrap();

    let dir = CompactionInfoFilePath::dir(env.persister.node_identifier_prefix());
    let mut list = env.object_store.list(Some(dir.as_ref()));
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
    let env = setup().await;
    let window = Duration::from_secs(3);
    // The cold GC compares the time of the objects in the store with its
    // clock, so this compactor has the clock of the system.
    let new_service = || {
        service(
            &env,
            CompactionConfig {
                cold_gc_enabled: true,
                keep_generations_trailing_window: window,
                ..config()
            },
            Arc::new(iox_time::SystemProvider::new()),
        )
    };
    let compaction_service = new_service();
    let compact = || async {
        let jobs = compaction_service.identify_compaction_jobs().await.unwrap();
        let n = jobs.len();
        for job in jobs {
            compaction_service
                .execute_compaction_job(job)
                .await
                .unwrap();
        }
        n
    };
    let table = "t";

    // Two rounds of three gen1 files: each round becomes one gen2 file.
    let mut replaced: Vec<String> = Vec::new();
    for round in [10, 110] {
        for ts in [round, round + 10, round + 20] {
            write_and_snapshot(&env.write_buffer, &format!("{table} a=1i {ts}")).await;
        }
        let gen1: Vec<String> = files(&env, table)
            .iter()
            .filter(|f| !f.path.contains("/gen"))
            .map(|f| f.path.to_string())
            .collect();
        assert_eq!(gen1.len(), 3);
        replaced.extend(gen1);
        assert_eq!(compact().await, 1);
        assert_eq!(files(&env, table).len(), round / 100 + 1);
    }
    // The two gen2 files become one gen3 file.
    let gen2: Vec<String> = files(&env, table)
        .iter()
        .map(|f| f.path.to_string())
        .collect();
    assert_eq!(gen2.len(), 2);
    assert!(gen2.iter().all(|p| p.contains("/gen2/")));
    assert_eq!(compact().await, 1);
    let live = files(&env, table);
    assert_eq!(live.len(), 1);
    assert!(live[0].path.contains("/gen3/"));
    assert_eq!(live[0].row_count, 6);
    replaced.extend(gen2.clone());
    assert_eq!(replaced.len(), 8);

    // The jobs do not delete their inputs; that is the work of the cold GC.
    // Inside the window it deletes nothing.
    assert_eq!(compaction_service.cold_gc_sweep().await, 0);
    for path in &replaced {
        assert!(
            exists(&env, path).await,
            "deleted inside the window: {path}"
        );
    }

    // A compactor that starts inside the window deletes nothing too.
    let compaction_service = new_service();
    assert_eq!(compaction_service.cold_gc_sweep().await, 0);
    for path in &gen2 {
        assert!(exists(&env, path).await);
    }

    // After the window: the six gen1 files and the two gen2 files are deleted.
    tokio::time::sleep(window + Duration::from_millis(500)).await;
    assert_eq!(compaction_service.cold_gc_sweep().await, 8);
    for path in &replaced {
        assert!(!exists(&env, path).await, "not deleted: {path}");
    }
    let live = files(&env, table);
    assert_eq!(live.len(), 1);
    assert!(
        exists(&env, live[0].path.as_ref()).await,
        "the live file is deleted"
    );

    // Nothing is left to delete, and the cursor for the manifests is written.
    assert_eq!(compaction_service.cold_gc_sweep().await, 0);
    assert!(
        exists(
            &env,
            &format!(
                "{}/cold-gc/compacted-cursor",
                env.persister.node_identifier_prefix()
            )
        )
        .await
    );
}
