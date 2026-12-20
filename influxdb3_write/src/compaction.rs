use crate::leases::Lease;
use crate::persister::Persister;
use crate::shared_inventory::SharedInventory;
use crate::write_buffer::persisted_files::PersistedFiles;
use crate::{DatabaseTables, ParquetFile, ParquetFileId, PersistedSnapshot, WriteBuffer};
use bytes::Bytes;
use futures_util::StreamExt;
use object_store::{PutMode, PutOptions};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use datafusion_util::stream_from_batches;
use influxdb3_catalog::catalog::Catalog;
use influxdb3_id::{DbId, SerdeVecMap, TableId};
use influxdb3_wal::{SnapshotSequenceNumber, WalFileSequenceNumber};
use iox_query::exec::Executor;
use iox_query::frontend::reorg::ReorgPlanner;
use object_store::ObjectStore;
use object_store::path::Path as ObjPath;
use observability_deps::tracing::{debug, error, info, warn};
use schema::Schema;
use schema::sort::SortKey;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use uuid::Uuid;

/// Configuration for the compaction service
#[derive(Debug, Clone)]
pub struct CompactionConfig {
    /// Whether compaction is enabled
    pub enabled: bool,
    /// Interval between compaction runs
    pub interval: Duration,
    /// Maximum number of files to compact in a single run
    pub max_files_per_run: usize,
    /// Minimum number of files required before triggering compaction
    pub min_files_for_compaction: usize,
    /// Maximum number of compaction jobs (distinct claim groups / tables) the
    /// leader runs concurrently per cycle. Higher drains a gen1 backlog faster
    /// but uses more CPU/RAM. Jobs within one claim group still run sequentially.
    pub max_concurrent_compactions: usize,
    /// Generation durations for each level
    pub generation_durations: HashMap<u8, Duration>,
    /// Small backstop wait after publishing a compaction manifest before
    /// deleting the original gen{n-1} files: covers in-flight queries that
    /// resolved the old paths *before* the manifest landed. With
    /// `consumer_convergence` set this need only exceed the longest query
    /// duration (not the querier convergence time — the gate handles that).
    pub delete_grace: Duration,
    /// Keep superseded gen{N-1} objects for at least this long after the
    /// compaction publishes before physically deleting them — sized to outlast
    /// the querier WAL re-fold window so a re-listed gen1 still resolves (no
    /// silent-empty / 404). Gated on wall-clock since compaction, not data time.
    /// `Duration::ZERO` (default) keeps the prior eager-delete behavior.
    pub keep_generations_trailing_window: Duration,
    /// Enable the cold-GC sweep (durable cleanup of superseded gen1 objects that
    /// leaked past the in-task cold-gate). `false` (default) disables it.
    pub cold_gc_enabled: bool,
    /// Upper bound on objects cold-GC deletes per sweep.
    pub cold_gc_max_deletes_per_run: usize,
    /// When set, gate deletion of superseded files on every live querier having
    /// folded this compaction (via consumer heartbeats) — not just the fixed
    /// `delete_grace`. This is what makes deletion safe under heavy churn
    /// (backfill) where queriers lag past any fixed grace. `None` keeps the
    /// legacy grace-only behavior.
    pub consumer_convergence: Option<ConvergenceConfig>,
    /// Write a materialized inventory checkpoint after this many compaction
    /// cycles. Loaders use the latest checkpoint to bound startup cost as the
    /// number of WAL snapshots + compaction manifests grows. `0` disables.
    pub checkpoint_every_n_cycles: u32,
    /// How long a per-table compaction claim is considered fresh. A stale
    /// claim left by a crashed compactor older than this can be taken over.
    /// Should exceed the longest expected single-job compaction time.
    pub claim_ttl: Duration,
}

/// Tuning for convergence-gated deletion.
#[derive(Debug, Clone, Copy)]
pub struct ConvergenceConfig {
    /// A querier whose heartbeat is older than this is treated as dead and
    /// ignored, so it can't block GC forever.
    pub staleness_ttl: Duration,
    /// Give up waiting for convergence after this and delete anyway (a backstop
    /// against a wedged-but-fresh consumer). Should be generous.
    pub max_wait: Duration,
    /// How often to re-check consumer convergence while waiting.
    pub poll_interval: Duration,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval: Duration::from_secs(3600), // 1 hour
            max_files_per_run: 100,
            min_files_for_compaction: 10,
            max_concurrent_compactions: 4,
            generation_durations: HashMap::new(),
            delete_grace: Duration::from_secs(600), // 10 minutes
            keep_generations_trailing_window: Duration::ZERO,
            cold_gc_enabled: false,
            cold_gc_max_deletes_per_run: 5000,
            consumer_convergence: None,
            checkpoint_every_n_cycles: 10,
            claim_ttl: Duration::from_secs(30 * 60), // 30 minutes
        }
    }
}

/// Represents a compaction job that needs to be executed
#[derive(Debug, Clone)]
pub struct CompactionJob {
    pub database_id: DbId,
    pub database_name: Arc<str>,
    pub table_id: TableId,
    pub table_name: Arc<str>,
    pub source_generation: u8,
    pub target_generation: u8,
    pub files: Vec<ParquetFile>,
    pub schema: Schema,
    pub sort_key: SortKey,
}

/// Result of a compaction operation
#[derive(Debug)]
pub struct CompactionResult {
    pub compacted_files: Vec<ParquetFile>,
    pub deleted_files: Vec<ParquetFile>,
    pub total_size_reduction: u64,
    pub total_rows_compacted: u64,
}

/// Prometheus metrics for the compaction service. All attributes are
/// bounded (`result`, `direction`, `kind`) — no per-db/per-table labels.
#[derive(Debug)]
struct CompactionMetrics {
    cycles: metric::Metric<metric::U64Counter>,
    cycle_duration: metric::DurationHistogram,
    jobs: metric::Metric<metric::U64Counter>,
    job_duration: metric::DurationHistogram,
    bytes: metric::Metric<metric::U64Counter>,
    files: metric::Metric<metric::U64Counter>,
    rows: metric::U64Counter,
    claims: metric::Metric<metric::U64Counter>,
    checkpoint_writes: metric::Metric<metric::U64Counter>,
    input_deletes: metric::Metric<metric::U64Counter>,
    /// Superseded gen{N-1} files currently held by the cold-gate (kept past
    /// their compaction, awaiting `keep_generations_trailing_window` before
    /// deletion). The retained-overhang gauges: watch these to size the window
    /// against storage. Zero when the cold-gate is disabled (`0s`).
    cold_retained_files: metric::U64Gauge,
    cold_retained_bytes: metric::U64Gauge,
    /// Cold-GC sweep deletions of leaked superseded gen1 objects, by result.
    cold_gc_deletes: metric::Metric<metric::U64Counter>,
}

impl CompactionMetrics {
    fn new(registry: &metric::Registry) -> Self {
        Self {
            cycles: registry.register_metric::<metric::U64Counter>(
                "influxdb3_compaction_cycles",
                "compaction cycles by result",
            ),
            cycle_duration: registry
                .register_metric::<metric::DurationHistogram>(
                    "influxdb3_compaction_cycle_duration",
                    "wall-clock duration of compaction cycles",
                )
                .recorder(&[]),
            jobs: registry.register_metric::<metric::U64Counter>(
                "influxdb3_compaction_jobs",
                "compaction jobs by result",
            ),
            job_duration: registry
                .register_metric::<metric::DurationHistogram>(
                    "influxdb3_compaction_job_duration",
                    "wall-clock duration of individual compaction jobs",
                )
                .recorder(&[]),
            bytes: registry.register_metric::<metric::U64Counter>(
                "influxdb3_compaction_bytes",
                "bytes read from inputs and written to outputs by compaction jobs",
            ),
            files: registry.register_metric::<metric::U64Counter>(
                "influxdb3_compaction_files",
                "parquet files consumed and produced by compaction jobs",
            ),
            rows: registry
                .register_metric::<metric::U64Counter>(
                    "influxdb3_compaction_rows",
                    "rows written to compacted output files",
                )
                .recorder(&[]),
            claims: registry.register_metric::<metric::U64Counter>(
                "influxdb3_compaction_claims",
                "per-table compaction claim attempts by result",
            ),
            checkpoint_writes: registry.register_metric::<metric::U64Counter>(
                "influxdb3_compaction_checkpoint_writes",
                "inventory checkpoint writes by result",
            ),
            input_deletes: registry.register_metric::<metric::U64Counter>(
                "influxdb3_compaction_input_deletes",
                "post-grace deletions of compaction input objects by result",
            ),
            cold_retained_files: registry
                .register_metric::<metric::U64Gauge>(
                    "influxdb3_compaction_cold_retained_files",
                    "superseded gen{N-1} input files currently retained by the cold-gate, \
                     awaiting the keep-generations trailing window before deletion",
                )
                .recorder(&[]),
            cold_retained_bytes: registry
                .register_metric::<metric::U64Gauge>(
                    "influxdb3_compaction_cold_retained_bytes",
                    "bytes of superseded gen{N-1} input files currently retained by the \
                     cold-gate, awaiting deletion",
                )
                .recorder(&[]),
            cold_gc_deletes: registry.register_metric::<metric::U64Counter>(
                "influxdb3_compaction_cold_gc_deletes",
                "cold-GC sweep deletions of leaked superseded gen1 objects, by result",
            ),
        }
    }

    fn record_jobs(&self, result: &'static str, count: u64) {
        if count > 0 {
            self.jobs.recorder(&[("result", result)]).inc(count);
        }
    }

    fn record_claim(&self, result: &'static str) {
        self.claims.recorder(&[("result", result)]).inc(1);
    }
}

/// Whether the cold-GC sweep may delete `path`. True only when ALL hold, each an
/// independent guard against deleting a still-referenced file:
/// - gen1 path — compacted (gen2+) objects contain a `/gen` segment; cold-GC
///   only reclaims the writer-relist leak class.
/// - physically cold — `last_modified_ms <= cutoff_ms` (older than the trailing
///   window), so the object is beyond every querier's WAL re-list window and no
///   live consumer can still reference it regardless of fold/convergence lag.
/// - superseded — absent from `live` (the compactor's authoritative live set; a
///   genuinely live gen1 would be present).
fn cold_gc_should_delete(
    path: &str,
    last_modified_ms: i64,
    cutoff_ms: i64,
    live: &std::collections::HashSet<&str>,
) -> bool {
    !path.contains("/gen") && last_modified_ms <= cutoff_ms && !live.contains(path)
}

/// The most compaction manifests that one cold GC sweep reads.
const COLD_GC_MAX_MANIFESTS_PER_SWEEP: usize = 2000;

/// True for the path of a compacted parquet file (gen2 and above).
fn is_compacted_parquet(path: &str) -> bool {
    path.contains("/gen") && path.ends_with(".parquet")
}

/// The object that holds how far the cold GC has read the compaction manifests
/// of a node: the path of the last manifest whose replaced compacted files are
/// all deleted.
fn compacted_gc_cursor_path(host_prefix: &str) -> ObjPath {
    ObjPath::from(format!("{host_prefix}/cold-gc/compacted-cursor"))
}

/// Whether `publish_compaction` should defer superseded-input deletion entirely
/// to cold-GC, skipping the in-process keep_window delete task.
///
/// True exactly when cold-GC is the enabled timed deleter (`cold_gc_enabled`
/// with a non-zero trailing window). In that config cold-GC reclaims the same
/// objects durably from object-store truth each checkpoint — and survives
/// restarts — so an in-process task that sleeps `keep_window` per compaction
/// only races it (cold-GC's write-time cutoff always trips before the task's
/// publish-time timer) and piles up one idle task per compaction. When cold-GC
/// is off, or the window is zero, the in-process task is still the deleter.
fn defer_deletion_to_cold_gc(cold_gc_enabled: bool, keep_window: Duration) -> bool {
    cold_gc_enabled && !keep_window.is_zero()
}

#[derive(Debug)]
pub struct CompactionService {
    config: CompactionConfig,
    catalog: Arc<Catalog>,
    write_buffer: Arc<dyn WriteBuffer>,
    persister: Arc<Persister>,
    executor: Arc<Executor>,
    object_store: Arc<dyn ObjectStore>,
    /// Optional singleton lease. When set, `run_compaction_cycle` is gated on
    /// `lease.is_leader(now)` so two compactor processes pointed at the same
    /// bucket cannot duplicate work. When `None`, the service runs
    /// unconditionally (legacy single-node behaviour).
    lease: Option<Arc<Lease>>,
    /// Optional cross-node inventory. When set, every compaction manifest is
    /// also published into it so peer queriers see the resulting gen{N} file.
    shared_inventory: Option<SharedInventory>,
    /// Counter for "successful cycle" used to decide when to flush a checkpoint.
    cycle_count: std::sync::atomic::AtomicU64,
    time_provider: Arc<dyn iox_time::TimeProvider>,
    shutdown_token: influxdb3_shutdown::ShutdownToken,
    metrics: CompactionMetrics,
    /// Live inventory-poller cursors for this node, stamped as the high-water
    /// marks of the checkpoint we write. `None` leaves the marks empty (loaders
    /// then replay the full manifest history on top of `merged_snapshot`).
    inventory_watermarks: Option<crate::inventory_poller::SharedInventoryWatermarks>,
    /// The id of the last manifest that this process published. Held while a
    /// manifest is published (see `publish_compaction`).
    last_published: tokio::sync::Mutex<Option<String>>,
    /// The time of the last cold GC sweep, or of the start of this service.
    last_cold_gc: parking_lot::Mutex<iox_time::Time>,
}

impl CompactionService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: CompactionConfig,
        catalog: Arc<Catalog>,
        write_buffer: Arc<dyn WriteBuffer>,
        persister: Arc<Persister>,
        executor: Arc<Executor>,
        object_store: Arc<dyn ObjectStore>,
        time_provider: Arc<dyn iox_time::TimeProvider>,
        shutdown_token: influxdb3_shutdown::ShutdownToken,
        metric_registry: Arc<metric::Registry>,
    ) -> Self {
        let last_cold_gc = parking_lot::Mutex::new(time_provider.now());
        Self {
            config,
            catalog,
            write_buffer,
            persister,
            executor,
            object_store,
            lease: None,
            shared_inventory: None,
            cycle_count: std::sync::atomic::AtomicU64::new(0),
            time_provider,
            shutdown_token,
            metrics: CompactionMetrics::new(&metric_registry),
            inventory_watermarks: None,
            last_published: tokio::sync::Mutex::new(None),
            last_cold_gc,
        }
    }

    /// Attach a singleton lease. Use [`crate::leases::run`] to drive
    /// acquisition + refresh in the background before calling [`Self::start`].
    pub fn with_lease(mut self, lease: Arc<Lease>) -> Self {
        self.lease = Some(lease);
        self
    }

    /// Share the co-located inventory poller's live cursors, written as the
    /// high-water marks of each checkpoint so loaders can trust `merged_snapshot`
    /// and skip manifests at or below them.
    pub fn with_inventory_watermarks(
        mut self,
        watermarks: crate::inventory_poller::SharedInventoryWatermarks,
    ) -> Self {
        self.inventory_watermarks = Some(watermarks);
        self
    }

    /// Publish manifests to the shared inventory so peer queriers and other
    /// compactor processes (e.g. running under per-table claims) see them.
    pub fn with_shared_inventory(mut self, inv: SharedInventory) -> Self {
        self.shared_inventory = Some(inv);
        self
    }

    /// Start the background compaction service
    pub fn start(self: Arc<Self>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            if !self.config.enabled {
                info!("Compaction service is disabled");
                return;
            }

            info!(
                "Starting compaction service with interval: {:?}",
                self.config.interval
            );

            let mut interval = tokio::time::interval(self.config.interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        if let Some(lease) = &self.lease {
                            let now_ms = self.time_provider.now().timestamp_millis();
                            if !lease.is_leader(now_ms) {
                                debug!("compaction cycle skipped — lease not held");
                                continue;
                            }
                        }
                        let start = std::time::Instant::now();
                        let outcome = Arc::clone(&self).run_compaction_cycle().await;
                        self.metrics.cycle_duration.record(start.elapsed());
                        match outcome {
                            Ok(()) => self.metrics.cycles.recorder(&[("result", "ok")]).inc(1),
                            Err(e) => {
                                self.metrics.cycles.recorder(&[("result", "error")]).inc(1);
                                error!("Compaction cycle failed: {}", e);
                            }
                        }
                    }
                    _ = self.shutdown_token.wait_for_shutdown() => {
                        info!("Shutdown signal received, stopping compaction service");
                        break;
                    }
                }
            }
        })
    }

    /// Run a single compaction cycle
    async fn run_compaction_cycle(self: &Arc<Self>) -> Result<()> {
        let result = self.run_jobs_and_checkpoint().await;
        self.cold_gc_if_due().await;
        result
    }

    /// Run the cold GC when its time has come: once in the time of
    /// `checkpoint_every_n_cycles` cycles, counted by the clock. A cycle
    /// without jobs counts too: a node whose windows are all compacted has no
    /// jobs for hours, and the files that its last jobs replaced must still be
    /// deleted when the window is over. The first sweep comes one such time
    /// after the start, not in the first cycle.
    async fn cold_gc_if_due(&self) {
        let n = self.config.checkpoint_every_n_cycles;
        if n == 0 {
            return;
        }
        let every = self.config.interval * n;
        let now = self.time_provider.now();
        {
            let mut last = self.last_cold_gc.lock();
            if now
                .checked_duration_since(*last)
                .is_some_and(|since| since < every)
            {
                return;
            }
            *last = now;
        }
        self.cold_gc_sweep().await;
    }

    async fn run_jobs_and_checkpoint(self: &Arc<Self>) -> Result<()> {
        debug!("Starting compaction cycle");

        let jobs = self.identify_compaction_jobs().await?;
        if jobs.is_empty() {
            debug!("No compaction jobs identified");
            return Ok(());
        }

        info!("Identified {} compaction jobs", jobs.len());

        // Group jobs by claim path: chunked jobs for the same
        // (db, table, src->dst) tuple share one claim, so they must run
        // sequentially under a single acquisition — concurrent siblings
        // would race each other's claim create/delete. Distinct tables
        // still run in parallel.
        let mut groups: BTreeMap<ObjPath, Vec<CompactionJob>> = BTreeMap::new();
        for job in jobs {
            groups.entry(self.claim_path(&job)).or_default().push(job);
        }

        let mut set = JoinSet::new();
        let mut completed_jobs = 0;
        // Limit concurrent compactions to the configured cap (>=1).
        let max_concurrent =
            std::cmp::min(groups.len(), self.config.max_concurrent_compactions.max(1));

        for (claim_path, group) in groups {
            if set.len() >= max_concurrent {
                if let Some(result) = set.join_next().await {
                    match result {
                        Ok(n) => completed_jobs += n,
                        Err(e) => error!("Compaction task failed: {:#}", e),
                    }
                }
            }

            let service = Arc::clone(self);
            set.spawn(async move { service.execute_claim_group(claim_path, group).await });
        }

        // Wait for remaining groups
        while let Some(result) = set.join_next().await {
            match result {
                Ok(n) => completed_jobs += n,
                Err(e) => error!("Compaction task failed: {:#}", e),
            }
        }

        info!(
            "Compaction cycle completed: {} jobs processed",
            completed_jobs
        );

        // Periodically materialize the inventory state as a checkpoint so
        // future restart/load cost stays bounded as manifests accumulate.
        let n = self.config.checkpoint_every_n_cycles;
        if n > 0 && self.shared_inventory.is_some() {
            let cycle = self
                .cycle_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1;
            if cycle % u64::from(n) == 0 {
                match self.write_inventory_checkpoint().await {
                    Ok(()) => self
                        .metrics
                        .checkpoint_writes
                        .recorder(&[("result", "ok")])
                        .inc(1),
                    Err(e) => {
                        self.metrics
                            .checkpoint_writes
                            .recorder(&[("result", "error")])
                            .inc(1);
                        warn!(%e, "failed to write inventory checkpoint");
                    }
                }
            }
        }

        Ok(())
    }

    /// Build a `Checkpoint` from the current in-memory `PersistedFiles` state
    /// and write it to the shared inventory. Future loaders will start from
    /// the latest checkpoint instead of folding every WAL + compaction
    /// manifest from scratch.
    async fn write_inventory_checkpoint(&self) -> Result<()> {
        let Some(inv) = &self.shared_inventory else {
            return Ok(());
        };
        let any_arc = self.write_buffer.persisted_files();
        let Ok(persisted_files) = Arc::downcast::<PersistedFiles>(any_arc) else {
            return Ok(());
        };

        // Capture the high-water cursor FIRST, before validate + snapshot_all.
        // The cursor only advances via folds applied to the shared PersistedFiles,
        // and merged_snapshot is taken later, so merged always reflects at least
        // as much folding as these marks (merged >= high_water). A loader then
        // skips manifests <= high_water knowing merged already absorbed them; it
        // may idempotently re-apply a few folded after this read. Reading the
        // cursor AFTER snapshot_all would invert this — the poller could advance
        // in between, leaving high_water ahead of merged so a loader skips a
        // removal merged still reflects (a phantom) or an add it lacks.
        let (wal_high_water, compactions_high_water) = self
            .inventory_watermarks
            .as_ref()
            .map(|w| {
                let g = w.read();
                (g.wal.clone(), g.compaction.clone())
            })
            .unwrap_or_default();

        // Validate the live view against object store and evict phantom refs
        // BEFORE materializing the checkpoint. `merged_snapshot` carries no
        // `removed_files`, so any compaction-deleted (or never-uploaded) parquet
        // baked into it could never be evicted by loaders — and every node that
        // loads this checkpoint would inherit the phantom, re-paying a full
        // ref-validation sweep on each boot. Cleaning here breaks that loop at
        // the source. Cheap: one recursive LIST per node prefix.
        let summary =
            crate::ref_validator::validate_once(&self.object_store, &persisted_files).await;
        if summary.evicted > 0 {
            warn!(
                checked = summary.checked,
                evicted = summary.evicted,
                skipped = summary.skipped,
                "evicted phantom parquet refs before writing inventory checkpoint"
            );
        }

        // Synthesize a `PersistedSnapshot` containing every live file. The
        // checkpoint's `merged_snapshot` will be the only entry loaders need
        // to fold before applying newer WAL/compaction manifests on top.
        let mut merged = PersistedSnapshot::new(
            self.persister.node_identifier_prefix().to_string(),
            SnapshotSequenceNumber::new(0),
            WalFileSequenceNumber::new(0),
            self.catalog.sequence_number(),
        );
        for (db_id, table_id, files) in persisted_files.snapshot_all() {
            for file in files {
                merged.add_parquet_file(db_id, table_id, file);
            }
        }

        // Carry forward removed-file tombstones so a loader starting from this
        // checkpoint suppresses re-adds of gen1 files compaction already
        // removed (their removal manifests sit below `compactions_high_water`
        // and are never replayed, but a writer snapshot above `wal_high_water`
        // can still re-list them). GC against the high-water first so only
        // still-re-addable tombstones are persisted.
        persisted_files.gc_tombstones(&wal_high_water, compactions_high_water.as_deref());
        let (mut tombstones, compaction_tombstones) = persisted_files.tombstones_for_checkpoint();

        // Survivor tombstones — the direct fix for the phantom-ref recurrence: a
        // WAL snapshot manifest can outlive the compaction that removed its gen1
        // files (the writer keeps publishing per-snapshot manifests; the
        // gen1->gen2 compaction that removed them ages out / is folded into this
        // checkpoint). A loader folds that surviving manifest (seq >
        // wal_high_water) ON TOP of our clean `merged` and re-adds the deleted
        // files — and no reorder-tombstone exists because the compactor removed
        // them in order (no tombstone formed). So scan every WAL manifest a
        // loader will still re-fold and tombstone each file it lists that is
        // absent from `merged` (i.e. compaction already removed it). This
        // suppresses the re-add at the source. Recomputed every checkpoint, so
        // the set needs no GC; bounded by the (small) number of live manifests.
        let merged_paths: std::collections::HashSet<&str> = merged
            .databases
            .iter()
            .flat_map(|(_, db)| db.tables.iter())
            .flat_map(|(_, files)| files.iter())
            .map(|f| f.path.as_str())
            .collect();
        // Candidates: files a still-foldable WAL manifest lists but `merged`
        // lacks. A candidate is EITHER compaction-deleted (tombstone it) OR
        // persisted-but-not-yet-compactor-folded (LIVE — must NOT tombstone, or
        // we'd silently hide data). `merged` alone can't tell them apart for
        // manifests above the compactor's fold cursor, so we settle it with
        // object-store truth below.
        let mut candidates: Vec<(String, u64)> = Vec::new();
        let mut prefixes: std::collections::HashSet<String> = std::collections::HashSet::new();
        match inv.load_all_wal_snapshots(&wal_high_water).await {
            Ok(live_wal) => {
                for snap in &live_wal {
                    let wal_seq = snap.wal_file_sequence_number.as_u64();
                    for (_, db) in snap.databases.iter() {
                        for (_, files) in db.tables.iter() {
                            for f in files {
                                if !merged_paths.contains(f.path.as_str()) {
                                    if let Some(p) =
                                        f.path.split('/').next().filter(|p| !p.is_empty())
                                    {
                                        prefixes.insert(p.to_string());
                                    }
                                    candidates.push((f.path.clone(), wal_seq));
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => warn!(%e, "checkpoint: failed to load live WAL manifests for survivor tombstones"),
        }
        drop(merged_paths);
        // Only tombstone candidates CONFIRMED MISSING from object store; a
        // candidate that still exists is live (not yet folded) and is left
        // alone, and a prefix whose listing failed is skipped entirely — both
        // err toward never hiding a real file.
        let mut survivor = 0usize;
        if !candidates.is_empty() {
            let existing =
                crate::ref_validator::existing_paths_by_prefix(&self.object_store, prefixes).await;
            for (path, wal_seq) in candidates {
                let prefix = path.split('/').next().unwrap_or("");
                if let Some(Some(present)) = existing.get(prefix)
                    && !present.contains(&path)
                {
                    tombstones.push((path, wal_seq));
                    survivor += 1;
                }
            }
        }
        if survivor > 0 {
            warn!(
                survivor,
                "checkpoint: tombstoned compaction-deleted files still listed by live WAL manifests"
            );
        }

        let cp = crate::shared_inventory::Checkpoint {
            wal_high_water,
            compactions_high_water,
            merged_snapshot: merged,
            tombstones,
            compaction_tombstones,
        };
        inv.write_checkpoint(&cp).await?;
        Ok(())
    }

    /// Cold GC: delete the objects that compaction replaced, when
    /// `cold_gc_enabled` is set and the trailing window is not zero.
    /// `publish_compaction` leaves the deletion of a job's inputs to this
    /// sweep, so this is the routine way objects are deleted, not only a
    /// clean-up after a restart. It runs by the clock (`cold_gc_if_due`), with
    /// or without a shared inventory and with or without jobs. At most
    /// `cold_gc_max_deletes_per_run` objects are deleted in one sweep. Returns
    /// the number of deleted objects.
    ///
    /// gen1 objects: an object is deleted when it is not in the live file set
    /// of this node and is older than the window (`cold_gc_should_delete`).
    ///
    /// Compacted objects: see `cold_gc_compacted`.
    pub async fn cold_gc_sweep(&self) -> usize {
        if !self.config.cold_gc_enabled || self.config.keep_generations_trailing_window.is_zero() {
            return 0;
        }
        let any_arc = self.write_buffer.persisted_files();
        let Ok(persisted_files) = Arc::downcast::<PersistedFiles>(any_arc) else {
            return 0;
        };
        let files: Vec<ParquetFile> = persisted_files
            .snapshot_all()
            .into_iter()
            .flat_map(|(_, _, files)| files)
            .collect();
        let live: std::collections::HashSet<&str> = files.iter().map(|f| f.path.as_ref()).collect();
        let prefixes: std::collections::HashSet<String> = live
            .iter()
            .filter_map(|p| {
                p.split('/')
                    .next()
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            })
            .collect();
        let cutoff_ms = self.time_provider.now().timestamp_millis()
            - self.config.keep_generations_trailing_window.as_millis() as i64;
        let max_deletes = self.config.cold_gc_max_deletes_per_run;
        let mut swept = 0usize;
        'sweep: for prefix in prefixes {
            let dir = ObjPath::from(format!("{prefix}/dbs"));
            let mut listing = self.object_store.list(Some(&dir));
            while let Some(item) = listing.next().await {
                if swept >= max_deletes {
                    break 'sweep;
                }
                let meta = match item {
                    Ok(m) => m,
                    Err(e) => {
                        warn!(%prefix, %e, "cold-gc: listing failed; skipping prefix");
                        break;
                    }
                };
                let path = meta.location.to_string();
                if !cold_gc_should_delete(
                    &path,
                    meta.last_modified.timestamp_millis(),
                    cutoff_ms,
                    &live,
                ) {
                    continue;
                }
                match self.object_store.delete(&meta.location).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                        swept += 1;
                        self.metrics
                            .cold_gc_deletes
                            .recorder(&[("result", "ok")])
                            .inc(1);
                    }
                    Err(e) => {
                        warn!(%path, %e, "cold-gc: delete failed");
                        self.metrics
                            .cold_gc_deletes
                            .recorder(&[("result", "failed")])
                            .inc(1);
                    }
                }
            }
        }
        if swept > 0 {
            // Routine when cold-GC is the timed deleter (see comment above):
            // this is expected steady-state deletion, not a leak. INFO so it
            // doesn't read as an error.
            info!(
                swept,
                "cold-gc: swept superseded gen1 objects past trailing window"
            );
        }

        let compacted = self
            .cold_gc_compacted(&live, cutoff_ms, max_deletes.saturating_sub(swept))
            .await;
        swept + compacted
    }

    /// Cold GC for compacted files (gen2 and above) that a later job replaced.
    ///
    /// A compacted file holds a long time of data, so "not in the live file
    /// set of this node" is not enough to delete it: a node that did not load
    /// one manifest would delete live data. A compacted file is deleted only
    /// when a compaction manifest of this node names it in `removed_files`,
    /// and that manifest was published longer ago than the window. The window
    /// thus counts from the time the file was replaced, not from the time it
    /// was written: a file of a week can be days old when it is replaced, and
    /// a querier that has not applied the manifest yet still reads it.
    ///
    /// The manifests are read in the order of their ids. A cursor object holds
    /// the last manifest whose files are all deleted, so each manifest is read
    /// once, also over a restart. The first sweep of a node that has old
    /// manifests reads them all, `COLD_GC_MAX_MANIFESTS_PER_SWEEP` at a time.
    async fn cold_gc_compacted(
        &self,
        live: &std::collections::HashSet<&str>,
        cutoff_ms: i64,
        max_deletes: usize,
    ) -> usize {
        let host = self.persister.node_identifier_prefix();
        let cursor_path = compacted_gc_cursor_path(host);
        let cursor = match self.object_store.get(&cursor_path).await {
            Ok(result) => match result.bytes().await {
                Ok(bytes) => Some(String::from_utf8_lossy(&bytes).trim().to_string())
                    .filter(|c| !c.is_empty()),
                Err(e) => {
                    warn!(%e, "cold-gc: cannot read the cursor for compacted files");
                    return 0;
                }
            },
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => {
                warn!(%e, "cold-gc: cannot read the cursor for compacted files");
                return 0;
            }
        };

        let dir = crate::paths::CompactionInfoFilePath::dir(host);
        let mut listing = match &cursor {
            Some(cursor) => self
                .object_store
                .list_with_offset(Some(&dir), &ObjPath::from(cursor.as_str())),
            None => self.object_store.list(Some(&dir)),
        };
        let mut manifests = Vec::new();
        while let Some(item) = listing.next().await {
            match item {
                Ok(meta) => manifests.push(meta),
                Err(e) => {
                    warn!(%e, "cold-gc: listing the compaction manifests failed");
                    return 0;
                }
            }
        }
        drop(listing);
        manifests.sort_unstable_by(|a, b| a.location.cmp(&b.location));

        let mut deleted = 0usize;
        let mut done: Option<String> = None;
        for meta in manifests.into_iter().take(COLD_GC_MAX_MANIFESTS_PER_SWEEP) {
            if cursor
                .as_deref()
                .is_some_and(|c| meta.location.as_ref() <= c)
            {
                continue;
            }
            // The manifests after this one are younger, with few exceptions
            // from versions that made the id at the start of the job. Those
            // wait behind this one.
            if meta.last_modified.timestamp_millis() > cutoff_ms {
                break;
            }
            let snapshot: PersistedSnapshot = match self.object_store.get(&meta.location).await {
                Ok(result) => match result.bytes().await {
                    Ok(bytes) => match serde_json::from_slice(&bytes) {
                        Ok(snapshot) => snapshot,
                        Err(e) => {
                            warn!(path = %meta.location, %e, "cold-gc: cannot parse compaction manifest");
                            break;
                        }
                    },
                    Err(e) => {
                        warn!(path = %meta.location, %e, "cold-gc: cannot read compaction manifest");
                        break;
                    }
                },
                Err(e) => {
                    warn!(path = %meta.location, %e, "cold-gc: cannot read compaction manifest");
                    break;
                }
            };
            let mut complete = true;
            'files: for (_, db) in snapshot.removed_files.iter() {
                for (_, files) in db.tables.iter() {
                    for file in files {
                        let path: &str = file.path.as_ref();
                        if !is_compacted_parquet(path) || live.contains(path) {
                            continue;
                        }
                        if deleted >= max_deletes {
                            complete = false;
                            break 'files;
                        }
                        match self.object_store.delete(&ObjPath::from(path)).await {
                            Ok(()) => {
                                deleted += 1;
                                self.metrics
                                    .cold_gc_deletes
                                    .recorder(&[("result", "ok")])
                                    .inc(1);
                            }
                            // Deleted in an earlier sweep that did not get to
                            // the end of this manifest, or by an old version.
                            Err(object_store::Error::NotFound { .. }) => {}
                            Err(e) => {
                                warn!(%path, %e, "cold-gc: delete failed");
                                self.metrics
                                    .cold_gc_deletes
                                    .recorder(&[("result", "failed")])
                                    .inc(1);
                                complete = false;
                            }
                        }
                    }
                }
            }
            if !complete {
                break;
            }
            done = Some(meta.location.to_string());
        }

        if let Some(done) = done
            && let Err(e) = self
                .object_store
                .put(&cursor_path, Bytes::from(done).into())
                .await
        {
            // The next sweep reads the same manifests again and finds their
            // files deleted.
            warn!(%e, "cold-gc: cannot write the cursor for compacted files");
        }
        if deleted > 0 {
            info!(
                deleted,
                "cold-gc: deleted compacted files that a job replaced before the trailing window"
            );
        }
        deleted
    }

    /// Identify files that need compaction
    pub async fn identify_compaction_jobs(&self) -> Result<Vec<CompactionJob>> {
        let mut jobs = Vec::new();

        // Get all databases and tables
        let databases = self.catalog.list_db_schema();

        for db_schema in databases {
            if db_schema.deleted {
                continue;
            }

            for table_def in db_schema.tables() {
                if table_def.deleted {
                    continue;
                }

                // Get files for this table
                let files = self
                    .write_buffer
                    .parquet_files(db_schema.id, table_def.table_id);
                if files.len() < self.config.min_files_for_compaction {
                    continue;
                }

                // Group files by generation level and check for compaction opportunities
                let mut files_by_generation: BTreeMap<u8, Vec<ParquetFile>> = BTreeMap::new();

                for file in files {
                    let generation = self.get_file_generation(&file)?;
                    files_by_generation
                        .entry(generation)
                        .or_default()
                        .push(file);
                }

                // Check each generation level for compaction opportunities
                for (current_gen, files) in files_by_generation.iter() {
                    if files.len() < self.config.min_files_for_compaction {
                        continue;
                    }

                    // Check if we can compact to the next generation
                    if let Some(next_gen) = self.get_next_generation(*current_gen) {
                        if let Some(target_duration) =
                            self.config.generation_durations.get(&next_gen)
                        {
                            // Check if files span the target duration
                            if self.can_compact_to_generation(files, *target_duration) {
                                for chunk in chunk_files_for_jobs(
                                    files.clone(),
                                    self.config.max_files_per_run,
                                ) {
                                    jobs.push(CompactionJob {
                                        database_id: db_schema.id,
                                        database_name: Arc::clone(&db_schema.name),
                                        table_id: table_def.table_id,
                                        table_name: Arc::clone(&table_def.table_name),
                                        source_generation: *current_gen,
                                        target_generation: next_gen,
                                        files: chunk,
                                        schema: table_def.schema.clone(),
                                        sort_key: table_def.sort_key.clone(),
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(jobs)
    }

    /// Run a set of jobs that share one claim path sequentially under a
    /// single claim acquisition. Returns the number of completed jobs.
    ///
    /// Per-table claim: only one compactor process at a time may work on
    /// this exact (db, table, src_gen, dst_gen) tuple. Other concurrent
    /// compactors targeting OTHER tables continue in parallel.
    async fn execute_claim_group(
        self: Arc<Self>,
        claim_path: ObjPath,
        jobs: Vec<CompactionJob>,
    ) -> u64 {
        match self.acquire_claim(&claim_path).await {
            Ok(true) => {}
            Ok(false) => {
                self.metrics.record_claim("held");
                self.metrics
                    .record_jobs("skipped_claim_held", jobs.len() as u64);
                debug!(
                    "compaction claim {} held by another worker; skipping {} jobs",
                    claim_path,
                    jobs.len()
                );
                return 0;
            }
            Err(e) => {
                self.metrics.record_claim("error");
                self.metrics.record_jobs("failed", jobs.len() as u64);
                error!(
                    "Compaction claim acquisition failed for {}: {:#}",
                    claim_path, e
                );
                return 0;
            }
        }

        // Defer release until the whole group exits (success OR failure).
        // A guard so panics within DataFusion don't leak the claim.
        let _claim_guard = ClaimGuard {
            store: Arc::clone(&self.object_store),
            path: claim_path,
        };

        let mut completed = 0;
        for job in jobs {
            match self.execute_compaction_job(job).await {
                Ok(_) => {
                    completed += 1;
                    self.metrics.record_jobs("completed", 1);
                }
                // `{:#}` prints the full anyhow context chain; the top
                // context alone ("failed to execute compaction") hides
                // the root cause.
                Err(e) => {
                    self.metrics.record_jobs("failed", 1);
                    error!("Compaction job failed: {:#}", e);
                }
            }
        }
        completed
    }

    /// Execute a single compaction job. The caller must hold the job's
    /// claim (see [`Self::execute_claim_group`]).
    ///
    /// Compaction is publish-then-delete:
    /// 1. Sort/dedupe inputs through DataFusion.
    /// 2. Upload the resulting parquet bytes to the object store under a `gen{N}` path.
    /// 3. Emit a `PersistedSnapshot` manifest with the new file in `databases` and the
    ///    inputs in `removed_files`, then `put` it under `{host}/compactions/`.
    /// 4. Update the in-memory `PersistedFiles` (add new, remove old) so queries see the
    ///    compacted file immediately.
    /// 5. Best-effort delete the input parquet objects.
    ///
    /// If the process crashes before step 3 finishes, the inputs remain referenced and
    /// the compaction is a no-op on the next run. If it crashes between step 3 and 5,
    /// the inputs become orphaned objects but no data is lost.
    pub async fn execute_compaction_job(
        &self,
        job: CompactionJob,
    ) -> Result<CompactionResult> {
        info!(
            "Starting compaction job: db={}, table={}, gen{}->gen{}, inputs={}",
            job.database_name,
            job.table_name,
            job.source_generation,
            job.target_generation,
            job.files.len()
        );

        if job.sort_key.is_empty() {
            return Err(anyhow::anyhow!(
                "Cannot compact table {}: sort key is empty",
                job.table_name
            ));
        }

        let start_time = std::time::Instant::now();
        let total_input_size: u64 = job.files.iter().map(|f| f.size_bytes).sum();

        // Build chunks and run the compaction plan.
        let chunks = self
            .create_chunks_from_files(&job.files, &job.schema, &job.sort_key)
            .await?;
        // The iox_query default `max_parquet_fanout` (40) is far below a
        // bounded job's input count, which forces a full re-sort of every
        // input. Raise it to the job size so the pre-sorted parquet path
        // stays available. (The `--datafusion-max-parquet-fanout` CLI flag
        // only reaches the HTTP query executor, not this context.)
        let ctx = self
            .executor
            .new_session_config()
            .with_config_option(
                "iox.max_parquet_fanout",
                &job.files.len().max(40).to_string(),
            )
            .build();

        let logical_plan = ReorgPlanner::new()
            .compact_plan(
                data_types::TableId::new(0),
                job.table_name.clone(),
                &job.schema,
                chunks,
                job.sort_key.clone(),
            )
            .context("failed to create compaction plan")?;

        let physical_plan = ctx
            .create_physical_plan(&logical_plan)
            .await
            .context("failed to create physical plan")?;

        let data = ctx
            .collect(physical_plan)
            .await
            .context("failed to execute compaction")?;

        // Write all output batches to a single compacted parquet file. We intentionally
        // do not split by `target_duration` here — that duration controls when
        // compaction triggers, not how the output is sliced.
        // The name of the file. It is not the id of the manifest; that id is
        // made when the manifest is published.
        let file_name = Uuid::now_v7().to_string();
        let compacted_file = self
            .write_compacted_file(&job, data, &file_name)
            .await?;

        let new_files = match compacted_file {
            Some(file) => vec![file],
            None => {
                info!(
                    "Compaction produced no rows for {}/{}; skipping publish",
                    job.database_name, job.table_name
                );
                self.metrics.job_duration.record(start_time.elapsed());
                return Ok(CompactionResult {
                    compacted_files: vec![],
                    deleted_files: vec![],
                    total_size_reduction: 0,
                    total_rows_compacted: 0,
                });
            }
        };

        // Publish: persist the manifest, update in-memory state, then delete inputs.
        self.publish_compaction(&job, &new_files, &job.files).await?;

        let total_output_size: u64 = new_files.iter().map(|f| f.size_bytes).sum();
        let total_output_rows: u64 = new_files.iter().map(|f| f.row_count).sum();
        let size_reduction = total_input_size.saturating_sub(total_output_size);

        let result = CompactionResult {
            compacted_files: new_files,
            deleted_files: job.files.clone(),
            total_size_reduction: size_reduction,
            total_rows_compacted: total_output_rows,
        };

        let duration = start_time.elapsed();
        self.metrics.job_duration.record(duration);
        self.metrics
            .bytes
            .recorder(&[("direction", "input")])
            .inc(total_input_size);
        self.metrics
            .bytes
            .recorder(&[("direction", "output")])
            .inc(total_output_size);
        self.metrics
            .files
            .recorder(&[("kind", "input")])
            .inc(result.deleted_files.len() as u64);
        self.metrics
            .files
            .recorder(&[("kind", "output")])
            .inc(result.compacted_files.len() as u64);
        self.metrics.rows.inc(total_output_rows);
        info!(
            "Compaction completed: {} files -> {} files, {} rows, {} bytes -> {} bytes ({}% reduction) in {:?}",
            result.deleted_files.len(),
            result.compacted_files.len(),
            total_output_rows,
            total_input_size,
            total_output_size,
            if total_input_size > 0 {
                (size_reduction * 100) / total_input_size
            } else {
                0
            },
            duration
        );

        Ok(result)
    }

    /// Create DataFusion chunks from parquet files
    async fn create_chunks_from_files(
        &self,
        files: &[ParquetFile],
        schema: &Schema,
        sort_key: &SortKey,
    ) -> Result<Vec<Arc<dyn iox_query::QueryChunk>>> {
        let mut chunks = Vec::with_capacity(files.len());

        for (i, file) in files.iter().enumerate() {
            let chunk = crate::write_buffer::parquet_chunk_from_file(
                file,
                schema,
                self.persister.object_store_url().clone(),
                Arc::clone(&self.object_store),
                i as i64,
                // Compaction inputs are themselves sorted by the table sort key;
                // declaring it lets the compaction plan merge rather than re-sort.
                (!sort_key.is_empty()).then(|| sort_key.clone()),
            );
            chunks.push(Arc::new(chunk) as Arc<dyn iox_query::QueryChunk>);
        }

        Ok(chunks)
    }

    /// Serialize the compacted record batches to one parquet file and put it on the
    /// object store. Returns `None` if there are no rows to write.
    async fn write_compacted_file(
        &self,
        job: &CompactionJob,
        data: Vec<arrow::record_batch::RecordBatch>,
        compaction_id: &str,
    ) -> Result<Option<ParquetFile>> {
        let non_empty: Vec<_> = data.into_iter().filter(|b| b.num_rows() > 0).collect();
        if non_empty.is_empty() {
            return Ok(None);
        }

        let (min_time, max_time, row_count) = batches_time_range_and_rows(&non_empty)?;
        let target_duration = self
            .config
            .generation_durations
            .get(&job.target_generation)
            .copied()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "No duration configured for generation {}",
                    job.target_generation
                )
            })?;
        let chunk_time = chunk_time_for_duration(min_time, target_duration);

        let path = self.compacted_file_path(job, job.target_generation, chunk_time, compaction_id);

        let batch_stream = stream_from_batches(job.schema.as_arrow(), non_empty);
        let (size_bytes, _meta, _to_cache) = self
            .persister
            .persist_parquet_file(
                crate::paths::ParquetFilePath::from_obj_path(path.clone()),
                batch_stream,
            )
            .await
            .context("failed to upload compacted parquet to object store")?;

        Ok(Some(ParquetFile {
            id: ParquetFileId::new(),
            path: path.to_string(),
            size_bytes,
            row_count,
            chunk_time,
            min_time,
            max_time,
        }))
    }

    /// Persist a compaction manifest and update in-memory state atomically from the
    /// query layer's perspective. The manifest is what makes the change survive a
    /// restart; the in-memory update is what makes it visible to running queries.
    async fn publish_compaction(
        &self,
        job: &CompactionJob,
        new_files: &[ParquetFile],
        old_files: &[ParquetFile],
    ) -> Result<()> {
        // Build the manifest. snapshot/wal sequence numbers are unused for compaction
        // manifests (separate path, separate counter); set them to 0.
        let mut snapshot = PersistedSnapshot::new(
            self.persister.node_identifier_prefix().to_string(),
            SnapshotSequenceNumber::new(0),
            WalFileSequenceNumber::new(0),
            self.catalog.sequence_number(),
        );
        for file in new_files {
            snapshot.add_parquet_file(job.database_id, job.table_id, file.clone());
        }
        let mut removed: SerdeVecMap<DbId, DatabaseTables> = SerdeVecMap::new();
        removed
            .entry(job.database_id)
            .or_default()
            .tables
            .entry(job.table_id)
            .or_default()
            .extend(old_files.iter().cloned());
        snapshot.removed_files = removed;

        // One manifest at a time, with an id that is made here and is higher
        // than every id before it. A consumer reads the manifests with an id
        // above the last one it applied. Jobs run at the same time, and with
        // an id from the start of a job a long job would publish a manifest
        // with a lower id after a short job published a higher one: a consumer
        // that read in between would never apply the manifest of the long
        // job. It would keep the job's input files, which are deleted later.
        let mut last_published = self.last_published.lock().await;
        let mut id = Uuid::now_v7().to_string();
        while last_published
            .as_deref()
            .is_some_and(|last| id.as_str() <= last)
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
            id = Uuid::now_v7().to_string();
        }
        let compaction_id = id.as_str();

        self.persister
            .persist_compaction_snapshot(compaction_id, &snapshot)
            .await
            .context("failed to persist compaction manifest")?;

        // Dual-publish to the cross-node inventory so peer queriers can fold
        // this compaction into their `PersistedFiles` view on their next poll.
        // Best-effort: a failure here doesn't roll back the primary manifest —
        // peers see slightly stale state until the next refresh.
        if let Some(inv) = &self.shared_inventory {
            if let Err(e) = inv.publish_compaction(compaction_id, &snapshot).await {
                warn!(%e, "failed to publish compaction manifest to shared inventory");
            }
        }
        *last_published = Some(id.clone());
        drop(last_published);

        // Manifest is durable: now update in-memory state.
        let any_arc = self.write_buffer.persisted_files();
        match Arc::downcast::<PersistedFiles>(any_arc) {
            Ok(persisted_files) => {
                for file in new_files {
                    persisted_files.add_persisted_file(&job.database_id, &job.table_id, file);
                }
                persisted_files.remove_persisted_files(
                    &job.database_id,
                    &job.table_id,
                    old_files,
                );
            }
            Err(_) => {
                warn!(
                    "compaction publish: write_buffer.persisted_files() did not downcast to PersistedFiles; \
                     new files will only be visible after restart"
                );
            }
        }

        // When cold-GC is the enabled timed deleter, defer superseded-input
        // deletion to it entirely. cold-GC reclaims these objects durably from
        // object-store truth on each checkpoint and survives restarts, whereas
        // the in-process task below sleeps the full `keep_window` and is lost on
        // restart. The two also race: cold-GC's `last_modified <= now - window`
        // cutoff (write time) always trips before this task's `publish + window`
        // timer (publish time is strictly later), so cold-GC deletes everything
        // first and this task only ever finds the objects already gone — while
        // accumulating one idle task per compaction. Skip it in that config.
        if defer_deletion_to_cold_gc(
            self.config.cold_gc_enabled,
            self.config.keep_generations_trailing_window,
        ) {
            return Ok(());
        }

        // Delete the superseded inputs in one task: a small in-flight backstop,
        // then (if configured) wait until every live querier has folded this
        // compaction before deleting — so no consumer is left with a phantom ref
        // and a missing successor. Surviving objects after retries become orphans
        // (no manifest references them) — they don't cause data loss.
        let grace = self.config.delete_grace;
        let keep_window = self.config.keep_generations_trailing_window;
        let convergence = self.config.consumer_convergence.clone();
        let inv = self.shared_inventory.clone();
        let time_provider = Arc::clone(&self.time_provider);
        // Wall-clock at publish; the cold gate keeps inputs `keep_window` past this.
        let publish_ms = self.time_provider.now().timestamp_millis();
        let compaction_id = compaction_id.to_string();
        let old_paths: Vec<ObjPath> =
            old_files.iter().map(|f| ObjPath::from(f.path.clone())).collect();
        let object_store = Arc::clone(&self.object_store);
        let deletes = self.metrics.input_deletes.clone();
        // Retained-overhang gauges: how much gen{N-1} the cold-gate is holding.
        let cold_files_n = old_files.len() as u64;
        let cold_bytes_n = old_files.iter().map(|f| f.size_bytes).sum::<u64>();
        let cold_retained_files = self.metrics.cold_retained_files.clone();
        let cold_retained_bytes = self.metrics.cold_retained_bytes.clone();
        tokio::spawn(async move {
            // In-flight backstop: let queries planned before the manifest landed
            // finish reading the old paths.
            if !grace.is_zero() {
                tokio::time::sleep(grace).await;
            }
            // Convergence gate: wait until every live querier has folded this
            // compaction (heartbeat cursor >= compaction_id), or give up after
            // max_wait. Skipped when unconfigured or there's no inventory.
            if let (Some(cfg), Some(inv)) = (&convergence, &inv) {
                let start = std::time::Instant::now();
                loop {
                    let now_ms = time_provider.now().timestamp_millis();
                    let ttl_ms = cfg.staleness_ttl.as_millis() as i64;
                    match inv.all_live_consumers_folded(&compaction_id, now_ms, ttl_ms).await {
                        Ok(true) => break,
                        Ok(false) => {}
                        Err(e) => warn!("convergence gate check failed: {e}"),
                    }
                    if start.elapsed() >= cfg.max_wait {
                        // Invariant: never delete a file a live querier may still
                        // reference. On timeout, PRESERVE the inputs (they become
                        // orphans — no manifest references them, so storage cost
                        // only, never data loss) rather than force-delete into a
                        // phantom ref / 404. A consumer that is
                        // genuinely gone ages out via `staleness_ttl` above and stops
                        // blocking; only a live-but-wedged consumer can reach here,
                        // and stranding it with a missing object is never acceptable.
                        warn!(
                            %compaction_id,
                            "convergence gate timed out with a live consumer still behind; \
                             preserving superseded inputs (NOT deleting) to avoid a phantom ref"
                        );
                        return;
                    }
                    tokio::time::sleep(cfg.poll_interval).await;
                }
            }
            // Cold gate: keep the superseded inputs until `keep_window` has elapsed
            // since this compaction published, so a querier that re-lists a still
            // WAL-foldable gen1 finds the object present (returns data) instead of a
            // silent-empty / 404. Measured on wall-clock since publish — NOT data
            // timestamp — so it also protects backfilled old data whose WAL is recent.
            // A restart during this wait leaves the inputs as orphans (storage only,
            // no data loss), same class as the delete-grace leak above.
            if !keep_window.is_zero() {
                // Mark these inputs as retained overhang while we hold them.
                cold_retained_files.inc(cold_files_n);
                cold_retained_bytes.inc(cold_bytes_n);
                let elapsed_ms = time_provider
                    .now()
                    .timestamp_millis()
                    .saturating_sub(publish_ms);
                let remaining_ms = (keep_window.as_millis() as i64).saturating_sub(elapsed_ms);
                if remaining_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(remaining_ms as u64)).await;
                }
            }
            for path in old_paths {
                let mut retry = 0u32;
                let mut deleted = false;
                while retry <= 5 {
                    match object_store.delete(&path).await {
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                            deleted = true;
                            break;
                        }
                        Err(e) => {
                            retry += 1;
                            warn!("compaction delete retry {} for {}: {}", retry, path, e);
                            tokio::time::sleep(Duration::from_secs(u64::from(retry) * 2)).await;
                        }
                    }
                }
                deletes
                    .recorder(&[("result", if deleted { "ok" } else { "failed" })])
                    .inc(1);
            }
            if !keep_window.is_zero() {
                // Released: these inputs are deleted, no longer retained overhang.
                cold_retained_files.dec(cold_files_n);
                cold_retained_bytes.dec(cold_bytes_n);
            }
        });

        Ok(())
    }

    /// Get the generation level for a file based on its path.
    fn get_file_generation(&self, file: &ParquetFile) -> Result<u8> {
        let path = &file.path;

        if let Some(gen_start) = path.find("/gen") {
            let gen_part = &path[gen_start + 4..];
            if let Some(gen_end) = gen_part.find('/') {
                let gen_str = &gen_part[..gen_end];
                match gen_str.parse::<u8>() {
                    Ok(level) if (1..=5).contains(&level) => return Ok(level),
                    Ok(level) => {
                        return Err(anyhow::anyhow!(
                            "Invalid generation {} in path: {}",
                            level,
                            path
                        ));
                    }
                    Err(e) => {
                        return Err(anyhow::anyhow!("Invalid generation in {}: {}", path, e));
                    }
                }
            }
        }
        // Files written by the WAL-driven persist path are gen1 by definition.
        Ok(1)
    }

    fn get_next_generation(&self, current_gen: u8) -> Option<u8> {
        if current_gen < 5 {
            Some(current_gen + 1)
        } else {
            None
        }
    }

    fn can_compact_to_generation(
        &self,
        files: &[ParquetFile],
        target_duration: Duration,
    ) -> bool {
        if files.len() < self.config.min_files_for_compaction {
            return false;
        }

        let min_time = files.iter().map(|f| f.min_time).min().unwrap_or(0);
        let max_time = files.iter().map(|f| f.max_time).max().unwrap_or(0);
        let span = (max_time - min_time).max(0) as u64;

        Duration::from_nanos(span) >= target_duration
    }

    /// `{host}/dbs/{db}-{db_id}/{table}-{table_id}/gen{N}/{YYYY-MM-DD}/{HH-MM}/{compaction_id}.parquet`
    fn compacted_file_path(
        &self,
        job: &CompactionJob,
        generation: u8,
        chunk_time: i64,
        compaction_id: &str,
    ) -> ObjPath {
        let date_time = DateTime::<Utc>::from_timestamp_nanos(chunk_time);
        ObjPath::from(format!(
            "{host}/dbs/{db}-{db_id}/{table}-{table_id}/gen{gen}/{date}/{cid}.parquet",
            host = self.persister.node_identifier_prefix(),
            db = job.database_name,
            db_id = job.database_id.get(),
            table = job.table_name,
            table_id = job.table_id.get(),
            gen = generation,
            date = date_time.format("%Y-%m-%d/%H-%M"),
            cid = compaction_id,
        ))
    }

    fn claim_path(&self, job: &CompactionJob) -> ObjPath {
        ObjPath::from(format!(
            "_compactor/claims/{db}-{table}-gen{src}-to-gen{dst}.claim",
            db = job.database_id.get(),
            table = job.table_id.get(),
            src = job.source_generation,
            dst = job.target_generation,
        ))
    }

    /// Acquire a per-table claim via `PutMode::Create`. If a claim already
    /// exists, take it over only if it's older than `claim_ttl`. Returns
    /// `Ok(true)` when we now hold the claim.
    async fn acquire_claim(&self, path: &ObjPath) -> Result<bool> {
        let now_ms = self.time_provider.now().timestamp_millis();
        let body = ClaimBody {
            acquired_at_unix_ms: now_ms,
        };
        let payload = serde_json::to_vec(&body).context("serialize claim body")?;

        // Two attempts: the holder can release (delete) the claim between our
        // failed Create and the GET below — the claim is free again, so retry
        // the Create instead of failing the job on the 404.
        for _ in 0..2 {
            match self
                .object_store
                .put_opts(
                    path,
                    Bytes::from(payload.clone()).into(),
                    PutOptions::from(PutMode::Create),
                )
                .await
            {
                Ok(_) => {
                    self.metrics.record_claim("acquired");
                    return Ok(true);
                }
                Err(object_store::Error::AlreadyExists { .. }) => {
                    // Inspect existing claim. Take over only if stale.
                    let bytes = match self.object_store.get(path).await {
                        Ok(resp) => resp.bytes().await.context("read claim body")?,
                        Err(object_store::Error::NotFound { .. }) => {
                            // Released between our Create and this GET.
                            continue;
                        }
                        Err(e) => return Err(e).context("get existing claim"),
                    };
                    let existing: ClaimBody = serde_json::from_slice(&bytes)
                        .context("parse existing claim body")?;
                    let age_ms = (now_ms - existing.acquired_at_unix_ms).max(0) as u128;
                    if age_ms < self.config.claim_ttl.as_millis() {
                        return Ok(false);
                    }
                    // Stale claim — overwrite. Race window: two takeover attempts
                    // collide. Acceptable since duplicate compaction is recoverable
                    // (manifest publishes are idempotent and PersistedFiles dedupes
                    // removals by path).
                    self.object_store
                        .put(path, Bytes::from(payload).into())
                        .await
                        .context("overwrite stale claim")?;
                    self.metrics.record_claim("taken_over");
                    return Ok(true);
                }
                Err(object_store::Error::NotSupported { .. }) => {
                    // Backend without conditional puts. Fall back to non-atomic
                    // "look then leap" with a brief sleep to reduce collision
                    // probability. Production deployments must use a backend
                    // with `If-None-Match` support.
                    warn!(
                        "object store does not support PutMode::Create; \
                         compaction claims will not be atomic"
                    );
                    self.object_store
                        .put(path, Bytes::from(payload).into())
                        .await
                        .context("write claim without atomic guard")?;
                    self.metrics.record_claim("acquired");
                    return Ok(true);
                }
                Err(e) => return Err(e.into()),
            }
        }
        // The claim vanished twice in a row — heavy contention; treat as held
        // and let the next cycle retry.
        Ok(false)
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ClaimBody {
    acquired_at_unix_ms: i64,
}

/// Deletes the claim object on drop, so the claim is released on success,
/// failure, or panic. Drop can't be async, so the delete is spawned and
/// best-effort: if the process dies before it runs, the claim leaks until
/// `claim_ttl` allows takeover.
struct ClaimGuard {
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
}

impl Drop for ClaimGuard {
    fn drop(&mut self) {
        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        tokio::spawn(async move {
            let _ = store.delete(&path).await;
        });
    }
}

fn batches_time_range_and_rows(
    batches: &[arrow::record_batch::RecordBatch],
) -> Result<(i64, i64, u64)> {
    let mut min_time = i64::MAX;
    let mut max_time = i64::MIN;
    let mut total_rows: u64 = 0;

    for batch in batches {
        let time_idx = batch
            .schema()
            .fields()
            .iter()
            .position(|f| f.name() == "time")
            .ok_or_else(|| anyhow::anyhow!("No time column in compacted batch"))?;
        let time_array = batch
            .column(time_idx)
            .as_any()
            .downcast_ref::<arrow::array::TimestampNanosecondArray>()
            .ok_or_else(|| anyhow::anyhow!("Time column is not TimestampNanosecond"))?;
        if time_array.is_empty() {
            continue;
        }
        // The compaction plan sorts by the table sort key, which is
        // `[tag columns…, time]` (time LAST). So `time` is only monotonic
        // *within* a series, not across the batch — first/last rows belong to
        // different series and under-report the true span. A too-narrow
        // min/max makes the query-side overlap test skip this file, dropping
        // data from any window that misses the reported range. Scan the whole
        // column for the real min/max.
        if let Some(batch_min) = arrow::compute::kernels::aggregate::min(time_array) {
            min_time = min_time.min(batch_min);
        }
        if let Some(batch_max) = arrow::compute::kernels::aggregate::max(time_array) {
            max_time = max_time.max(batch_max);
        }
        total_rows += batch.num_rows() as u64;
    }

    if total_rows == 0 {
        return Err(anyhow::anyhow!("No rows in compacted output"));
    }
    Ok((min_time, max_time, total_rows))
}

fn chunk_time_for_duration(min_time: i64, target_duration: Duration) -> i64 {
    let nanos = target_duration.as_nanos() as i64;
    if nanos > 0 {
        (min_time / nanos) * nanos
    } else {
        min_time
    }
}

/// Split an eligible generation's files into per-job input batches of at
/// most `max_files` each, oldest first, so a large backlog becomes several
/// bounded jobs instead of one DataFusion plan over thousands of files.
fn chunk_files_for_jobs(mut files: Vec<ParquetFile>, max_files: usize) -> Vec<Vec<ParquetFile>> {
    files.sort_by_key(|f| f.min_time);
    files
        .chunks(max_files.max(1))
        .map(<[ParquetFile]>::to_vec)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::time::Duration;

    #[test]
    fn cold_gc_predicate_only_deletes_cold_superseded_gen1() {
        let cutoff = 1_000i64; // now - window
        let gen1 = "main-writer-0/dbs/27/1/2026-03-23/12-00/0000035008.parquet";
        let gen2 = "main-compactor-0/dbs/27/1/gen2/2026-03-23/00-00/019ec.parquet";
        let mut live = std::collections::HashSet::new();
        live.insert(gen1); // a live gen1 path

        // superseded (not live) + cold (older than cutoff) + gen1 -> delete
        assert!(cold_gc_should_delete(
            "main-writer-0/dbs/27/1/2026-03-23/09-00/0000099999.parquet",
            500,
            cutoff,
            &live
        ));
        // live (in set) -> never
        assert!(!cold_gc_should_delete(gen1, 500, cutoff, &live));
        // not cold (last_modified after cutoff) -> never (even if superseded)
        assert!(!cold_gc_should_delete(
            "main-writer-0/dbs/27/1/2026-03-23/09-00/0000099999.parquet",
            1500,
            cutoff,
            &live
        ));
        // compacted (gen2+) path -> never (not the leak class)
        assert!(!cold_gc_should_delete(gen2, 500, cutoff, &live));
        // boundary: last_modified == cutoff is cold (<=)
        assert!(cold_gc_should_delete(
            "main-writer-0/dbs/27/1/x/y/0000000001.parquet",
            cutoff,
            cutoff,
            &live
        ));
    }

    #[test]
    fn defer_deletion_to_cold_gc_only_when_cold_gc_is_timed_deleter() {
        // cold-GC enabled + non-zero window: cold-GC owns timed deletion, so
        // publish_compaction must skip the in-process delete task.
        assert!(defer_deletion_to_cold_gc(true, Duration::from_secs(86_400)));
        // cold-GC disabled: in-process task is the only deleter — must run.
        assert!(!defer_deletion_to_cold_gc(false, Duration::from_secs(86_400)));
        // window zero: cold-GC sweep is gated off, in-process task deletes
        // immediately after grace+convergence — must run.
        assert!(!defer_deletion_to_cold_gc(true, Duration::ZERO));
        assert!(!defer_deletion_to_cold_gc(false, Duration::ZERO));
    }

    #[test]
    fn chunk_files_for_jobs_bounds_job_size_oldest_first() {
        let file = |id: u64, min_time: i64| ParquetFile {
            id: crate::ParquetFileId::from(id),
            path: format!("gen1/{id}.parquet"),
            size_bytes: 1,
            row_count: 1,
            chunk_time: min_time,
            min_time,
            max_time: min_time + 1,
        };
        // 25 files, newest first on purpose — chunking must re-sort.
        let files: Vec<ParquetFile> = (0..25u64).rev().map(|i| file(i, i as i64 * 60)).collect();

        let chunks = chunk_files_for_jobs(files, 10);

        assert_eq!(
            chunks.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![10, 10, 5],
            "25 files with max 10 per job should yield jobs of 10/10/5"
        );
        let flat: Vec<i64> = chunks.iter().flatten().map(|f| f.min_time).collect();
        let mut sorted = flat.clone();
        sorted.sort_unstable();
        assert_eq!(flat, sorted, "jobs must drain the backlog oldest-first");

        // Degenerate config must not panic or produce empty chunks.
        let one = chunk_files_for_jobs(vec![file(1, 0)], 0);
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].len(), 1);
    }

    #[test]
    fn test_compaction_config_default() {
        let config = CompactionConfig::default();
        assert!(config.enabled);
        assert_eq!(config.interval, Duration::from_secs(3600));
        assert_eq!(config.max_files_per_run, 100);
        assert_eq!(config.min_files_for_compaction, 10);
    }

    #[test]
    fn batches_time_range_scans_all_rows_not_just_endpoints() {
        use arrow::array::TimestampNanosecondArray;
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use arrow::record_batch::RecordBatch;

        // Compaction output is sorted by [tags, time], so `time` is NOT
        // globally monotonic. Simulate two series concatenated: series A spans
        // [30, 100], series B spans [0, 45]. First row = 30, last row = 45 —
        // neither is the true min (0) or max (100). The old first/last shortcut
        // would report [30, 45] and lose data on queries outside that window.
        let times = TimestampNanosecondArray::from(vec![30, 60, 100, 0, 20, 45]);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(times)]).unwrap();

        let (min_time, max_time, rows) = batches_time_range_and_rows(&[batch]).unwrap();
        assert_eq!(min_time, 0, "min must be the global min, not the first row");
        assert_eq!(max_time, 100, "max must be the global max, not the last row");
        assert_eq!(rows, 6);
    }

    #[test]
    fn test_chunk_time_alignment() {
        let dur = Duration::from_secs(60);
        let ns = dur.as_nanos() as i64;
        // 1.5 minutes -> rounded down to 1 minute boundary
        assert_eq!(chunk_time_for_duration(ns + ns / 2, dur), ns);
        assert_eq!(chunk_time_for_duration(0, dur), 0);
    }

    /// Verify claim mutual exclusion across two service instances pointing at
    /// the same object store. Avoids spinning up a full WriteBuffer/Persister
    /// stack by calling `acquire_claim` directly.
    #[tokio::test]
    async fn per_table_claim_blocks_concurrent_worker() {
        use crate::leases::LeaseConfig;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let time_provider: Arc<dyn iox_time::TimeProvider> = Arc::new(
            iox_time::MockProvider::new(iox_time::Time::from_timestamp_nanos(0)),
        );
        let path = ObjPath::from("_compactor/claims/1-1-gen1-to-gen2.claim");

        // Two minimal services sharing the same store. We don't actually run
        // compaction here — just exercise acquire_claim.
        let svc_a = build_test_service(Arc::clone(&store), Arc::clone(&time_provider));
        let svc_b = build_test_service(Arc::clone(&store), Arc::clone(&time_provider));

        assert!(svc_a.acquire_claim(&path).await.unwrap());
        assert!(
            !svc_b.acquire_claim(&path).await.unwrap(),
            "second worker should be blocked while claim is fresh"
        );

        // Force a stale-takeover scenario: drop the claim, then re-acquire
        // from B. (TTL-based takeover is exercised in the inline path; not
        // re-driven here since MockProvider doesn't advance automatically.)
        store.delete(&path).await.unwrap();
        assert!(svc_b.acquire_claim(&path).await.unwrap());

        // Use an unused binding so the lease config import isn't pulled
        // unnecessarily by future refactors.
        let _ = LeaseConfig::new(ObjPath::from("/tmp"), "unused", Duration::from_secs(60));
    }

    fn build_test_service(
        store: Arc<dyn ObjectStore>,
        time_provider: Arc<dyn iox_time::TimeProvider>,
    ) -> CompactionService {
        use influxdb3_catalog::catalog::Catalog;
        use influxdb3_shutdown::ShutdownManager;
        use iox_query::exec::Executor;

        let _ = (Arc::clone(&store), Arc::clone(&time_provider));
        // Minimal catalog/persister/executor stubs. The fields we exercise in
        // `acquire_claim` are only `object_store`, `time_provider`, `config`.
        let catalog = Arc::new(futures::executor::block_on(async {
            Catalog::new_in_memory("test").await.unwrap()
        }));
        let persister = Arc::new(crate::persister::Persister::new(
            Arc::clone(&store),
            "test-host",
            Arc::clone(&time_provider),
            None,
        ));
        // We need a WriteBuffer; reuse the catalog/persister with a no-op
        // write buffer.  The test doesn't call methods that touch it.
        let last_cache =
            futures::executor::block_on(influxdb3_cache::last_cache::LastCacheProvider::new_from_catalog(
                Arc::clone(&catalog),
            ))
            .unwrap();
        let distinct_cache = futures::executor::block_on(
            influxdb3_cache::distinct_cache::DistinctCacheProvider::new_from_catalog(
                Arc::clone(&time_provider),
                Arc::clone(&catalog),
            ),
        )
        .unwrap();
        let wb = futures::executor::block_on(
            crate::write_buffer::WriteBufferImpl::new(crate::write_buffer::WriteBufferImplArgs {
                persister: Arc::clone(&persister),
                catalog: Arc::clone(&catalog),
                last_cache,
                distinct_cache,
                time_provider: Arc::clone(&time_provider),
                executor: Arc::new(Executor::new_testing()),
                wal_config: influxdb3_wal::WalConfig::test_config(),
                parquet_cache: None,
                metric_registry: Arc::new(metric::Registry::default()),
                snapshotted_wal_files_to_keep: 10,
                query_file_limit: None,
                n_snapshots_to_load_on_start: std::num::NonZeroU64::new(1).unwrap(),
                shutdown: ShutdownManager::new_testing().register(),
                wal_replay_concurrency_limit: 1,
                parquet_snapshot_concurrency_limit: std::num::NonZeroUsize::new(1).unwrap(),
                shared_inventory: None,
            }),
        )
        .unwrap();
        CompactionService::new(
            CompactionConfig {
                claim_ttl: Duration::from_secs(60),
                ..Default::default()
            },
            catalog,
            wb as Arc<dyn WriteBuffer>,
            persister,
            Arc::new(Executor::new_testing()),
            store,
            time_provider,
            ShutdownManager::new_testing().register(),
            Arc::new(metric::Registry::default()),
        )
    }
}

// The end-to-end compaction regression test lives in `tests/compaction_e2e.rs`
// so it runs in its own test binary — it touches the global `NEXT_FILE_ID`
// atomic that other unit tests in this crate assert on.
