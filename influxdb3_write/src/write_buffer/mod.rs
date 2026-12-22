//! Implementation of an in-memory buffer for writes that persists data into a wal if it is configured.

pub mod checkpoint;
mod metrics;
pub mod persisted_files;
pub mod queryable_buffer;
pub mod table_buffer;
use influxdb3_shutdown::ShutdownToken;
use tokio::sync::{oneshot, watch::Receiver};
use trace::span::{MetaValue, SpanRecorder};
pub mod validator;

use crate::{
    BufferedWriteRequest, Bufferer, ChunkContainer, ChunkFilter, DistinctCacheManager,
    LastCacheManager, ParquetFile, PersistedSnapshot, PersistedSnapshotCheckpointVersion,
    PersistedSnapshotVersion, Precision, WriteBuffer, WriteLineError,
    chunk::ParquetChunk,
    persister::{Persister, PersisterError},
    write_buffer::{
        checkpoint::year_month_from_timestamp_ms, persisted_files::PersistedFiles,
        queryable_buffer::QueryableBuffer, validator::WriteValidator,
    },
};
use async_trait::async_trait;
use data_types::{ChunkId, ChunkOrder, ColumnType};
use datafusion::{
    catalog::Session, common::DataFusionError, datasource::object_store::ObjectStoreUrl,
};
use influxdb3_cache::{
    distinct_cache::{self, DistinctCacheProvider},
    parquet_cache::CacheRequest,
};
use influxdb3_cache::{
    last_cache::{self, LastCacheProvider},
    parquet_cache::ParquetCacheOracle,
};
use influxdb3_catalog::{
    CatalogError,
    catalog::{Catalog, DatabaseSchema, INTERNAL_DB_NAME, Prompt, TableDefinition},
};
use influxdb3_id::{DbId, TableId};
use influxdb3_types::{DatabaseName, DatabaseNameError};
use influxdb3_wal::{
    SnapshotSequenceNumber, Wal, WalConfig, WalFileNotifier, WalOp,
    object_store::{CreateWalObjectStoreArgs, WalObjectStore},
};
use iox_query::{
    QueryChunk,
    chunk_statistics::{NoColumnRanges, create_chunk_statistics},
    exec::SessionContextIOxExt,
};
use iox_time::{Time, TimeProvider};
use metric::Registry;
use metrics::WriteMetrics;
use object_store::{ObjectMeta, ObjectStore, path::Path as ObjPath};
use observability_deps::tracing::{debug, info, trace, warn};
use parquet_file::storage::DataSourceExecInput;
use queryable_buffer::QueryableBufferArgs;
use schema::{Schema, sort::SortKey};
use std::{
    borrow::Borrow,
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
    time::Duration,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("line protocol parse failed: {}", .0.error_message)]
    ParseError(WriteLineError),

    #[error("incoming write was empty")]
    EmptyWrite,

    #[error("column type mismatch for column {name}: existing: {existing:?}, new: {new:?}")]
    ColumnTypeMismatch {
        name: String,
        existing: ColumnType,
        new: ColumnType,
    },

    #[error("catalog update error: {0}")]
    CatalogUpdateError(#[from] CatalogError),

    #[error("error from persister: {0}")]
    PersisterError(#[from] PersisterError),

    #[error("corrupt load state: {0}")]
    CorruptLoadState(String),

    #[error("database name error: {0}")]
    DatabaseNameError(#[from] DatabaseNameError),

    #[error("error from table buffer: {0}")]
    TableBufferError(#[from] table_buffer::Error),

    #[error("error in last cache: {0}")]
    LastCacheError(#[from] last_cache::Error),

    #[error("database not found {db_name:?}")]
    DatabaseNotFound { db_name: String },

    #[error("table not found {table_name:?} in db {db_name:?}")]
    TableNotFound { db_name: String, table_name: String },

    #[error("tried accessing database that does not exist")]
    DbDoesNotExist,

    #[error("tried creating database named '{0}' that already exists")]
    DatabaseExists(String),

    #[error("cannot write to soft-deleted database '{0}' - it is marked for deletion")]
    DatabaseDeleted(String),

    #[error("tried accessing table that do not exist")]
    TableDoesNotExist,

    #[error("table '{db_name}.{table_name}' already exists")]
    TableAlreadyExists {
        db_name: Arc<str>,
        table_name: Arc<str>,
    },

    #[error("tried accessing column with name ({0}) that does not exist")]
    ColumnDoesNotExist(String),

    #[error(
        "updating catalog on delete of last cache failed, you will need to delete the cache \
        again on server restart"
    )]
    DeleteLastCache(#[source] CatalogError),

    #[error("error from wal: {0}")]
    WalError(#[from] influxdb3_wal::Error),

    #[error("error in distinct value cache: {0}")]
    DistinctCacheError(#[from] distinct_cache::ProviderError),

    #[error("cannot write to a compactor-only server")]
    NoWriteInCompactorOnly,

    #[error("error: {0}")]
    AnyhowError(#[from] anyhow::Error),

    #[error("write not allowed on internal database")]
    InternalDbWriteNotAllowed,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug)]
pub struct WriteRequest<'a> {
    pub db_name: DatabaseName,
    pub line_protocol: &'a str,
    pub default_time: u64,
}

struct WriteLpInner<'a> {
    db_name: DatabaseName,
    lp: &'a str,
    ingest_time: Time,
    accept_partial: bool,
    precision: Precision,
    no_sync: bool,
    allow_internal_db: bool,
}

#[derive(Debug)]
pub struct WriteBufferImpl {
    catalog: Arc<Catalog>,
    persister: Arc<Persister>,
    // NOTE(trevor): the parquet cache interface may be used to register other cache
    // requests from the write buffer, e.g., during query...
    parquet_cache: Option<Arc<dyn ParquetCacheOracle>>,
    persisted_files: Arc<PersistedFiles>,
    buffer: Arc<QueryableBuffer>,
    wal_config: WalConfig,
    wal: Arc<dyn Wal>,
    time_provider: Arc<dyn TimeProvider>,
    metrics: WriteMetrics,
    distinct_cache: Arc<DistinctCacheProvider>,
    last_cache: Arc<LastCacheProvider>,
    /// The number of files we will accept for a query
    query_file_limit: usize,
    /// Watermarks observed during the initial shared-inventory load so a
    /// downstream poller can resume polling without re-fetching every entry.
    initial_wal_watermarks: std::collections::HashMap<String, u64>,
    initial_wal_file_watermarks: std::collections::HashMap<String, u64>,
    initial_compaction_watermark: Option<String>,
}

/// The maximum number of snapshots to load on start
pub const N_SNAPSHOTS_TO_LOAD_ON_START: NonZeroU64 = NonZeroU64::new(1_000).unwrap();

#[derive(Debug)]
pub struct WriteBufferImplArgs {
    pub persister: Arc<Persister>,
    pub catalog: Arc<Catalog>,
    pub last_cache: Arc<LastCacheProvider>,
    pub distinct_cache: Arc<DistinctCacheProvider>,
    pub time_provider: Arc<dyn TimeProvider>,
    pub executor: Arc<iox_query::exec::Executor>,
    pub wal_config: WalConfig,
    pub parquet_cache: Option<Arc<dyn ParquetCacheOracle>>,
    pub metric_registry: Arc<Registry>,
    pub snapshotted_wal_files_to_keep: u64,
    pub query_file_limit: Option<usize>,
    pub n_snapshots_to_load_on_start: NonZeroU64,
    pub shutdown: ShutdownToken,
    pub wal_replay_concurrency_limit: usize,
    pub parquet_snapshot_concurrency_limit: NonZeroUsize,
    /// Set in multi-node deployments so WAL-driven snapshots are also published
    /// to a globally-readable namespace. `None` keeps legacy single-node
    /// behavior (per-node snapshot prefix only).
    pub shared_inventory: Option<crate::shared_inventory::SharedInventory>,
}

impl WriteBufferImpl {
    pub async fn new(
        WriteBufferImplArgs {
            persister,
            catalog,
            last_cache,
            distinct_cache,
            time_provider,
            executor,
            wal_config,
            parquet_cache,
            metric_registry,
            snapshotted_wal_files_to_keep,
            query_file_limit,
            n_snapshots_to_load_on_start,
            shutdown,
            wal_replay_concurrency_limit,
            parquet_snapshot_concurrency_limit,
            shared_inventory,
        }: WriteBufferImplArgs,
    ) -> Result<Arc<Self>> {
        // A node without the shared inventory finds its gen1 files only in its
        // own snapshots and checkpoints, so it loads all of both. Checkpoints
        // can have gaps, and a part of the snapshots is not enough: files that
        // were never compacted would be left out, and queries would miss their
        // rows without an error. Other nodes get all files from the shared
        // inventory below.
        let load_all = shared_inventory.is_none();
        let n_snapshots_to_load = if load_all {
            usize::MAX
        } else {
            n_snapshots_to_load_on_start.get() as usize
        };

        // Calculate sequence cutoff based on n_snapshots_to_load_on_start
        let sequence_cutoff = if load_all {
            None
        } else {
            match persister.get_latest_snapshot_sequence().await {
                Ok(Some(latest)) => {
                    let cutoff = latest
                        .as_u64()
                        .saturating_sub(n_snapshots_to_load_on_start.get());
                    Some(SnapshotSequenceNumber::new(cutoff))
                }
                Ok(None) => None,
                Err(e) => {
                    warn!(%e, "Failed to get latest snapshot sequence, loading all checkpoints");
                    None
                }
            }
        };

        // Try to load from checkpoints first for faster startup
        let checkpoint_paths = match persister
            .list_latest_checkpoints_per_month(sequence_cutoff)
            .await
        {
            Ok(paths) => paths,
            Err(e) => {
                warn!(
                    %e,
                    "Failed to list checkpoints, falling back to snapshot loading. \
                     This may result in slower startup."
                );
                Vec::new()
            }
        };

        let (persisted_files, last_wal_sequence_number, last_snapshot_sequence_number) =
            if !checkpoint_paths.is_empty() {
                // Load checkpoints and any snapshots newer than the checkpoints
                info!(
                    checkpoint_count = checkpoint_paths.len(),
                    "Loading from checkpoints for faster startup"
                );

                let checkpoints = persister
                    .load_checkpoints(checkpoint_paths)
                    .await?
                    .into_iter()
                    .map(|cpv| match cpv {
                        PersistedSnapshotCheckpointVersion::V1(cp) => cp,
                    })
                    .collect::<Vec<_>>();

                // Warm the persister's checkpoint cache with the current month's checkpoint
                // This enables incremental updates during this server session
                {
                    let current_month =
                        year_month_from_timestamp_ms(time_provider.now().timestamp_millis());
                    if let Some(current_month_checkpoint) =
                        checkpoints.iter().find(|c| c.year_month == current_month)
                    {
                        persister.warm_checkpoint_cache(current_month_checkpoint.clone());
                    }
                }

                // Load the snapshots newer than the checkpoints, or all of them
                let max_checkpoint_snapshot_seq = checkpoints
                    .iter()
                    .map(|c| c.last_snapshot_sequence_number)
                    .max();
                let additional_snapshots = match max_checkpoint_snapshot_seq {
                    Some(max_seq) if !load_all => {
                        persister
                            .load_snapshots_after(max_seq, n_snapshots_to_load)
                            .await?
                    }
                    _ => persister.load_snapshots(n_snapshots_to_load).await?,
                };
                let additional_snapshots = additional_snapshots
                    .into_iter()
                    .map(|psv| match psv {
                        PersistedSnapshotVersion::V1(ps) => ps,
                    })
                    .collect::<Vec<_>>();

                info!(
                    checkpoints_loaded = checkpoints.len(),
                    additional_snapshots = additional_snapshots.len(),
                    "Checkpoint loading complete"
                );

                // Determine last WAL/snapshot sequence from either additional snapshots or checkpoints
                let (last_wal_seq, last_snap_seq, next_file_id) =
                    if let Some(first_snap) = additional_snapshots.first() {
                        (
                            Some(first_snap.wal_file_sequence_number),
                            Some(first_snap.snapshot_sequence_number),
                            Some(first_snap.next_file_id),
                        )
                    } else if let Some(newest_checkpoint) = checkpoints
                        .iter()
                        .max_by_key(|c| c.last_snapshot_sequence_number)
                    {
                        (
                            Some(newest_checkpoint.wal_file_sequence_number),
                            Some(newest_checkpoint.last_snapshot_sequence_number),
                            newest_checkpoint.next_file_id,
                        )
                    } else {
                        (None, None, None)
                    };

                // Advance the next file ID if available
                if let Some(file_id) = next_file_id {
                    file_id.advance_next_id();
                }

                let persisted_files = Arc::new(PersistedFiles::new_from_checkpoints_and_snapshots(
                    None,
                    checkpoints,
                    additional_snapshots,
                ));

                (persisted_files, last_wal_seq, last_snap_seq)
            } else {
                // Fall back to loading snapshots directly
                debug!("No checkpoints found, loading snapshots directly");

                let persisted_snapshots = persister
                    .load_snapshots(n_snapshots_to_load)
                    .await?
                    .into_iter()
                    .map(|psv| match psv {
                        PersistedSnapshotVersion::V1(ps) => ps,
                    })
                    .collect::<Vec<PersistedSnapshot>>();

                // Wrap snapshots in Arc to share between background task and PersistedFiles
                // without cloning the entire Vec
                let persisted_snapshots = Arc::new(persisted_snapshots);

                // Build and persist checkpoints from loaded snapshots for faster future startup
                // This runs in a background task to avoid blocking server startup
                if !persisted_snapshots.is_empty() {
                    let current_month =
                        year_month_from_timestamp_ms(time_provider.now().timestamp_millis());
                    let persister_clone = Arc::clone(&persister);
                    let snapshots_for_background = Arc::clone(&persisted_snapshots);

                    tokio::spawn(async move {
                        if let Some(current_checkpoint) = persister_clone
                            .build_and_persist_checkpoints_from_snapshots(
                                &snapshots_for_background,
                                current_month,
                            )
                            .await
                        {
                            // Warm cache with current month's checkpoint for incremental updates
                            persister_clone.warm_checkpoint_cache(current_checkpoint);
                        }
                    });
                }

                let last_wal_seq = persisted_snapshots
                    .first()
                    .map(|s| s.wal_file_sequence_number);
                let last_snap_seq = persisted_snapshots
                    .first()
                    .map(|s| s.snapshot_sequence_number);

                // If we have any snapshots, advance sequential IDs from the newest one.
                if let Some(first_snapshot) = persisted_snapshots.first() {
                    first_snapshot.next_file_id.advance_next_id();
                }

                let persisted_files = Arc::new(PersistedFiles::new_from_persisted_snapshots(
                    None,
                    persisted_snapshots,
                ));

                (persisted_files, last_wal_seq, last_snap_seq)
            };
        // Load compaction manifests and replay them after WAL snapshots so their
        // `removed_files` correctly cancel inputs that the WAL snapshots added.
        // Compaction manifests don't drive WAL/snapshot sequence numbers.
        // Fail startup when any manifest can't be loaded: without its `removed_files`
        // the compactor re-compacts inputs it already replaced and duplicates rows.
        for snapshot in persister.load_compaction_snapshots().await? {
            persisted_files.add_persisted_snapshot_files(snapshot);
        }

        // Multi-node: also fold every peer's published WAL snapshots plus
        // checkpoint-pruned compaction manifests from the shared inventory.
        // Order: per-node first, then global, so global `removed_files` reach
        // entries the per-node load already added.
        let mut initial_wal_watermarks: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();
        let mut initial_wal_file_watermarks: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();
        let mut initial_compaction_watermark: Option<String> = None;
        if let Some(inv) = &shared_inventory {
            match inv.load_full_state().await {
                Ok(loaded) => {
                    initial_wal_watermarks = loaded.wal_watermarks.clone();
                    initial_wal_file_watermarks = loaded.wal_file_watermarks.clone();
                    initial_compaction_watermark = loaded.compaction_watermark.clone();
                    // Seed tombstones before folding so a re-listed gen1 file
                    // whose removal sits below the checkpoint high-water is
                    // suppressed rather than resurrected as a phantom ref.
                    persisted_files.seed_tombstones(
                        loaded.tombstones.clone(),
                        loaded.compaction_tombstones.clone(),
                    );
                    for snapshot in loaded.flatten() {
                        persisted_files.add_persisted_snapshot_files(snapshot);
                    }
                }
                Err(e) => {
                    warn!(
                        %e, "failed to load shared inventory at startup; \
                             only local node's data will be visible"
                    );
                }
            }
        }

        // A checkpoint written before `next_file_id` existed carries none, so the loaded files
        // also bound the counter: a reused id would lose deduplication to an older file.
        if let Some(next_file_id) = persisted_files.next_file_id() {
            next_file_id.advance_next_id();
        }
        let queryable_buffer = Arc::new(QueryableBuffer::new(QueryableBufferArgs {
            executor,
            catalog: Arc::clone(&catalog),
            persister: Arc::clone(&persister),
            last_cache_provider: Arc::clone(&last_cache),
            distinct_cache_provider: Arc::clone(&distinct_cache),
            persisted_files: Arc::clone(&persisted_files),
            parquet_cache: parquet_cache.clone(),
            parquet_snapshot_concurrency_limit,
            shared_inventory: shared_inventory.clone(),
        }));

        // create the wal instance, which will replay into the queryable buffer and start
        // the background flush task.
        trace!(
            ?last_wal_sequence_number,
            ?last_snapshot_sequence_number,
            "WriteBufferImpl::new: creating WalObjectStore"
        );
        let wal = WalObjectStore::new(CreateWalObjectStoreArgs {
            time_provider: Arc::clone(&time_provider),
            object_store: persister.object_store(),
            node_identifier_prefix: persister.node_identifier_prefix(),
            file_notifier: Arc::clone(&queryable_buffer) as Arc<dyn WalFileNotifier>,
            config: wal_config,
            last_wal_sequence_number,
            last_snapshot_sequence_number,
            snapshotted_wal_files_to_keep,
            shutdown,
            wal_replay_concurrency_limit,
            metric_registry: Arc::clone(&metric_registry),
        })
        .await?;

        let result = Arc::new(Self {
            catalog,
            parquet_cache,
            persister,
            wal_config,
            wal,
            time_provider,
            distinct_cache,
            last_cache,
            persisted_files,
            buffer: queryable_buffer,
            metrics: WriteMetrics::new(&metric_registry),
            query_file_limit: query_file_limit.unwrap_or(432),
            initial_wal_watermarks,
            initial_wal_file_watermarks,
            initial_compaction_watermark,
        });
        Ok(result)
    }

    pub fn wal(&self) -> Arc<dyn Wal> {
        Arc::clone(&self.wal)
    }

    pub fn persisted_files(&self) -> Arc<PersistedFiles> {
        Arc::clone(&self.persisted_files)
    }

    /// Watermarks captured during the initial shared-inventory load. Used by
    /// the inventory poller as its starting cursors so it doesn't re-fetch
    /// entries already folded into `PersistedFiles`.
    pub fn initial_wal_watermarks(&self) -> std::collections::HashMap<String, u64> {
        self.initial_wal_watermarks.clone()
    }

    /// Highest WAL file sequence per writer covered by the snapshots folded at
    /// boot. The querier seeds its WAL tail with these so it skips WAL files
    /// that are already persisted.
    pub fn initial_wal_file_watermarks(&self) -> std::collections::HashMap<String, u64> {
        self.initial_wal_file_watermarks.clone()
    }

    pub fn initial_compaction_watermark(&self) -> Option<String> {
        self.initial_compaction_watermark.clone()
    }

    async fn write_lp(
        &self,
        db_name: DatabaseName,
        lp: &str,
        ingest_time: Time,
        accept_partial: bool,
        precision: Precision,
        no_sync: bool,
    ) -> Result<BufferedWriteRequest> {
        self.write_lp_inner(WriteLpInner {
            db_name,
            lp,
            ingest_time,
            accept_partial,
            precision,
            no_sync,
            allow_internal_db: false,
        })
        .await
    }

    async fn write_internal_lp(
        &self,
        lp: &str,
        ingest_time: Time,
        accept_partial: bool,
        precision: Precision,
        no_sync: bool,
    ) -> Result<BufferedWriteRequest> {
        self.write_lp_inner(WriteLpInner {
            db_name: DatabaseName::new(INTERNAL_DB_NAME).expect("internal database name is valid"),
            lp,
            ingest_time,
            accept_partial,
            precision,
            no_sync,
            allow_internal_db: true,
        })
        .await
    }

    async fn write_lp_inner(&self, request: WriteLpInner<'_>) -> Result<BufferedWriteRequest> {
        let WriteLpInner {
            db_name,
            lp,
            ingest_time,
            accept_partial,
            precision,
            no_sync,
            allow_internal_db,
        } = request;

        debug!("write_lp to {} in writebuffer", db_name);

        // NOTE(trevor/catalog-refactor): should there be some retry limit or timeout?
        loop {
            if !allow_internal_db && db_name.as_str() == INTERNAL_DB_NAME {
                return Err(Error::InternalDbWriteNotAllowed);
            }

            // validated lines will update the in-memory catalog, ensuring that all write operations
            // past this point will be infallible
            let result = match WriteValidator::initialize(db_name.clone(), self.catalog())?
                .v1_parse_lines_and_catalog_updates(lp, accept_partial, ingest_time, precision)?
                .commit_catalog_changes()
                .await?
            {
                Prompt::Success(r) => r.convert_lines_to_buffer(self.wal_config.gen1_duration),
                Prompt::Retry(_) => {
                    debug!("retrying write_lp after attempted commit");
                    continue;
                }
            };

            // Only buffer to the WAL if there are actually writes in the batch; it
            // is possible to get empty writes with `accept_partial`:
            if result.line_count > 0 {
                let ops = vec![WalOp::Write(result.valid_data)];

                if no_sync {
                    self.wal.write_ops_unconfirmed(ops).await?;
                } else {
                    // write to the wal. Behind the scenes the ops get buffered in memory and once a second (or
                    // whatever the configured wal flush interval is set to) the buffer is flushed and all the
                    // data is persisted into a single wal file in the configured object store. Then the
                    // contents are sent to the configured notifier, which in this case is the queryable buffer.
                    // Thus, after this returns, the data is both durable and queryable.
                    self.wal.write_ops(ops).await?;
                }
            }

            if result.line_count == 0 && result.errors.is_empty() {
                return Err(Error::EmptyWrite);
            }

            // record metrics for lines written, rejected, and bytes written
            self.metrics.record_lines(result.line_count as u64);
            self.metrics
                .record_lines_rejected(result.errors.len() as u64);
            self.metrics.record_bytes(result.valid_bytes_count);

            break Ok(BufferedWriteRequest {
                db_name,
                invalid_lines: result.errors,
                line_count: result.line_count,
                field_count: result.field_count,
                index_count: result.index_count,
            });
        }
    }

    fn get_table_chunks(
        &self,
        db_schema: Arc<DatabaseSchema>,
        table_def: Arc<TableDefinition>,
        filter: &ChunkFilter<'_>,
        projection: Option<&Vec<usize>>,
        ctx: &dyn Session,
    ) -> Result<Vec<Arc<dyn QueryChunk>>, DataFusionError> {
        let span_ctx = ctx.span_ctx().map(|span| span.child("table_chunks"));
        let mut recorder = SpanRecorder::new(span_ctx);

        let (mut chunks, parquet_files) = self.buffer.get_table_chunks_and_parquet_files(
            Arc::clone(&db_schema),
            Arc::clone(&table_def),
            filter,
            projection,
            ctx,
        )?;
        let num_chunks_from_buffer = chunks.len();
        recorder.set_metadata(
            "buffer_chunks",
            MetaValue::Int(num_chunks_from_buffer as i64),
        );

        let num_parquet_files_needed = parquet_files.len();
        recorder.set_metadata(
            "parquet_files",
            MetaValue::Int(num_parquet_files_needed as i64),
        );

        if parquet_files.len() > self.query_file_limit {
            return Err(DataFusionError::External(
                format!(
                    "Query would scan {} Parquet files, exceeding the file limit. \
                     InfluxDB 3 Core caps file access to prevent performance degradation \
                     and memory issues. Use a narrower time range, or increase the limit \
                     with --query-file-limit (this may cause slower queries or instability).\n\n\
                     To remove this limitation, upgrade to InfluxDB 3 Enterprise, which \
                     automatically compacts files for efficient querying across any time range. \
                     Free for non-commercial and home use, and free trials for commercial \
                     evaluation: https://www.influxdata.com/downloads",
                    self.query_file_limit
                )
                .into(),
            ));
        }

        if let Some(parquet_cache) = &self.parquet_cache {
            let num_files_already_in_cache = parquet_files
                .iter()
                .filter(|f| {
                    parquet_cache
                        .in_cache(&ObjPath::parse(&f.path).expect("obj path should be parseable"))
                })
                .count();

            recorder.set_metadata(
                "parquet_files_already_in_cache",
                MetaValue::Int(num_files_already_in_cache as i64),
            );
            debug!(
                num_chunks_from_buffer,
                num_parquet_files_needed, num_files_already_in_cache, "query chunks breakdown"
            );
        } else {
            debug!(
                num_chunks_from_buffer,
                num_parquet_files_needed, "query chunks breakdown (cache disabled)"
            );
        }

        // Although this sends a cache request, it does not mean all these
        // files will be cached. This depends on parquet cache's capacity
        // and whether these files are recent enough
        cache_parquet_files(self.parquet_cache.clone(), &parquet_files);

        for (chunk_order, parquet_file) in (chunks.len() as i64..).zip(parquet_files.iter()) {
            let parquet_chunk = parquet_chunk_from_file(
                parquet_file,
                &table_def.schema,
                self.persister.object_store_url().clone(),
                self.persister.object_store(),
                chunk_order,
                // Files are persisted/compacted sorted by the table sort key, so
                // declaring it lets the query merge them instead of re-sorting.
                (!table_def.sort_key.is_empty()).then(|| table_def.sort_key.clone()),
            );

            chunks.push(Arc::new(parquet_chunk));
        }

        Ok(chunks)
    }

    #[cfg(test)]
    fn get_table_chunks_from_buffer_only(
        &self,
        database_name: &str,
        table_name: &str,
        filter: &ChunkFilter<'_>,
        projection: Option<&Vec<usize>>,
        ctx: &dyn Session,
    ) -> Vec<Arc<dyn QueryChunk>> {
        let db_schema = self.catalog.db_schema(database_name).unwrap();
        let table_def = db_schema.table_definition(table_name).unwrap();
        self.buffer
            .get_table_chunks(db_schema, table_def, filter, projection, ctx)
            .unwrap()
    }
}

pub fn cache_parquet_files<T: AsRef<ParquetFile>>(
    parquet_cache: Option<Arc<dyn ParquetCacheOracle>>,
    parquet_files: &[T],
) {
    if let Some(parquet_cache) = parquet_cache {
        let all_cache_notifiers: Vec<oneshot::Receiver<()>> = parquet_files
            .iter()
            .map(|file| {
                // When datafusion tries to fetch this file we'll have cache in "Fetching" state.
                // There is a slim chance that this request hasn't been processed yet, then we
                // could incur extra GET req to populate the cache. Having a transparent
                // cache might be handy for this case.
                let f: &ParquetFile = file.borrow().as_ref();
                let (cache_req, receiver) = CacheRequest::create_eventual_mode_cache_request(
                    crate::paths::stored_object_path(&f.path),
                    Some(f.timestamp_min_max()),
                );
                parquet_cache.register(cache_req);
                receiver
            })
            .collect();
        // there's no explicit await on these receivers - we're only letting parquet cache know
        // this file can be cached if it meets cache's policy.
        debug!(len = ?all_cache_notifiers.len(), "num parquet file cache requests created");
    }
}

pub fn parquet_chunk_from_file(
    parquet_file: &ParquetFile,
    table_schema: &Schema,
    object_store_url: ObjectStoreUrl,
    object_store: Arc<dyn ObjectStore>,
    chunk_order: i64,
    // Sort key the file's rows are physically ordered by. Persist
    // (`sort_dedupe_persist`) and compaction both sort by the table sort key
    // (series key + time) via `ReorgPlanner` before writing, so declaring it
    // here lets DataFusion merge the already-sorted files for de-duplication
    // instead of fully re-sorting every row. New series-key columns are only
    // ever appended (before `time`) and are constant-null in older files, so an
    // older file stays correctly ordered under a later, longer sort key.
    sort_key: Option<SortKey>,
) -> ParquetChunk {
    let partition_id = crate::chunk::query_chunk_partition_id();

    let chunk_stats = create_chunk_statistics(
        Some(parquet_file.row_count as usize),
        table_schema,
        Some(parquet_file.timestamp_min_max()),
        &NoColumnRanges,
    );

    let location = ObjPath::parse(&parquet_file.path).expect("path should be parseable");

    let parquet_exec = DataSourceExecInput {
        object_store_url,
        object_meta: ObjectMeta {
            location,
            last_modified: Default::default(),
            size: parquet_file.size_bytes,
            e_tag: None,
            version: None,
        },
        object_store,
    };

    ParquetChunk {
        schema: table_schema.clone(),
        stats: Arc::new(chunk_stats),
        partition_id,
        sort_key,
        id: ChunkId::new(),
        chunk_order: ChunkOrder::new(chunk_order),
        parquet_exec,
        may_contain_pk_duplicates: false,
    }
}

#[async_trait]
impl Bufferer for WriteBufferImpl {
    async fn write_lp(
        &self,
        database: DatabaseName,
        lp: &str,
        ingest_time: Time,
        accept_partial: bool,
        precision: Precision,
        no_sync: bool,
    ) -> Result<BufferedWriteRequest> {
        self.write_lp(
            database,
            lp,
            ingest_time,
            accept_partial,
            precision,
            no_sync,
        )
        .await
    }

    async fn write_internal_lp(
        &self,
        lp: &str,
        ingest_time: Time,
        accept_partial: bool,
        precision: Precision,
        no_sync: bool,
    ) -> Result<BufferedWriteRequest> {
        WriteBufferImpl::write_internal_lp(
            self,
            lp,
            ingest_time,
            accept_partial,
            precision,
            no_sync,
        )
        .await
    }

    fn catalog(&self) -> Arc<Catalog> {
        Arc::clone(&self.catalog)
    }

    fn wal(&self) -> Arc<dyn Wal> {
        Arc::clone(&self.wal)
    }

    fn parquet_files_filtered(
        &self,
        db_id: DbId,
        table_id: TableId,
        filter: &ChunkFilter<'_>,
    ) -> Vec<ParquetFile> {
        self.buffer.persisted_parquet_files(db_id, table_id, filter)
    }

    fn watch_persisted_snapshots(&self) -> Receiver<Option<PersistedSnapshotVersion>> {
        self.buffer.persisted_snapshot_notify_rx()
    }
}

impl ChunkContainer for WriteBufferImpl {
    fn get_table_chunks(
        &self,
        db_schema: Arc<DatabaseSchema>,
        table_def: Arc<TableDefinition>,
        filter: &ChunkFilter<'_>,
        projection: Option<&Vec<usize>>,
        ctx: &dyn Session,
    ) -> crate::Result<Vec<Arc<dyn QueryChunk>>, DataFusionError> {
        self.get_table_chunks(db_schema, table_def, filter, projection, ctx)
    }
}

#[async_trait::async_trait]
impl DistinctCacheManager for WriteBufferImpl {
    fn distinct_cache_provider(&self) -> Arc<DistinctCacheProvider> {
        Arc::clone(&self.distinct_cache)
    }
}

#[async_trait::async_trait]
impl LastCacheManager for WriteBufferImpl {
    fn last_cache_provider(&self) -> Arc<LastCacheProvider> {
        Arc::clone(&self.last_cache)
    }
}

impl WriteBuffer for WriteBufferImpl {
    fn persisted_files(&self) -> Arc<dyn std::any::Any + Send + Sync> {
        Arc::clone(&self.persisted_files) as Arc<dyn std::any::Any + Send + Sync>
    }
}

/// Periodically force a snapshot when the buffer is over
/// `memory_threshold_bytes`, or when the oldest un-snapshotted WAL data is
/// older than `max_unsnapshotted_age`.
///
/// Snapshots otherwise trigger only on the number of WAL periods, checked
/// only when a flush has something to write, so a node receiving a trickle
/// of writes — or none — can hold hours of data in RAM and WAL before its
/// period count is reached. The age bound caps that wait, independent of
/// write arrival (influxdb_pro#4078).
pub async fn check_mem_and_force_snapshot_loop(
    write_buffer: Arc<WriteBufferImpl>,
    memory_threshold_bytes: usize,
    max_unsnapshotted_age: Duration,
    check_interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(check_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            check_mem_and_force_snapshot(
                &write_buffer,
                memory_threshold_bytes,
                max_unsnapshotted_age,
            )
            .await;
        }
    })
}

async fn check_mem_and_force_snapshot(
    write_buffer: &Arc<WriteBufferImpl>,
    memory_threshold_bytes: usize,
    max_unsnapshotted_age: Duration,
) {
    let current_buffer_size_bytes = write_buffer.buffer.get_total_size_bytes();
    write_buffer
        .metrics
        .set_wal_buffer_size_bytes(current_buffer_size_bytes as u64);
    debug!(
        current_buffer_size_bytes,
        memory_threshold_bytes, "checking buffer size and snapshotting"
    );

    if current_buffer_size_bytes >= memory_threshold_bytes {
        warn!(
            current_buffer_size_bytes,
            memory_threshold_bytes, "forcing snapshot as buffer size > mem threshold"
        );
        force_snapshot(&write_buffer.wal).await;
        return;
    }

    if let Some(since) = write_buffer.wal.unsnapshotted_since().await
        && let Some(age) = write_buffer
            .time_provider
            .now()
            .checked_duration_since(since)
        && age >= max_unsnapshotted_age
    {
        info!(
            unsnapshotted_age_secs = age.as_secs(),
            max_unsnapshotted_age_secs = max_unsnapshotted_age.as_secs(),
            "forcing snapshot as un-snapshotted WAL data is older than the maximum age"
        );
        force_snapshot(&write_buffer.wal).await;
    }
}

/// Force a snapshot and clean up its WAL files in the background.
async fn force_snapshot(wal: &Arc<dyn Wal>) {
    let cleanup_after_snapshot = wal.force_flush_buffer().await;

    // handle snapshot cleanup outside of the flush loop
    if let Some((snapshot_complete, snapshot_info, snapshot_permit)) = cleanup_after_snapshot {
        let snapshot_wal = Arc::clone(wal);
        tokio::spawn(async move {
            let snapshot_details = snapshot_complete.await.expect("snapshot failed");
            assert_eq!(snapshot_info, snapshot_details);

            snapshot_wal
                .cleanup_snapshot(snapshot_info, snapshot_permit)
                .await;
        });
    }
}

#[cfg(test)]
mod tests;
