//! Entrypoint for InfluxDB 3 Core Server

use crate::commands::create::token::AdminTokenFile;
use anyhow::{Context, bail};
use cli_types::MaxConcurrentQueries;
use futures::{FutureExt, future::FusedFuture, pin_mut};
use influxdb3_authz::{TokenAuthenticator, TokenAuthenticatorAndAuthorizer};
use influxdb3_cache::{
    distinct_cache::DistinctCacheProvider,
    last_cache::{self, LastCacheProvider},
    parquet_cache::create_cached_obj_store_and_oracle,
};
use influxdb3_catalog::{
    CatalogError, catalog::Catalog, catalog::CatalogArgs, catalog::CatalogLimits,
    catalog::PluginType, catalog::SHARED_CATALOG_PREFIX,
};
use influxdb3_clap_blocks::plugins::{PackageManager, PluginTriggerType, ProcessingEngineConfig};
use influxdb3_clap_blocks::{
    datafusion::IoxQueryDatafusionConfig,
    memory_size::{LegacyMemorySizeMb, LenientByteSize, MemorySizeMb},
    object_store::ObjectStoreConfig,
    socket_addr::SocketAddr,
    tokio::TokioDatafusionConfig,
};
use influxdb3_process::{
    INFLUXDB3_GIT_HASH, INFLUXDB3_VERSION, PROCESS_START_TIME, PROCESS_UUID_STR, ProcessUuidGetter,
    ProcessUuidWrapper,
};
use influxdb3_processing_engine::environment::{
    self, DisabledManager, DisabledPackageManager, PipManager, PythonEnvironmentManager,
    list_installed_packages,
};
use influxdb3_processing_engine::plugins::ProcessingEngineEnvironmentManager;
use influxdb3_processing_engine::{
    ProcessingEngineManagerImpl, ProcessingEngineManagerOptions, query::InProcessQueryEndpoint,
    write::InProcessWriteEndpoint,
};
use influxdb3_processing_engine_telemetry::{
    setup_plugin_trigger_invocation_registry, setup_plugin_trigger_invocation_telemetry,
};
use influxdb3_query_executor::{CreateQueryExecutorArgs, QueryExecutorImpl};
use influxdb3_server::http::HttpApi;
#[cfg(all(unix, feature = "operator_socket"))]
use influxdb3_server::http::route_operator_request;
use influxdb3_server::startup_probe::StartupProbe;
use influxdb3_server::{
    CommonServerState, CreateServerArgs, Server, serve, serve_admin_token_recovery_endpoint,
};
use influxdb3_shutdown::{
    EXECUTOR_SHUTDOWN_TIMEOUT, ShutdownManager, ShutdownToken, wait_for_signal,
};
use influxdb3_sys_events::SysEventStore;
use influxdb3_telemetry::{
    MetricsError, PluginTriggerInvocationMetrics, ProcessingEngineMetrics,
    PythonEnvironmentMetrics, ServeInvocationMethod, StorageEngineType,
    store::{CreateTelemetryStoreArgs, TelemetryStore},
};
use influxdb3_wal::{Gen1Duration, WalConfig};
use influxdb3_write::table_index_cache::TableIndexCache;
use influxdb3_write::{
    WriteBuffer, deleter,
    persister::Persister,
    retention_period_handler::RetentionPeriodHandler,
    table_index_cache::TableIndexCacheConfig,
    write_buffer::{
        WriteBufferImpl, WriteBufferImplArgs, check_mem_and_force_snapshot_loop,
        persisted_files::PersistedFiles,
    },
};
use iox_query::exec::{DedicatedExecutor, Executor, ExecutorConfig, PerQueryMemoryPoolConfig};
use iox_time::{SystemProvider, TimeProvider};
use metric::{Metric, Registry, U64Gauge};
use object_store::ObjectStore;
use object_store_metrics::ObjectStoreMetrics;
use object_store_utils::SelfVerifyingCreateStore;
use observability_deps::tracing::*;
use panic_logging::SendPanicsToTracing;
use parquet_file::storage::{ParquetStorage, StorageId};
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::{
    env,
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
    time::Duration,
};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::time::Instant;
use tokio_rustls::rustls::{SupportedProtocolVersion, version::TLS12, version::TLS13};
use tokio_util::sync::CancellationToken;
use trace_exporters::TracingConfig;
use trace_http::ctx::TraceHeaderParser;
use trogging::cli::LoggingConfig;

use crate::commands::common::warn_use_of_deprecated_env_vars;

use super::helpers::DisableAuthzList;

#[cfg(all(feature = "jemalloc_replacing_malloc", not(target_env = "msvc")))]
mod jemalloc;

/// The default name of the influxdb data directory
pub const DEFAULT_DATA_DIRECTORY_NAME: &str = ".influxdb3";

/// The default bind address for the HTTP API.
pub const DEFAULT_HTTP_BIND_ADDR: &str = "0.0.0.0:8181";

/// The default bind address for admin token recovery HTTP API.
pub const DEFAULT_ADMIN_TOKEN_RECOVERY_BIND_ADDR: &str = "127.0.0.1:8182";

pub const DEFAULT_TELEMETRY_ENDPOINT: &str = "https://telemetry.v3.influxdata.com";

const MIN_SNAPSHOTS_TO_LOAD_ON_START: u64 = 100;

mod cli_params;
#[cfg(test)]
mod tests;

#[derive(Debug, Error)]
pub enum Error {
    #[error("Cannot parse object store config: {0}")]
    ObjectStoreParsing(#[from] influxdb3_clap_blocks::object_store::ParseError),

    #[error("Tracing config error: {0}")]
    TracingConfig(#[from] trace_exporters::Error),

    #[error("Error initializing tokio runtime: {0}")]
    TokioRuntime(#[source] std::io::Error),

    #[error("Failed to bind address")]
    BindAddress(#[source] std::io::Error),

    #[error("Server error: {0}")]
    Server(#[source] influxdb3_server::Error),

    #[error("Token error: {0}")]
    TokenError(CatalogError),

    #[error("Write buffer error: {0}")]
    WriteBuffer(#[from] influxdb3_write::write_buffer::Error),

    #[error("invalid token: {0}")]
    InvalidToken(#[from] hex::FromHexError),

    #[error("failed to initialize write buffer: {0:?}")]
    WriteBufferInit(#[source] anyhow::Error),

    #[error("failed to initialize catalog: {0}")]
    InitializeCatalog(#[source] CatalogError),

    #[error("invalid --migration-token-permissions: {0}")]
    MigrationTokenPermissions(String),

    #[error("catalog error: {0}")]
    Catalog(#[from] CatalogError),

    #[error("failed to initialize last cache: {0}")]
    InitializeLastCache(#[source] last_cache::Error),

    #[error("failed to initialize distinct cache: {0:#}")]
    InitializeDistinctCache(#[source] influxdb3_cache::distinct_cache::ProviderError),

    #[error("lost backend")]
    LostBackend,

    #[error("lost HTTP/gRPC service")]
    LostHttpGrpc,

    #[error("lost operator socket service")]
    LostOperatorSocket,

    #[error("operator socket error: {0}")]
    OperatorSocket(#[source] influxdb3_operator_socket::Error),

    #[error("lost admin token recovery service")]
    LostAdminTokenRecovery,

    #[error("tls requires both a cert and a key file to be passed in to work")]
    NoCertOrKeyFile,

    #[error("table cache index initialization failed: {0}")]
    TableIndexCacheInitialization(
        #[source] influxdb3_write::table_index_cache::TableIndexCacheError,
    ),

    #[error(
        "environment variable {0} (named by --node-id-from-env / INFLUXDB3_NODE_ID_FROM_ENV) \
        must be set to a valid node id"
    )]
    NodeIdEnvVarMissing(String),

    #[error(
        "Python environment initialization failed: {0}\nPlease ensure Python and pip package manager is installed"
    )]
    PythonEnvironmentInitialization(
        #[source] influxdb3_processing_engine::environment::PluginEnvironmentError,
    ),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

// variable name and migration message tuples
const DEPRECATED_ENV_VARS: &[(&str, &str)] = &[(
    "INFLUXDB3_PARQUET_MEM_CACHE_SIZE_MB",
    "use INFLUXDB3_FILE_CACHE_SIZE instead, with a unit suffix (e.g. 500mb) or a percentage",
)];

/// Role this server process plays.
///
/// `All` is the legacy single-node mode and the default. The split modes let
/// an operator scale ingest, compaction, and query independently against a
/// shared object store bucket — provided a single writer and a single
/// compactor are deployed (currently enforced by deployment, plus an optional
/// advisory lease on the compactor side).
///
/// MVP enforcement is limited to gating the compaction service per mode. The
/// HTTP listener is still bound in every mode; operators are expected to
/// route write traffic only to `Writer`/`All` instances and read traffic to
/// `Querier`/`Writer`/`All` instances at the load balancer. Hardening the
/// listener to refuse the wrong endpoints per mode is a follow-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum NodeMode {
    /// Ingest + query + compact, the way today's single binary runs.
    All,
    /// Accept writes, run the WAL, persist gen1 parquet. No compaction.
    /// Query endpoints remain available so this process can also serve
    /// reads of its own data; deploy a separate `--mode querier` if you
    /// want to scale reads independently.
    Writer,
    /// Compact only. No HTTP write handlers, no WAL, no query bind. Pairs
    /// with an advisory lease so two compactors against the same bucket
    /// do not duplicate work.
    Compactor,
    /// Read-only. No ingest, no compaction. Scales horizontally.
    Querier,
}

impl NodeMode {
    pub fn runs_ingest(self) -> bool {
        matches!(self, Self::All | Self::Writer)
    }
    pub fn runs_compaction(self) -> bool {
        matches!(self, Self::All | Self::Compactor)
    }
    pub fn runs_query(self) -> bool {
        matches!(self, Self::All | Self::Writer | Self::Querier)
    }
}

const MIN_REPLAY_PRELOAD_CONCURRENCY: usize = 10; // the min number of files that will be held in memory

// Core catalog limits. The shared catalog crate's `CatalogLimits` defaults are
// Enterprise's; Core defines its own here so the two binaries can diverge.
// Fork: unlimited (upstream Core: 5 databases, 2000 tables, 500 columns).
const CORE_NUM_DBS_LIMIT: usize = usize::MAX;
const CORE_NUM_TABLES_LIMIT: usize = usize::MAX;
const CORE_NUM_COLUMNS_PER_TABLE_LIMIT: usize = usize::MAX;
fn wal_replay_concurrency_limit_default() -> String {
    std::cmp::max(num_cpus::get(), MIN_REPLAY_PRELOAD_CONCURRENCY).to_string()
}

/// The longest value of `--hard-delete-default-duration`. The hard-delete time
/// is a nanosecond timestamp, which ends in the year 2262.
const MAX_HARD_DELETE_DEFAULT_DURATION: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

fn parse_hard_delete_default_duration(value: &str) -> Result<humantime::Duration, String> {
    let duration: humantime::Duration = value.parse().map_err(|e| format!("{e}"))?;
    if *duration > MAX_HARD_DELETE_DEFAULT_DURATION {
        return Err("must be at most 100 years (36500d)".to_string());
    }
    Ok(duration)
}

fn parse_snapshot_concurrency_limit(s: &str) -> Result<NonZeroUsize, String> {
    let n: usize = s.parse().map_err(|e| format!("{e}"))?;
    NonZeroUsize::new(n)
        .ok_or_else(|| "snapshot concurrency limit must be greater than 0".to_string())
}

/// Try to keep all the memory size in MB instead of raw bytes, also allow
/// them to be configured as a percentage of total memory using MemorySizeMb
#[derive(Clone, Debug, clap::Parser)]
pub struct Config {
    /// object store options
    #[clap(flatten)]
    object_store_config: ObjectStoreConfig,

    /// logging options
    #[clap(flatten)]
    pub(crate) logging_config: LoggingConfig,

    /// Disable automatic expansion of debug/trace log filters.
    ///
    /// When set, `--log-filter debug` (or `trace`) is passed through unchanged.
    /// Without this flag, noise-reduction directives are automatically appended.
    #[clap(
        long = "disable-log-filter-noise-reduction",
        env = "INFLUXDB3_DISABLE_LOG_FILTER_NOISE_REDUCTION"
    )]
    pub(crate) disable_log_filter_noise_reduction: bool,

    /// tracing options
    #[clap(flatten)]
    pub(crate) tracing_config: TracingConfig,

    /// tokio datafusion config
    #[clap(flatten)]
    pub(crate) tokio_datafusion_config: TokioDatafusionConfig,

    /// iox_query extended DataFusion config
    #[clap(flatten)]
    pub(crate) iox_query_datafusion_config: IoxQueryDatafusionConfig,

    /// Maximum size of HTTP requests.
    ///
    /// Prefer an explicit unit suffix (`b`, `kb`, `mb`, `gb`, `tb`),
    /// e.g. `10mb`. Bare numbers are accepted as bytes (the pre-3.11
    /// meaning) with a startup warning.
    #[clap(
        long = "max-http-request-size",
        env = "INFLUXDB3_MAX_HTTP_REQUEST_SIZE",
        default_value = "1gb", // 1 GiB (removed crippled limit)
        action
    )]
    pub max_http_request_size: LenientByteSize,

    /// The address on which InfluxDB will serve HTTP API requests
    #[clap(
        long = "http-bind",
        env = "INFLUXDB3_HTTP_BIND_ADDR",
        default_value = DEFAULT_HTTP_BIND_ADDR,
        action,
    )]
    pub http_bind_address: SocketAddr,

    /// Maximum time to wait for active connections to drain during shutdown.
    ///
    /// When the timeout expires, remaining connections are forcibly closed. A value of `0s`
    /// skips the graceful drain and closes connections immediately.
    #[clap(
        long = "shutdown-timeout",
        env = "INFLUXDB3_SHUTDOWN_TIMEOUT",
        default_value = "30s",
        action
    )]
    pub shutdown_timeout: humantime::Duration,

    /// Enable admin token recovery endpoint on the specified address.
    /// Use flag alone for default address (127.0.0.1:8182) or provide a custom address.
    /// WARNING: This endpoint allows unauthenticated admin token regeneration - use with caution!
    #[clap(
        long = "admin-token-recovery-http-bind",
        env = "INFLUXDB3_ADMIN_TOKEN_RECOVERY_HTTP_BIND_ADDR",
        num_args = 0..=1,
        default_missing_value = DEFAULT_ADMIN_TOKEN_RECOVERY_BIND_ADDR,
        help = "Enable admin token recovery endpoint. Use flag alone for default address (127.0.0.1:8182) or with value for custom address",
        action,
    )]
    pub admin_token_recovery_bind_address: Option<SocketAddr>,

    /// Memory budget for query execution. Queries whose sorts, joins, and
    /// aggregations exceed the pool fail with a resource exhausted error
    /// rather than growing unbounded; a larger pool admits bigger queries
    /// at the expense of memory left for caches and ingest.
    ///
    /// Specify either a percentage of the total available memory (e.g. `20%`)
    /// or an absolute size with an explicit unit suffix (e.g. `8gb`). Bare
    /// numbers are rejected: they previously meant megabytes; use an
    /// explicit unit.
    #[clap(
        long = "exec-mem-pool-size",
        env = "INFLUXDB3_EXEC_MEM_POOL_SIZE",
        default_value = "20%",
        action
    )]
    pub exec_mem_pool_size: MemorySizeMb,

    /// Deprecated alias of `--exec-mem-pool-size` that accepts the
    /// pre-3.11 value format (bare numbers mean megabytes). Warned about
    /// and resolved in [`resolve_legacy_size_options`].
    #[clap(
        long = "exec-mem-pool-bytes",
        env = "INFLUXDB3_EXEC_MEM_POOL_BYTES",
        hide = true,
        action
    )]
    pub exec_mem_pool_bytes: Option<LegacyMemorySizeMb>,

    /// Enable DataFusion disk spill for query execution. When off (default), a
    /// heavy sort/dedup that exceeds `--exec-mem-pool-bytes` errors or OOM-kills
    /// the process; when on, such operators spill intermediate data to disk
    /// instead (slower, but the node survives). Implied when `--exec-spill-dir`
    /// is set.
    #[clap(
        long = "exec-spill-enabled",
        env = "INFLUXDB3_EXEC_SPILL_ENABLED",
        default_value_t = false,
        action
    )]
    pub exec_spill_enabled: bool,

    /// Directory for DataFusion query spill files. When set, enables disk spill
    /// and writes temp files here — point this at a fast local disk / SSD. When
    /// unset and `--exec-spill-enabled` is true, the OS temp directory is used.
    #[clap(long = "exec-spill-dir", env = "INFLUXDB3_EXEC_SPILL_DIR", action)]
    pub exec_spill_dir: Option<PathBuf>,

    /// Cap on total query spill data on disk, in megabytes. `0` (default) uses
    /// the DataFusion default (100 GB). Bounds spill so it can't fill the volume.
    #[clap(
        long = "exec-spill-max-mb",
        env = "INFLUXDB3_EXEC_SPILL_MAX_MB",
        default_value_t = 0,
        action
    )]
    pub exec_spill_max_mb: u64,

    /// Flag to indicate that server should start without auth
    #[clap(long = "without-auth", env = "INFLUXDB3_WITHOUT_AUTH", action)]
    pub without_auth: bool,

    /// Disable authz for certain resources, allowed values are health,ping,metrics,ready,pprof
    #[clap(long = "disable-authz", env = "INFLUXDB3_DISABLE_AUTHZ")]
    pub disable_authz: Option<DisableAuthzList>,

    /// Duration that the Parquet files get arranged into. The data timestamps will land each
    /// row into a file of this duration. 1m, 5m, 10m, 30m, 1h, 6h, 12h, 1d, and 7d are supported. These are known as
    /// "generation 1" files. The compactor in Pro can compact these into larger and longer
    /// generations.
    #[clap(
        long = "gen1-duration",
        env = "INFLUXDB3_GEN1_DURATION",
        default_value = "10m",
        action
    )]
    pub gen1_duration: Gen1Duration,

    /// Duration for generation 2 files (compacted from gen1 files). 1h, 6h, 12h, 1d, 7d, 30d are supported.
    /// These files are created by compacting multiple gen1 files together for better query performance.
    #[clap(long = "gen2-duration", env = "INFLUXDB3_GEN2_DURATION", action)]
    pub gen2_duration: Option<Gen1Duration>,

    /// Duration for generation 3 files (compacted from gen2 files). 1d, 7d, 30d, 90d are supported.
    /// These files are created by compacting multiple gen2 files together for long-term storage optimization.
    #[clap(long = "gen3-duration", env = "INFLUXDB3_GEN3_DURATION", action)]
    pub gen3_duration: Option<Gen1Duration>,

    /// Duration for generation 4 files (compacted from gen3 files). 7d, 30d, 90d, 365d are supported.
    /// These files are created by compacting multiple gen3 files together for archival storage.
    #[clap(long = "gen4-duration", env = "INFLUXDB3_GEN4_DURATION", action)]
    pub gen4_duration: Option<Gen1Duration>,

    /// Duration for generation 5 files (compacted from gen4 files). 30d, 90d, 365d are supported.
    /// These files are created by compacting multiple gen4 files together for long-term archival.
    #[clap(long = "gen5-duration", env = "INFLUXDB3_GEN5_DURATION", action)]
    pub gen5_duration: Option<Gen1Duration>,

    /// Enable automatic background compaction. When enabled, the system will automatically
    /// compact files from smaller generations into larger generations based on configured durations.
    #[clap(
        long = "enable-compaction",
        env = "INFLUXDB3_ENABLE_COMPACTION",
        default_value_t = true,
        action
    )]
    pub enable_compaction: bool,

    /// Role this process plays in a deployment. `all` (default) runs ingest,
    /// query, and compaction in one binary. `writer`, `compactor`, and `querier`
    /// let an operator split the responsibilities across multiple processes
    /// sharing the same object store bucket.
    #[clap(
        long = "mode",
        env = "INFLUXDB3_MODE",
        value_enum,
        default_value_t = NodeMode::All,
        action
    )]
    pub mode: NodeMode,

    /// TTL of the advisory compactor lease. A holder that fails to refresh
    /// within this window is considered crashed and a peer may take over.
    /// Set to `0s` to disable the lease entirely (single-node use only).
    #[clap(
        long = "compactor-lease-ttl",
        env = "INFLUXDB3_COMPACTOR_LEASE_TTL",
        default_value = "60s",
        action
    )]
    pub compactor_lease_ttl: humantime::Duration,

    /// TTL of the advisory writer lease. Mirrors `--compactor-lease-ttl` but
    /// for the singleton ingester. Acquired in `writer` mode only; ignored
    /// otherwise. Set to `0s` to disable.
    #[clap(
        long = "writer-lease-ttl",
        env = "INFLUXDB3_WRITER_LEASE_TTL",
        default_value = "60s",
        action
    )]
    pub writer_lease_ttl: humantime::Duration,

    /// Open the catalog under the global `_catalog/` prefix so every node in
    /// a multi-node deployment sees a single source of truth for schema,
    /// retention, and tables. Requires an object store backend that supports
    /// `If-None-Match: *` (S3, MinIO, Azure, GCS — InMemory and LocalFS for
    /// dev). Defaults to `true` when `--mode` is anything other than `all`.
    #[clap(
        long = "shared-catalog",
        env = "INFLUXDB3_SHARED_CATALOG",
        action,
        num_args = 0..=1,
        require_equals = false,
        default_missing_value = "true",
    )]
    pub shared_catalog: Option<bool>,

    /// How often the querier (and any reader-side mode) re-reads
    /// `_inventory/*` to pick up peer WAL snapshots and compaction manifests.
    /// Smaller values give fresher reads at the cost of more object-store
    /// list calls. Set to `0s` to disable. Active only when `--mode` is not
    /// `all`.
    #[clap(
        long = "inventory-poll-interval",
        env = "INFLUXDB3_INVENTORY_POLL_INTERVAL",
        default_value = "2s",
        action
    )]
    pub inventory_poll_interval: humantime::Duration,

    /// How often parquet references in the in-memory view are validated
    /// against the object store; references whose objects do not exist are
    /// evicted (defends against phantom refs from corrupted manifests).
    /// Runs once at startup and then at this interval. Costs one recursive
    /// LIST per node prefix per pass. Set to `0s` to disable.
    #[clap(
        long = "ref-validation-interval",
        env = "INFLUXDB3_REF_VALIDATION_INTERVAL",
        default_value = "1h",
        action
    )]
    pub ref_validation_interval: humantime::Duration,

    /// Writer node-id prefixes whose `_wal/` directories the querier should
    /// tail (Layer C). These are object-store path prefixes (e.g.
    /// `writer-1`), not hosts. Comma-separated; empty disables Layer C.
    #[clap(
        long = "writer-node-ids",
        env = "INFLUXDB3_WRITER_NODE_IDS",
        value_delimiter = ',',
        default_value = "",
        action
    )]
    pub writer_node_ids: Vec<String>,

    /// WAL-tail listing cadence (Layer C). Matches writer flush cadence by
    /// default (`1s`). Set to `0s` to disable WAL tailing even when
    /// `--writer-node-ids` is set.
    #[clap(
        long = "wal-tail-poll-interval",
        env = "INFLUXDB3_WAL_TAIL_POLL_INTERVAL",
        default_value = "1s",
        action
    )]
    pub wal_tail_poll_interval: humantime::Duration,

    /// Upper bound on retained WAL files per writer in the querier's tail
    /// buffer. This is an OOM backstop, not routine trimming: a snapshot
    /// publication drops the files it covers immediately. For the tail to
    /// bridge the gap with no query-visible hole, this must exceed the
    /// writer's unpersisted window — the writer keeps the most recent
    /// `--wal-snapshot-size` WAL periods buffered (up to 3x that before
    /// force-snapshot) times `--wal-flush-interval`. With the defaults
    /// (snapshot-size 600, flush 1s) the writer can hold up to ~1800
    /// unpersisted files, so keep this comfortably above that.
    #[clap(
        long = "wal-tail-max-files",
        env = "INFLUXDB3_WAL_TAIL_MAX_FILES",
        default_value = "2000",
        action
    )]
    pub wal_tail_max_files: usize,

    /// Permissions for scoped tokens, applied once by the v2 → v3 catalog
    /// migration (first start of 3.12 on a pre-3.12 bucket). The 3.9 catalog
    /// checkpoint lost the original scopes, so without this every scoped token
    /// migrates as `create,read,write`. The token string stays the same.
    /// Format: `<token name>=db:<*|db1,db2>:<read|write|create>[,…]`, entries
    /// separated by `;`. A missing token or database stops the migration.
    /// Ignored once the catalog is v3.
    #[clap(
        long = "migration-token-permissions",
        env = "INFLUXDB3_MIGRATION_TOKEN_PERMISSIONS",
        action
    )]
    pub migration_token_permissions: Option<String>,

    /// Interval between compaction runs. The compactor will check for files to compact at this interval.
    #[clap(
        long = "compaction-interval",
        env = "INFLUXDB3_COMPACTION_INTERVAL",
        default_value = "1h",
        action
    )]
    pub compaction_interval: humantime::Duration,

    /// Maximum number of files to compact in a single compaction run. This prevents overwhelming
    /// the system during large compaction operations.
    #[clap(
        long = "max-compaction-files",
        env = "INFLUXDB3_MAX_COMPACTION_FILES",
        default_value = "100",
        action
    )]
    pub max_compaction_files: usize,

    /// Minimum number of files required before triggering compaction to the next generation.
    /// This ensures compaction only happens when there are enough files to make it worthwhile.
    #[clap(
        long = "min-files-for-compaction",
        env = "INFLUXDB3_MIN_FILES_FOR_COMPACTION",
        default_value = "10",
        action
    )]
    pub min_files_for_compaction: usize,

    /// Maximum number of compaction jobs (distinct tables) the compactor leader
    /// runs concurrently. Higher increases gen1→genN throughput on a backlog but
    /// uses more CPU/RAM per node; size it to the compactor's cores. Jobs within
    /// a single table still run sequentially. Default `4` preserves prior behavior.
    #[clap(
        long = "max-concurrent-compactions",
        env = "INFLUXDB3_MAX_CONCURRENT_COMPACTIONS",
        default_value_t = 4,
        action
    )]
    pub max_concurrent_compactions: usize,

    /// Wait this long after a compaction manifest is published before deleting the
    /// original gen{N-1} parquet files. Prevents 404 errors in queries that resolved
    /// the old paths before the manifest landed. Set to `0s` to delete immediately
    /// (only safe for single-node use where no remote querier exists).
    #[clap(
        long = "compaction-delete-grace",
        env = "INFLUXDB3_COMPACTION_DELETE_GRACE",
        default_value = "10m",
        action
    )]
    pub compaction_delete_grace: humantime::Duration,

    /// Leave the gen1 files of a table's newest gen1 chunk to a later compaction
    /// until a later chunk has files, or until the chunk's files did not change
    /// for this long. While a chunk still receives rows, a snapshot can cut
    /// between two writes for one row, and a compaction that takes the files up
    /// to the cut writes a file that overlaps later files in time. Queries then
    /// have to deduplicate these files together. Set this above the longest
    /// time between two snapshots. Defaults to the gen1 duration; `0s` takes
    /// every gen1 file at once.
    #[clap(
        long = "compaction-open-chunk-grace",
        env = "INFLUXDB3_COMPACTION_OPEN_CHUNK_GRACE",
        action
    )]
    pub compaction_open_chunk_grace: Option<humantime::Duration>,

    /// Merge the files of a table that overlap in time into files that do not,
    /// once the set of overlapping files did not change for this long. Queries
    /// have to deduplicate overlapping files together, on one thread, so a
    /// table without them is faster to query. The first run rewrites every
    /// file that overlaps another one. Unset: such files are left alone.
    #[clap(
        long = "compaction-merge-overlaps-after",
        env = "INFLUXDB3_COMPACTION_MERGE_OVERLAPS_AFTER",
        action
    )]
    pub compaction_merge_overlaps_after: Option<humantime::Duration>,

    /// Write every compacted file again that a compaction wrote before this
    /// time (RFC 3339, for example `2026-12-21T09:00:00Z`), once. Versions
    /// before extended-3.12.3-3 could put two rows for one key into a
    /// compacted file; a query that reads only that file returns both. The
    /// rewrite deduplicates each such file and writes one file for each window
    /// of its generation. Set this to the time at which the first version with
    /// this option started, and keep it: a file is written again only once.
    /// The compactor takes a few files in each cycle, so new files are still
    /// compacted in between. Unset: no file is written again.
    #[clap(
        long = "compaction-rewrite-files-before",
        env = "INFLUXDB3_COMPACTION_REWRITE_FILES_BEFORE",
        action
    )]
    pub compaction_rewrite_files_before: Option<humantime::Timestamp>,

    /// Keep superseded gen{N-1} parquet objects on disk for at least this long
    /// *after the compaction that replaced them published*, before physically
    /// deleting them. Unlike `--compaction-delete-grace` (a short in-flight
    /// backstop), this is sized to outlast the querier WAL re-fold window
    /// (`--gen1-lookback-duration`): while a querier may re-list a now-superseded
    /// gen1 from a still-foldable WAL snapshot, the object stays present so the
    /// read returns data instead of a silent-empty / 404. Gated on wall-clock
    /// since compaction (NOT data timestamp), so it protects backfilled old data
    /// whose WAL is recent. `0s` (default) preserves prior eager-delete behavior.
    /// Note: superseded inputs not deleted before a compactor restart become
    /// orphans (storage cost only, no data loss) — same class as the existing
    /// delete-grace leak.
    #[clap(
        long = "keep-generations-trailing-window",
        env = "INFLUXDB3_KEEP_GENERATIONS_TRAILING_WINDOW",
        default_value = "0s",
        action
    )]
    pub keep_generations_trailing_window: humantime::Duration,

    /// Enable cold-GC: a bounded sweep, every few compaction cycles, that deletes
    /// the objects that compaction replaced. With this option and a window > 0
    /// the compaction jobs do not delete their inputs themselves; the sweep does.
    /// It runs on every node that compacts, also in mode `all`. Default off.
    /// A gen1 object is deleted only if it is absent from the compactor's
    /// live file set AND physically older than
    /// `--keep-generations-trailing-window` (so beyond every querier's WAL
    /// re-list window) — never a live or hot file. A compacted object (gen2 and
    /// above) is deleted only if a compaction manifest of this node names it as
    /// replaced AND that manifest is older than the window. Requires the window > 0.
    #[clap(
        long = "cold-gc-enabled",
        env = "INFLUXDB3_COLD_GC_ENABLED",
        default_value_t = false,
        action
    )]
    pub cold_gc_enabled: bool,

    /// Maximum objects cold-GC deletes per sweep, bounding object-store load.
    #[clap(
        long = "cold-gc-max-deletes-per-run",
        env = "INFLUXDB3_COLD_GC_MAX_DELETES_PER_RUN",
        default_value_t = 5000,
        action
    )]
    pub cold_gc_max_deletes_per_run: usize,

    /// The amount of time that the server looks back on startup when populating the in-memory
    /// index of gen1 files.
    ///
    /// This has two dimensions of impact on performance. The first is in terms of S3 API usage on
    /// startup; the second is in terms of initial memory usage on startup. To get a rough sense of
    /// both of these performance impacts, take the --gen1-duration value and divide that number
    /// into this parameter to get the total number of gen1 index snapshots loaded on startup. You
    /// can then take that number and multiply it by a rough approximation of the gen1 metadata
    /// stored in this index to obtain a rough estimate of memory usage.
    ///
    /// As an example, let's say we have the following values:
    ///
    /// * Estimated average of 128 bytes of parquet file metadata
    /// * --gen1-duration value of 10 minutes
    /// * --gen1-lookback-duration value of 1 month
    ///
    /// This leads to 144 files per day for 30 days for a total of 4320 index snapshots read in
    /// (via object store API calls) on startup and a (very rough) memory consumption estimate of
    /// ~533 KB.
    #[clap(
        long = "gen1-lookback-duration",
        env = "INFLUXDB3_GEN1_LOOKBACK_DURATION",
        default_value = "1month",
        action
    )]
    pub gen1_lookback_duration: humantime::Duration,

    /// Interval to flush buffered data to a wal file. Writes that wait for wal confirmation will
    /// take as long as this interval to complete.
    #[clap(
        long = "wal-flush-interval",
        env = "INFLUXDB3_WAL_FLUSH_INTERVAL",
        default_value = "1s",
        action
    )]
    pub wal_flush_interval: humantime::Duration,

    /// Number of WAL files accumulated before a snapshot persists their data
    /// and removes them; with --wal-flush-interval this sets snapshot
    /// cadence. Larger batches snapshot less often and more efficiently
    /// (less per-snapshot overhead, fewer files for the compactor to
    /// merge). Smaller batches keep fewer un-snapshotted WAL files on the
    /// query path, let the compactor see new data sooner, and shorten
    /// restart replay, at the cost of more frequent snapshots.
    #[clap(
        long = "wal-files-per-snapshot",
        visible_alias = "wal-snapshot-size",
        env = "INFLUXDB3_WAL_FILES_PER_SNAPSHOT",
        default_value = "600",
        action
    )]
    pub wal_files_per_snapshot: usize,

    /// Maximum number of write requests that can be buffered awaiting a WAL
    /// flush. Writes arriving while the buffer is at this cap are rejected
    /// until a flush drains it. Hidden because it is not useful to tune in
    /// most situations.
    #[clap(
        long = "wal-max-buffered-writes",
        alias = "wal-max-write-buffer-size",
        env = "INFLUXDB3_WAL_MAX_BUFFERED_WRITES",
        default_value = "100000",
        action,
        hide = true
    )]
    pub wal_max_buffered_writes: usize,

    /// Fail on error when replaying corrupt WAL files.
    ///
    /// When false (default), corrupt or truncated WAL files will be logged and skipped during startup.
    /// When true, the server will fail to start if any WAL files are corrupt.
    #[clap(
        long = "wal-replay-fail-on-error",
        env = "INFLUXDB3_WAL_REPLAY_FAIL_ON_ERROR",
        default_value_t = false,
        action
    )]
    pub wal_replay_fail_on_error: bool,

    /// Number of snapshotted wal files to retain in object store, wal flush does not clear
    /// the wal files immediately instead they are only deleted when snapshotted and num wal files
    /// count exceeds this size
    #[clap(
        long = "snapshotted-wal-files-to-keep",
        env = "INFLUXDB3_SNAPSHOTTED_WAL_FILES_TO_KEEP",
        default_value = "300",
        action
    )]
    pub snapshotted_wal_files_to_keep: u64,

    /// Interval between snapshot checkpoint creation.
    ///
    /// Checkpoints aggregate multiple snapshots into a single file per month, speeding up
    /// server startup by reducing the number of files to load. Disabled by default.
    #[clap(
        long = "checkpoint-interval",
        env = "INFLUXDB3_CHECKPOINT_INTERVAL",
        action
    )]
    pub checkpoint_interval: Option<humantime::Duration>,

    // TODO - tune this default:
    /// The size of the query log. Up to this many queries will remain in the log before
    /// old queries are evicted to make room for new ones.
    #[clap(
        long = "query-log-max-entries",
        visible_alias = "query-log-size",
        env = "INFLUXDB3_QUERY_LOG_MAX_ENTRIES",
        default_value = "1000",
        action
    )]
    pub query_log_max_entries: usize,

    /// Maximum number of concurrent queries that can execute simultaneously.
    ///
    /// When this limit is reached, new queries will wait until a running query completes.
    /// Setting a lower value provides backpressure during load spikes at the cost of
    /// queuing new queries. Defaults to max(50, 4 × the effective query parallelism:
    /// the smaller of the CPU core count and the DataFusion thread count).
    #[clap(
        long = "max-concurrent-queries",
        env = "INFLUXDB3_MAX_CONCURRENT_QUERIES",
        action
    )]
    pub max_concurrent_queries: Option<MaxConcurrentQueries>,

    #[clap(flatten)]
    pub node_id: NodeId,

    /// Maximum number of table indices to cache in memory. Queries against
    /// tables whose index is not cached must first load it from object
    /// store; a larger cache speeds cold queries across many tables at the
    /// cost of memory.
    ///
    /// Defaults to 100 entries. Set to 0 for unlimited cache size.
    #[clap(
        long = "table-index-cache-max-entries",
        env = "INFLUXDB3_TABLE_INDEX_CACHE_MAX_ENTRIES",
        default_value = "100",
        action
    )]
    pub table_index_cache_max_entries: usize,

    /// Maximum concurrent operations between table index cache and object store.
    ///
    /// This limits how many parallel requests can be made to object storage
    /// when loading or updating table indices.
    #[clap(
        long = "table-index-cache-concurrency-limit",
        env = "INFLUXDB3_TABLE_INDEX_CACHE_CONCURRENCY_LIMIT",
        default_value = "20",
        action
    )]
    pub table_index_cache_concurrency_limit: usize,

    /// The interval at which retention policies are checked and enforced.
    ///
    /// Enter as a human-readable time, e.g., "30m", "1h", etc.
    #[clap(
        long = "retention-check-interval",
        env = "INFLUXDB3_RETENTION_CHECK_INTERVAL",
        default_value = "30m",
        action
    )]
    pub retention_check_interval: humantime::Duration,

    /// The size of the in-memory data file (Parquet) cache.
    ///
    /// Specify either a percentage of the total available memory (e.g. `20%`)
    /// or an absolute size with an explicit unit suffix (e.g. `4gb`). Bare
    /// numbers are rejected: they previously meant megabytes; use an
    /// explicit unit.
    #[clap(
        long = "file-cache-size",
        env = "INFLUXDB3_FILE_CACHE_SIZE",
        default_value = "20%",
        action
    )]
    pub file_cache_size: MemorySizeMb,

    /// Deprecated alias of `--file-cache-size` that accepts the
    /// pre-3.11 value format (bare numbers mean megabytes). Warned about
    /// and resolved in [`resolve_legacy_size_options`].
    #[clap(
        long = "parquet-mem-cache-size",
        env = "INFLUXDB3_PARQUET_MEM_CACHE_SIZE",
        hide = true,
        action
    )]
    pub parquet_mem_cache_size: Option<LegacyMemorySizeMb>,

    /// The percentage of cache entries (by count, not bytes) evicted, oldest
    /// access first, when the in-memory Parquet cache exceeds its size.
    /// Higher values free memory in bigger steps but drop more cached data
    /// at once (temporarily lowering hit rate); lower values need more prune
    /// cycles to get back under budget.
    ///
    /// Expressed as a fraction of 1 — e.g. 0.1 evicts 10%. Must be greater
    /// than 0 and less than 1.
    #[clap(
        long = "parquet-mem-cache-prune-percentage",
        env = "INFLUXDB3_PARQUET_MEM_CACHE_PRUNE_PERCENTAGE",
        default_value = "0.1",
        action
    )]
    pub parquet_mem_cache_prune_percentage: ParquetCachePrunePercent,

    /// The interval on which to check if the in-memory Parquet cache needs
    /// to be pruned. Shorter intervals keep the cache closer to its size
    /// budget at the expense of more prune churn; longer intervals let it
    /// overshoot for longer between checks.
    ///
    /// Enter as a human-readable time, e.g., "1s", "100ms", "1m", etc.
    #[clap(
        long = "parquet-mem-cache-prune-interval",
        env = "INFLUXDB3_PARQUET_MEM_CACHE_PRUNE_INTERVAL",
        default_value = "1s",
        action
    )]
    pub parquet_mem_cache_prune_interval: humantime::Duration,

    /// Disable the in-memory data file (Parquet) cache. By default, the cache is enabled.
    #[clap(
        long = "disable-file-cache",
        visible_alias = "disable-parquet-mem-cache",
        alias = "disable-data-file-cache",
        env = "INFLUXDB3_DISABLE_FILE_CACHE",
        default_value_t = false,
        action
    )]
    pub disable_file_cache: bool,

    /// The duration from `now` within which data files pulled in the query path are cached
    /// Enter as a human-readable time, e.g., "5h", "3d"
    #[clap(
        long = "file-cache-recency",
        visible_alias = "parquet-mem-cache-query-path-duration",
        env = "INFLUXDB3_FILE_CACHE_RECENCY",
        default_value = "5h",
        action
    )]
    pub file_cache_recency: humantime::Duration,

    /// The interval on which to evict expired entries from the Last-N-Value cache, expressed as a
    /// human-readable time, e.g., "20s", "1m", "1h".
    #[clap(
        long = "last-cache-eviction-interval",
        env = "INFLUXDB3_LAST_CACHE_EVICTION_INTERVAL",
        default_value = "10s",
        action
    )]
    pub last_cache_eviction_interval: humantime::Duration,

    /// The interval on which to evict expired entries from the Distinct Value cache, expressed as a
    /// human-readable time, e.g., "20s", "1m", "1h".
    #[clap(
        long = "distinct-cache-eviction-interval",
        env = "INFLUXDB3_DISTINCT_CACHE_EVICTION_INTERVAL",
        default_value = "10s",
        action
    )]
    pub distinct_cache_eviction_interval: humantime::Duration,

    /// The processing engine config.
    #[clap(flatten)]
    pub processing_engine_config: ProcessingEngineConfig,

    /// Memory used by the write buffer at which a snapshot is forced to free
    /// memory. Lower thresholds snapshot earlier — lower OOM risk during
    /// write bursts, but more, smaller persisted files.
    ///
    /// Specify either a percentage of the total available memory (e.g. `70%`)
    /// or an absolute size with an explicit unit suffix (e.g. `1000mb`). Bare
    /// numbers are rejected: they previously meant megabytes; use an
    /// explicit unit.
    #[clap(
        long = "force-snapshot-mem-size",
        env = "INFLUXDB3_FORCE_SNAPSHOT_MEM_SIZE",
        default_value = "50%",
        action
    )]
    pub force_snapshot_mem_size: MemorySizeMb,

    /// Maximum time un-snapshotted WAL data may wait before a snapshot is
    /// forced, regardless of how many WAL files have accumulated. Bounds
    /// memory growth and restart replay on nodes that receive few or no
    /// writes; checked every 10 seconds.
    #[clap(
        long = "force-snapshot-max-age",
        env = "INFLUXDB3_FORCE_SNAPSHOT_MAX_AGE",
        default_value = "1h",
        action
    )]
    pub force_snapshot_max_age: humantime::Duration,

    /// Deprecated alias of `--force-snapshot-mem-size` that accepts the
    /// pre-3.11 value format (bare numbers mean megabytes). Warned about
    /// and resolved in [`resolve_legacy_size_options`].
    #[clap(
        long = "force-snapshot-mem-threshold",
        env = "INFLUXDB3_FORCE_SNAPSHOT_MEM_THRESHOLD",
        hide = true,
        action
    )]
    pub force_snapshot_mem_threshold: Option<LegacyMemorySizeMb>,

    /// Disable sending telemetry data to telemetry.v3.influxdata.com.
    #[clap(
        long = "disable-telemetry-upload",
        env = "INFLUXDB3_DISABLE_TELEMETRY_UPLOAD",
        default_value_t = true,
        hide = true,
        action
    )]
    pub disable_telemetry_upload: bool,

    /// Send telemetry data to the specified endpoint.
    #[clap(
        long = "telemetry-endpoint",
        env = "INFLUXDB3_TELEMETRY_ENDPOINT",
        default_value = DEFAULT_TELEMETRY_ENDPOINT,
        hide = true,
        action
    )]
    pub telemetry_endpoint: String,

    /// Information on how the serve command was used
    #[clap(
        long = "serve-invocation-method",
        env = "INFLUXDB3_SERVE_INVOCATION_METHOD",
        hide = true,
        value_parser = ServeInvocationMethod::parse,
        action
    )]
    #[arg(default_value_t = ServeInvocationMethod::Explicit)]
    pub serve_invocation_method: ServeInvocationMethod,

    /// Enable hidden HTTP endpoints used only by integration tests.
    #[clap(long = "test-mode", hide = true, default_value_t = false, action)]
    pub test_mode: bool,

    /// Set the limit for number of parquet files allowed in a query. Defaults
    /// to 432 which is about 3 days worth of files using default settings.
    /// This number can be increased to allow more files to be queried, but
    /// query performance will likely suffer, RAM usage will spike, and the
    /// process might be OOM killed as a result. It would be better to specify
    /// smaller time ranges if possible in a query.
    #[clap(long = "query-file-limit", env = "INFLUXDB3_QUERY_FILE_LIMIT", action)]
    pub query_file_limit: Option<usize>,

    /// PEM-encoded private key for the server's TLS certificate.
    ///
    /// TLS is enabled when both --tls-key and --tls-cert are provided.
    #[clap(long = "tls-key", env = "INFLUXDB3_TLS_KEY")]
    pub key_file: Option<PathBuf>,

    /// PEM-encoded TLS certificate for the server.
    ///
    /// TLS is enabled when both --tls-key and --tls-cert are provided.
    #[clap(long = "tls-cert", env = "INFLUXDB3_TLS_CERT")]
    pub cert_file: Option<PathBuf>,

    /// Lowest TLS protocol version the server accepts from clients.
    #[clap(
        long = "tls-minimum-version",
        env = "INFLUXDB3_TLS_MINIMUM_VERSION",
        default_value = "tls-1.2"
    )]
    pub tls_minimum_version: TlsMinimumVersion,

    /// Provide a file path to write the address that the server is listening on to.
    ///
    /// This is mainly intended for testing purposes and is not considered stable.
    #[clap(
        long = "tcp-listener-file-path",
        env = "INFLUXDB3_TCP_LISTENER_FILE_PATH",
        hide = true
    )]
    pub tcp_listener_file_path: Option<PathBuf>,

    /// Provide a file path to write the address that the admin token recovery server is listening on to.
    ///
    /// This is mainly intended for testing purposes and is not considered stable.
    #[clap(
        long = "admin-token-recovery-tcp-listener-file-path",
        env = "INFLUXDB3_ADMIN_TOKEN_RECOVERY_TCP_LISTENER_FILE_PATH",
        hide = true
    )]
    pub admin_token_recovery_tcp_listener_file_path: Option<PathBuf>,

    /// Path for the operator control socket (Unix Domain Socket).
    ///
    /// When set, the server also listens on a UDS at this path and answers `GET /metrics`
    /// and `GET /health` there without authentication. Access control is enforced via
    /// filesystem permissions on the socket, which is created with 0660 permissions
    /// (owner and group read/write). Off by default.
    ///
    /// This is intended for use by operators (e.g., AWS) who run the process and need to
    /// observe it without access to admin tokens. Only present in builds with the
    /// `operator_socket` feature.
    #[cfg(all(unix, feature = "operator_socket"))]
    #[clap(
        long = "operator-socket-path",
        env = "INFLUXDB3_OPERATOR_SOCKET_PATH",
        hide = true
    )]
    pub operator_socket_path: Option<PathBuf>,

    /// File path containing offline admin token (JSON format with token and metadata)
    #[clap(long = "admin-token-file", env = "INFLUXDB3_ADMIN_TOKEN_FILE")]
    pub admin_token_file: Option<PathBuf>,

    /// Concurrency limit during WAL replay at startup.
    ///
    /// Higher values shorten startup; setting this too high can lead to
    /// OOM.
    #[clap(
        long = "wal-replay-concurrency-limit",
        env = "INFLUXDB3_WAL_REPLAY_CONCURRENCY_LIMIT",
        default_value = wal_replay_concurrency_limit_default()
    )]
    pub wal_replay_concurrency_limit: usize,

    /// Maximum number of concurrent snapshot persistence tasks.
    /// Setting this too high can lead to OOM
    #[clap(
        long = "snapshot-concurrency-limit",
        env = "INFLUXDB3_SNAPSHOT_CONCURRENCY_LIMIT",
        default_value_t = NonZeroUsize::new(num_cpus::get()).expect("num_cpus returns non-zero"),
        value_parser = parse_snapshot_concurrency_limit,
    )]
    pub parquet_snapshot_concurrency_limit: NonZeroUsize,

    /// How long the files of a deleted database or table stay in the object
    /// store when the delete request names no hard-delete time. The time is
    /// fixed at the deletion: a new value has no effect on what is already
    /// deleted. The node that receives the delete request applies its value,
    /// so set the same value on all nodes. At most 100 years.
    #[clap(
        long = "hard-delete-default-duration",
        env = "INFLUXDB3_HARD_DELETE_DEFAULT_DURATION",
        default_value = "30d",
        value_parser = parse_hard_delete_default_duration,
        action
    )]
    pub hard_delete_default_duration: humantime::Duration,

    /// Grace period for hard deleted databases and tables before they are removed permanently from
    /// the catalog.
    #[clap(
        long = "delete-grace-period",
        env = "INFLUXDB3_DELETE_GRACE_PERIOD",
        default_value = "24h",
        action
    )]
    pub delete_grace_period: humantime::Duration,

    /// The cluster-id is an enterprise config option to identify nodes belonging to the same cluster.
    /// Core OSS is single node only. We've seen folks install Core OSS thinking they installed Enterprise.
    /// They use --cluster-id and get the error `unexpected argument` which is confusing. So we generate
    /// a custom error message if they use this arg.
    #[clap(long = "cluster-id", value_parser=fail_cluster_id)]
    pub cluster_id: Option<String>,
}

pub fn fail_cluster_id(_: &str) -> Result<String, anyhow::Error> {
    Err(anyhow::anyhow!(
        "You've incorrectly specified a cluster-id for InfluxDB 3 Core OSS.\n\nCluster-id is an InfluxDB 3 Enterprise parameter. \
    \nDid you install Core in an upgrade or run Core by mistake?\n\nRemove --cluster-id to run InfluxDB 3 Core OSS."
    ))
}

#[derive(Clone, Debug, clap::Args)]
#[group(required = true)]
pub struct NodeId {
    /// The node identifier used as a prefix in all object store file paths. This should be unique
    /// for any InfluxDB 3 Core servers that share the same object store configuration, i.e., the
    /// same bucket.
    #[clap(
        long = "node-id",
        // TODO: deprecate this alias in future version
        alias = "host-id",
        env = "INFLUXDB3_NODE_ID",
        group = "node_id",
        action
    )]
    pub prefix: Option<String>,

    /// Alternative to node-id which allows the node identifier to be derived from the specified
    /// environment variable. This allows the node identifier to be dynamically detected at runtime
    /// in environments like Docker Compose or Kubernetes.
    #[clap(
        long = "node-id-from-env",
        env = "INFLUXDB3_NODE_ID_FROM_ENV",
        group = "node_id",
        action
    )]
    pub from_env_var: Option<String>,
}

impl NodeId {
    pub(crate) fn get_node_id(&self) -> Result<String> {
        self.prefix.clone().map_or_else(
            || {
                std::env::var(
                    self.from_env_var
                        .clone()
                        .expect(".from_env_var must be Some if .prefix is None"),
                )
                .map_err(|_| {
                    Error::NodeIdEnvVarMissing(
                        self.from_env_var.clone().unwrap_or("missing".to_string()),
                    )
                })
            },
            Ok,
        )
    }
}

impl Config {
    fn get_node_id(&self) -> Result<String> {
        self.node_id.get_node_id()
    }
}

/// The minimum version of TLS to use for InfluxDB
#[derive(Debug, Clone, Copy, Default)]
pub enum TlsMinimumVersion {
    #[default]
    Tls1_2,
    Tls1_3,
}

impl FromStr for TlsMinimumVersion {
    type Err = String;

    fn from_str(s: &str) -> std::prelude::v1::Result<Self, Self::Err> {
        match s {
            "tls-1.2" => Ok(Self::Tls1_2),
            "tls-1.3" => Ok(Self::Tls1_3),
            _ => Err("Valid minimum version strings are tls-1.2 and tls-1.3".into()),
        }
    }
}

impl From<&TlsMinimumVersion> for &'static [&'static SupportedProtocolVersion] {
    fn from(val: &TlsMinimumVersion) -> Self {
        static TLS1_2: &[&SupportedProtocolVersion] = &[&TLS12, &TLS13];
        static TLS1_3: &[&SupportedProtocolVersion] = &[&TLS13];
        match val {
            TlsMinimumVersion::Tls1_2 => TLS1_2,
            TlsMinimumVersion::Tls1_3 => TLS1_3,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ParquetCachePrunePercent(f64);

impl From<ParquetCachePrunePercent> for f64 {
    fn from(value: ParquetCachePrunePercent) -> Self {
        value.0
    }
}

impl FromStr for ParquetCachePrunePercent {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> std::prelude::v1::Result<Self, Self::Err> {
        let p = s
            .parse::<f64>()
            .context("failed to parse prune percent as f64")?;
        if p <= 0.0 || p >= 1.0 {
            bail!("prune percent must be between 0 and 1");
        }
        Ok(Self(p))
    }
}

/// Register the multi-level compaction ladder (`--gen1-duration` …
/// `--gen5-duration`) in the catalog and return the ladder the compactor runs
/// with, read back from the catalog.
///
/// The catalog, not the flags, is the source of truth: each level is set once
/// per catalog, a flag that disagrees with an existing level only warns, and
/// every restart compacts with the same ladder.
async fn register_generation_durations(
    catalog: &Arc<Catalog>,
    gen1: Duration,
    higher: [Option<Duration>; 4],
) -> Result<std::collections::HashMap<u8, Duration>> {
    let mut ladder = vec![gen1];
    for (i, duration) in higher.iter().enumerate() {
        match duration {
            Some(duration) => ladder.push(*duration),
            None => {
                if higher[i..].iter().any(Option::is_some) {
                    warn!(
                        level = i + 2,
                        "generation durations must be set without gaps; ignoring the levels \
                        above the first unset one"
                    );
                }
                break;
            }
        }
    }

    for (level, duration) in (1u8..).zip(ladder) {
        match catalog.set_generation_duration(level, duration).await {
            Ok(())
            | Err(CatalogError::AlreadyExists)
            | Err(CatalogError::NoCatalogChange { .. }) => {}
            Err(CatalogError::CannotChangeGenerationDuration {
                level,
                existing,
                attempted,
            }) => {
                warn!(
                    level,
                    ?existing,
                    ?attempted,
                    "cannot change a generation duration after it has been set; compacting \
                    with the catalog's value"
                );
            }
            Err(e) => return Err(e.into()),
        }
    }

    let generation_config = catalog.generation_config();
    Ok((1..=u8::MAX)
        .map_while(|level| {
            generation_config
                .duration_for_level(level)
                .map(|duration| (level, duration))
        })
        .collect())
}

/// Apply values given through deprecated legacy aliases of renamed size
/// options to their new counterparts, and warn about pre-3.11 value formats.
///
/// An explicitly set new name wins over its legacy alias, matching the
/// precedence `env_compat` applied when the old env var name was an alias of
/// the new one.
fn resolve_legacy_size_options(config: &mut Config, user_params: &HashMap<String, String>) {
    fn apply(
        legacy: Option<LegacyMemorySizeMb>,
        legacy_flag: &str,
        new_flag: &str,
        new_value: &mut MemorySizeMb,
        user_params: &HashMap<String, String>,
    ) {
        let Some(legacy_value) = legacy else { return };
        if user_params.contains_key(new_flag) {
            warn!("--{legacy_flag} is deprecated and ignored because --{new_flag} is also set");
        } else {
            *new_value = legacy_value.into();
            warn!(
                "--{legacy_flag} is deprecated; use --{new_flag} with an explicit unit suffix \
                (e.g. 500mb) or a percentage"
            );
        }
    }

    apply(
        config.parquet_mem_cache_size,
        "parquet-mem-cache-size",
        "file-cache-size",
        &mut config.file_cache_size,
        user_params,
    );
    apply(
        config.exec_mem_pool_bytes,
        "exec-mem-pool-bytes",
        "exec-mem-pool-size",
        &mut config.exec_mem_pool_size,
        user_params,
    );
    apply(
        config.force_snapshot_mem_threshold,
        "force-snapshot-mem-threshold",
        "force-snapshot-mem-size",
        &mut config.force_snapshot_mem_size,
        user_params,
    );

    if config.max_http_request_size.is_bare() {
        warn!(
            "--max-http-request-size was given a bare number, which is interpreted as bytes; \
            specify an explicit unit suffix (e.g. 10mb)"
        );
    }
}

pub async fn command(mut config: Config, user_params: HashMap<String, String>) -> Result<()> {
    resolve_legacy_size_options(&mut config, &user_params);

    let node_id = Arc::from(config.get_node_id()?);

    let max_concurrent_queries = cli_types::resolve_max_concurrent_queries(
        config.max_concurrent_queries,
        config
            .tokio_datafusion_config
            .num_threads
            .map(NonZeroUsize::get),
        num_cpus::get(),
    );
    if config.max_concurrent_queries.is_none() {
        info!(
            max_concurrent_queries,
            "query concurrency limit computed from effective parallelism"
        );
    }

    // Check that both a cert file and key file are present if TLS is being set up
    match (&config.cert_file, &config.key_file) {
        (Some(_), None) | (None, Some(_)) => {
            return Err(Error::NoCertOrKeyFile);
        }
        (Some(_), Some(_)) | (None, None) => {}
    }

    // Bind the API address and answer health probes right away. The
    // startup work below (catalog load, WAL replay) can take minutes
    // against an object store; with the port closed that whole time,
    // orchestrator health checks (load balancers, MIG autohealing, docker
    // healthchecks) declare the node dead and kill it mid-replay — and
    // the replacement starts over with an even larger WAL backlog. The
    // probe returns 200 on the health/ping paths and 503 + Retry-After
    // everywhere else until the real server takes the listener over.
    //
    // The main registry exists before the probe so the probe can serve
    // `/metrics` (startup progress gauges) when the real server would serve it
    // without authorization anyway.
    let metrics = setup_metric_registry();
    let metrics_without_authz = config.without_auth
        || config
            .disable_authz
            .unwrap_or_default()
            .get_mapped_endpoints()
            .contains(&influxdb3_server::all_paths::API_METRICS);
    let server_ready = metrics
        .register_metric::<U64Gauge>(
            "influxdb3_server_ready",
            "1 once startup (catalog load, table index sync, WAL replay) is done and the API serves requests, 0 before",
        )
        .recorder(&[]);
    let startup_phase = StartupPhase::new(&metrics);
    startup_phase.set("catalog");
    let startup_probe = StartupProbe::spawn(
        TcpListener::bind(*config.http_bind_address)
            .await
            .map_err(Error::BindAddress)?,
        config.cert_file.as_ref(),
        config.key_file.as_ref(),
        (&config.tls_minimum_version).into(),
        metrics_without_authz.then(|| Arc::clone(&metrics)),
    )
    .map_err(Error::Server)?;

    let startup_timer = Instant::now();
    let num_cpus = num_cpus::get();
    let build_malloc_conf = build_malloc_conf();
    info!(
        node_id = %node_id,
        git_hash = %INFLUXDB3_GIT_HASH as &str,
        version = %INFLUXDB3_VERSION.as_ref() as &str,
        uuid = %PROCESS_UUID_STR.as_ref() as &str,
        num_cpus,
        product_name = influxdb3_server::PRODUCT_NAME,
        "server starting",
    );
    debug!(%build_malloc_conf, "build configuration");

    // check if any env vars that are deprecated is still being passed around and warn
    warn_use_of_deprecated_env_vars(DEPRECATED_ENV_VARS);

    // Wire the NotFound-tolerant read path's swallow counter to the main
    // registry (the one CommonServerState / query executor expose at /metrics).
    // Built deep in the DataFusion planner with no registry in scope, so it
    // takes a process-global initialized here. Cheap and mode-agnostic; only
    // the querier read path ever increments it.
    iox_query::provider::init_not_found_tolerant_metrics(&metrics);

    // Install custom panic handler and forget about it.
    //
    // This leaks the handler and prevents it from ever being dropped during the
    // lifetime of the program - this is actually a good thing, as it prevents
    // the panic handler from being removed while unwinding a panic (which in
    // turn, causes a panic - see #548)
    let f = SendPanicsToTracing::new_with_metrics(&metrics);
    std::mem::forget(f);

    // When you have extra executor, you need separate metrics registry! It is not clear what
    // the impact would be
    // TODO: confirm this is not going to mess up downstream metrics consumers
    let write_path_metrics = setup_metric_registry();

    // Install custom panic handler and forget about it.
    //
    // This leaks the handler and prevents it from ever being dropped during the
    // lifetime of the program - this is actually a good thing, as it prevents
    // the panic handler from being removed while unwinding a panic (which in
    // turn, causes a panic - see #548)
    let write_path_panic_handler_fn = SendPanicsToTracing::new_with_metrics(&write_path_metrics);
    std::mem::forget(write_path_panic_handler_fn);

    // Construct a token to trigger clean shutdown
    let frontend_shutdown = CancellationToken::new();
    let shutdown_manager = ShutdownManager::new(frontend_shutdown.clone());

    let time_provider: Arc<dyn TimeProvider> = Arc::new(SystemProvider::new());
    let sys_events_store = Arc::new(SysEventStore::new(Arc::clone(&time_provider) as _));
    // setup base object store:
    let object_store: Arc<dyn ObjectStore> = config
        .object_store_config
        .make_object_store_with_metrics(&metrics)
        .map_err(Error::ObjectStoreParsing)?;

    // The WAL tags its conditional creates so it can recognise its own object
    // when a retried PUT collides with its own hidden success. This layer sits
    // innermost so the read-back reaches the real store, not the cache. A
    // backend that discards object metadata has nowhere to carry the tag, so it
    // is left unwrapped and keeps the un-verified behaviour.
    let object_store: Arc<dyn ObjectStore> = if config
        .object_store_config
        .object_store
        .supports_object_metadata()
    {
        Arc::new(SelfVerifyingCreateStore::new(object_store, &metrics))
    } else {
        object_store
    };

    // setup metrics'd object store:
    let object_store: Arc<dyn ObjectStore> = Arc::new(ObjectStoreMetrics::new(
        object_store,
        Arc::clone(&time_provider) as _,
        "main",
        &metrics,
        config.object_store_config.bucket.as_ref(),
    ));

    // setup cached object store:
    let (object_store, parquet_cache) = if !config.disable_file_cache {
        info!("initialising parquet cache");
        let (object_store, parquet_cache) = create_cached_obj_store_and_oracle(
            object_store,
            Arc::clone(&time_provider) as _,
            Arc::clone(&metrics),
            config.file_cache_size.as_num_bytes(),
            config.file_cache_recency.into(),
            config.parquet_mem_cache_prune_percentage.into(),
            config.parquet_mem_cache_prune_interval.into(),
        );
        (object_store, Some(parquet_cache))
    } else {
        (object_store, None)
    };

    let trace_exporter = config.tracing_config.build()?;

    let parquet_store =
        ParquetStorage::new(Arc::clone(&object_store), StorageId::from("influxdb3"));

    let mut tokio_datafusion_config = config.tokio_datafusion_config;
    tokio_datafusion_config.num_threads = tokio_datafusion_config
        .num_threads
        .or_else(|| NonZeroUsize::new(num_cpus::get()))
        .or_else(|| NonZeroUsize::new(1));
    info!(
        num_threads = tokio_datafusion_config.num_threads.map(|n| n.get()),
        "Creating shared query executor"
    );

    // Resolve query disk-spill mode from flags. `Disabled` (default) preserves
    // the in-memory-only behavior; a spill dir or `--exec-spill-enabled` turns it
    // on so heavy sort/dedup spills to disk instead of OOM-killing the process.
    let query_disk_manager_mode = if let Some(dir) = config.exec_spill_dir.clone() {
        iox_query::exec::DiskManagerMode::Directories(vec![dir])
    } else if config.exec_spill_enabled {
        iox_query::exec::DiskManagerMode::OsTmpDirectory
    } else {
        iox_query::exec::DiskManagerMode::Disabled
    };
    let query_disk_spill_max_bytes = (config.exec_spill_max_mb > 0)
        .then(|| config.exec_spill_max_mb.saturating_mul(1024 * 1024));

    let exec = Arc::new(Executor::new_with_config_and_executor(
        ExecutorConfig {
            target_query_partitions: tokio_datafusion_config.num_threads.unwrap(),
            object_stores: [&parquet_store]
                .into_iter()
                .map(|store| (store.id(), Arc::clone(store.object_store())))
                .collect(),
            metric_registry: Arc::clone(&metrics),
            mem_pool_size: config.exec_mem_pool_size.as_num_bytes(),
            // TODO: need to make these configurable?
            per_query_mem_pool_config: PerQueryMemoryPoolConfig::Disabled,
            heap_memory_limit: None,
            disk_manager_mode: query_disk_manager_mode,
            disk_spill_max_bytes: query_disk_spill_max_bytes,
        },
        DedicatedExecutor::builder(
            "datafusion",
            tokio_datafusion_config
                .builder()
                .map(|mut builder| {
                    builder.enable_all();
                    builder
                })
                .map_err(Error::TokioRuntime)?,
            Arc::clone(&metrics),
        )
        .shutdown_timeout(EXECUTOR_SHUTDOWN_TIMEOUT)
        .build(),
    ));

    // Note: using same metrics registry causes runtime panic.
    let write_path_executor = Arc::new(Executor::new_with_config_and_executor(
        ExecutorConfig {
            // should this be divided? or should this contend for threads with executor that's
            // setup for querying only
            target_query_partitions: tokio_datafusion_config.num_threads.unwrap(),
            object_stores: [&parquet_store]
                .into_iter()
                .map(|store| (store.id(), Arc::clone(store.object_store())))
                .collect(),
            metric_registry: Arc::clone(&write_path_metrics),
            // use as much memory for persistence, can this be UnboundedMemoryPool?
            mem_pool_size: usize::MAX,
            // Write/persist path has an unbounded pool, so it never spills.
            disk_manager_mode: iox_query::exec::DiskManagerMode::Disabled,
            disk_spill_max_bytes: None,
            // These are new additions, just skimming through the code it does not look like we can
            // achieve the same effect as having a separate executor. It looks like it's for "all"
            // queries, it'd be nice to have a filter to say when the query matches this pattern
            // apply these limits. If that's possible maybe we could avoid creating a separate
            // executor.
            per_query_mem_pool_config: PerQueryMemoryPoolConfig::Disabled,
            heap_memory_limit: None,
        },
        DedicatedExecutor::builder(
            "datafusion_write_path",
            tokio_datafusion_config
                .builder()
                .map_err(Error::TokioRuntime)?,
            Arc::clone(&write_path_metrics),
        )
        .shutdown_timeout(EXECUTOR_SHUTDOWN_TIMEOUT)
        .build(),
    ));

    let trace_header_parser = TraceHeaderParser::new()
        .with_jaeger_trace_context_header_name(
            config
                .tracing_config
                .traces_jaeger_trace_context_header_name,
        )
        .with_jaeger_debug_name(config.tracing_config.traces_jaeger_debug_name);

    // Create table index cache configuration from CLI arguments
    let table_index_cache_config = TableIndexCacheConfig {
        max_entries: if config.table_index_cache_max_entries == 0 {
            None
        } else {
            Some(config.table_index_cache_max_entries)
        },
        concurrency_limit: config.table_index_cache_concurrency_limit,
    };

    let persister = Arc::new(
        Persister::new(
            Arc::clone(&object_store),
            Arc::clone(&node_id),
            Arc::clone(&time_provider) as _,
            config.checkpoint_interval.map(|v| v.into()),
        )
        .with_snapshot_parse_concurrency((num_cpus / 2).max(1))
        .with_metrics(&metrics),
    );

    let process_uuid_getter: Arc<dyn ProcessUuidGetter> = Arc::new(ProcessUuidWrapper::new());
    let catalog_limits = CatalogLimits::new(
        CORE_NUM_DBS_LIMIT,
        CORE_NUM_TABLES_LIMIT,
        CORE_NUM_COLUMNS_PER_TABLE_LIMIT,
    );
    // Pick shared vs per-node catalog: explicit flag wins; otherwise default
    // to shared when the operator picked a split mode (writer/compactor/querier).
    // Shared mode keeps one catalog under `_catalog/` for every node; the v3
    // catalog races creates with `PutMode::Create` at any prefix, and migrates
    // a v2 catalog found at the same prefix on first open.
    let shared_catalog = config
        .shared_catalog
        .unwrap_or(config.mode != NodeMode::All);
    if let Some(spec) = config.migration_token_permissions.as_deref() {
        let n = influxdb3_catalog::set_migration_token_permissions(spec)
            .map_err(Error::MigrationTokenPermissions)?;
        info!(
            tokens = n,
            "token permission overrides registered for the v2 → v3 migration"
        );
    }
    let catalog_args = CatalogArgs::new(*config.hard_delete_default_duration);
    let catalog = if shared_catalog {
        info!("opening shared catalog at {SHARED_CATALOG_PREFIX}/");
        Catalog::new_shared_with_shutdown(
            Arc::clone(&node_id),
            Arc::clone(&object_store),
            Arc::clone(&time_provider),
            Arc::clone(&metrics),
            shutdown_manager.register("catalog"),
            Arc::clone(&process_uuid_getter),
            catalog_args,
            catalog_limits,
        )
        .await
        .map_err(Error::InitializeCatalog)?
    } else {
        Catalog::new_with_shutdown(
            Arc::clone(&node_id),
            Arc::clone(&object_store),
            Arc::clone(&time_provider),
            Arc::clone(&metrics),
            shutdown_manager.register("catalog"),
            Arc::clone(&process_uuid_getter),
            catalog_args,
            catalog_limits,
        )
        .await
        .map_err(Error::InitializeCatalog)?
    };
    info!(catalog_uuid = ?catalog.catalog_uuid(), "catalog initialized");

    let retention_handler_token = shutdown_manager.register("retention_handler");
    startup_phase.set("table_index_sync");
    let _table_index_cache = initialize_table_index_cache(
        Arc::clone(&node_id),
        config.retention_check_interval.into(),
        table_index_cache_config,
        &metrics,
        Arc::clone(&object_store),
        Arc::clone(&catalog),
        Arc::clone(&time_provider) as _,
        retention_handler_token,
    )
    .await
        .inspect_err(|_e| {
            warn!("TableIndexCache initialization failed, continuing in degraded state.");
            warn!("Without TableIndexCache, object store cleanup for retention policies and hard deletes will temporarily be unable to proceed; compacted data and queries should not be affected.");
        })
    .unwrap_or(None);

    // Initialize tokens from files if provided and auth is enabled
    if !config.without_auth {
        // Initialize admin token from file if provided
        if let Some(admin_token_file) = &config.admin_token_file
            && let Err(e) = initialize_admin_token_from_file(&catalog, admin_token_file).await
        {
            error!("Failed to initialize admin token from file: {}", e);
            return Err(e);
        }
    }

    // Capture and filter CLI parameters
    let cli_params = cli_params::capture_cli_params(user_params);

    // Reuse the existing node's instance id on restart; generate a fresh one
    // for a brand-new node.
    let instance_id = match catalog.node(&node_id) {
        Some(node) => node.instance_id(),
        None => Arc::from(uuid::Uuid::new_v4().to_string()),
    };
    let _ = catalog
        .register_node(
            &node_id,
            num_cpus as u64,
            vec![influxdb3_catalog::catalog::NodeMode::Core],
            process_uuid_getter,
            instance_id,
            None,
            Some(cli_params),
            0,
        )
        .await
        .map_err(Error::InitializeCatalog)?;
    let node_def = catalog
        .node(&node_id)
        .expect("node should be registered in catalog");
    info!(instance_id = ?node_def.instance_id(), "catalog initialized");

    let last_cache = LastCacheProvider::new_from_catalog_with_background_eviction(
        Arc::clone(&catalog),
        config.last_cache_eviction_interval.into(),
    )
    .await
    .map_err(Error::InitializeLastCache)?;

    let distinct_cache = DistinctCacheProvider::new_from_catalog_with_background_eviction(
        Arc::clone(&time_provider) as _,
        Arc::clone(&catalog),
        config.distinct_cache_eviction_interval.into(),
    )
    .await
    .map_err(Error::InitializeDistinctCache)?;

    // Set the gen1 duration in the catalog; if already set, nothing happens; if set to a different
    // value, we emit a WARN; if some other error occurs we exit.
    let gen1_duration = match catalog
        .set_gen1_duration(config.gen1_duration.as_duration())
        .await
    {
        Ok(_) | Err(CatalogError::AlreadyExists | CatalogError::NoCatalogChange { .. }) => {
            config.gen1_duration
        }
        Err(CatalogError::CannotChangeGenerationDuration { .. }) => {
            let existing: Gen1Duration = catalog
                .get_generation_duration(1)
                .unwrap()
                .try_into()
                .expect("catalog should contain valid gen1 duration");
            warn!(
                existing_secs = existing.as_duration().as_secs(),
                provided_secs = config.gen1_duration.as_duration().as_secs(),
                "cannot change the existing gen1 duration after it has been set"
            );
            existing
        }
        Err(error) => return Err(Error::InitializeCatalog(error)),
    };

    let num_snapshots_to_load =
        config.gen1_lookback_duration.as_secs() / gen1_duration.as_duration().as_secs();

    let n_snapshots_to_load_on_start =
        NonZeroU64::new(MIN_SNAPSHOTS_TO_LOAD_ON_START.max(num_snapshots_to_load))
            .expect("n_snapshots_to_load_on_start is always >= 1");

    let wal_config = WalConfig {
        gen1_duration,
        max_write_buffer_size: config.wal_max_buffered_writes,
        flush_interval: config.wal_flush_interval.into(),
        snapshot_size: config.wal_files_per_snapshot,
        wal_replay_fail_on_error: config.wal_replay_fail_on_error,
    };

    // Shared inventory load, writer lease, persisted files (checkpoints, snapshots, compaction
    // manifests) and WAL replay.
    startup_phase.set("write_buffer_init");

    // Multi-node modes (writer/compactor/querier) participate in the shared
    // inventory: writers publish snapshots there, queriers load peers' files
    // from it, the compactor reads from it. `All` keeps legacy single-node
    // behavior unless the operator explicitly opts in.
    let shared_inventory = if config.mode != NodeMode::All {
        Some(
            influxdb3_write::shared_inventory::SharedInventory::new(Arc::clone(&object_store))
                .with_metrics(&metrics),
        )
    } else {
        None
    };

    // Querier boot-race guard (phantom-ref invariant): register a consumer
    // heartbeat BEFORE the initial inventory load — which can take minutes under
    // heavy backfill. Without this the querier is invisible to the compactor's
    // convergence gate during boot, so the compactor could delete a compaction's
    // inputs that this querier is in the middle of loading → phantom ref / 404.
    // The cursor we publish is the checkpoint baseline: the gate then blocks
    // deletion of every compaction *after* that baseline until our inventory
    // poller's heartbeat advances the cursor. Compactions ≤ baseline are already
    // reflected as removed in the checkpoint's merged state we load, so claiming
    // the baseline is safe. The poller's own heartbeat takes over once it spawns
    // (we stop this one then).
    let boot_heartbeat_stop = Arc::new(tokio::sync::Notify::new());
    if matches!(config.mode, NodeMode::Querier) {
        if let Some(inv) = &shared_inventory {
            let baseline = inv
                .load_latest_checkpoint()
                .await
                .ok()
                .flatten()
                .and_then(|cp| cp.compactions_high_water);
            let now_ms = time_provider.now().timestamp_millis();
            if let Err(e) = inv
                .write_consumer_heartbeat(node_id.as_ref(), baseline.clone(), now_ms)
                .await
            {
                warn!(%e, "failed to publish boot consumer heartbeat");
            }
            let inv = inv.clone();
            let node = node_id.clone();
            let tp = Arc::clone(&time_provider);
            let stop = Arc::clone(&boot_heartbeat_stop);
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = stop.notified() => return,
                        _ = tokio::time::sleep(
                            influxdb3_write::inventory_poller::HEARTBEAT_INTERVAL,
                        ) => {}
                    }
                    let now_ms = tp.now().timestamp_millis();
                    if let Err(e) = inv
                        .write_consumer_heartbeat(node.as_ref(), baseline.clone(), now_ms)
                        .await
                    {
                        warn!(%e, "failed to refresh boot consumer heartbeat");
                    }
                }
            });
        }
    }

    // Writer lease: ensure no other process is also accepting writes against
    // this bucket. Acquired before WAL replay so a stale predecessor can't
    // race the WAL writer.
    let writer_lease_ttl: Duration = config.writer_lease_ttl.into();
    if matches!(config.mode, NodeMode::Writer) && !writer_lease_ttl.is_zero() {
        info!("acquiring writer lease (ttl={:?})", writer_lease_ttl);
        let owner = format!("{}-{}", node_id.as_ref(), *PROCESS_UUID_STR);
        let writer_lease = Arc::new(influxdb3_write::leases::Lease::new(
            influxdb3_write::leases::LeaseConfig::new(
                object_store::path::Path::from("_locks/writer.lease"),
                owner,
                writer_lease_ttl,
            ),
            Arc::clone(&object_store),
        ));
        // A hard-killed predecessor (OOM, autohealing) never releases its
        // lease; the file only ages out over one TTL. Exiting immediately
        // would just crash-loop under a process supervisor until the TTL
        // passes, so wait it out here instead. A *live* holder keeps
        // refreshing, so its lease never expires and the deadline still
        // refuses a genuine duplicate writer.
        let deadline = Instant::now() + writer_lease_ttl + Duration::from_secs(5);
        loop {
            match writer_lease
                .try_acquire(time_provider.now().timestamp_millis())
                .await
            {
                Ok(true) => break,
                Ok(false) => {
                    if Instant::now() >= deadline {
                        return Err(Error::WriteBufferInit(anyhow::anyhow!(
                            "writer lease still held by a live process after waiting \
                             one TTL ({writer_lease_ttl:?}); refusing to start"
                        )));
                    }
                    info!(
                        ttl = ?writer_lease_ttl,
                        "writer lease held by a previous process; waiting for it to expire"
                    );
                }
                Err(e) => {
                    if Instant::now() >= deadline {
                        return Err(Error::WriteBufferInit(anyhow::anyhow!(
                            "failed to acquire writer lease: {e}"
                        )));
                    }
                    warn!(error = %e, "error acquiring writer lease; retrying");
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        influxdb3_write::leases::run(
            writer_lease,
            Arc::clone(&time_provider) as _,
            shutdown_manager.register("writer_lease"),
            Some(influxdb3_write::leases::LeaseMetrics::new(
                &metrics, "writer",
            )),
        );
    }

    let write_buffer_impl = WriteBufferImpl::new(WriteBufferImplArgs {
        persister: Arc::clone(&persister),
        catalog: Arc::clone(&catalog),
        last_cache,
        distinct_cache,
        time_provider: Arc::clone(&time_provider),
        executor: Arc::clone(&write_path_executor),
        wal_config,
        parquet_cache,
        metric_registry: Arc::clone(&metrics),
        snapshotted_wal_files_to_keep: config.snapshotted_wal_files_to_keep,
        query_file_limit: config.query_file_limit,
        n_snapshots_to_load_on_start,
        shutdown: shutdown_manager.register("write_buffer"),
        wal_replay_concurrency_limit: config.wal_replay_concurrency_limit,
        shared_inventory: shared_inventory.clone(),
        parquet_snapshot_concurrency_limit: config.parquet_snapshot_concurrency_limit,
    })
    .await
    .map_err(|e| Error::WriteBufferInit(e.into()))?;

    let persisted_files = write_buffer_impl.persisted_files();

    // Parquet ref validation: evict in-memory references whose objects do
    // not exist (phantom refs from corrupted manifests). Runs at boot and
    // periodically; on the compactor the next inventory checkpoint then
    // propagates the cleaned view durably.
    let ref_validation_interval: Duration = config.ref_validation_interval.into();
    // A querier must not serve queries until its parquet-ref view has converged.
    // Collect one readiness gate per async startup condition and gate `/health`
    // on all of them, so the LB keeps the backend out of rotation until each has
    // fired. Gates are only created on a querier, and only for components that
    // actually run — other modes accumulate none and stay always-ready. A gate
    // that is never created can never deadlock readiness.
    let querier_gated = matches!(config.mode, NodeMode::Querier);
    let mut readiness_gates: Vec<Arc<std::sync::atomic::AtomicBool>> = Vec::new();

    if !ref_validation_interval.is_zero() {
        // Gate 1: first ref-validation sweep evicts compaction-deleted phantom
        // refs, so a freshly booted querier doesn't 404 on the unswept set.
        let first_pass_ready = querier_gated.then(|| {
            let f = Arc::new(std::sync::atomic::AtomicBool::new(false));
            readiness_gates.push(Arc::clone(&f));
            f
        });
        info!(
            interval = ?ref_validation_interval,
            "spawning parquet ref validator"
        );
        influxdb3_write::ref_validator::spawn(influxdb3_write::ref_validator::RefValidatorArgs {
            object_store: Arc::clone(&object_store),
            persisted_files: Arc::clone(&persisted_files),
            interval: ref_validation_interval,
            shutdown: shutdown_manager.register("ref_validator"),
            metric_registry: Arc::clone(&metrics),
            first_pass_ready,
        });
    }

    // Construct WAL tail (Layer C) here — earlier than where the composite
    // wraps the WriteBufferImpl — so the inventory poller can notify it of
    // covered-through WAL sequences and the tail can drop redundant entries.
    let wal_tail_buffer = if matches!(config.mode, NodeMode::Querier) {
        let writer_node_ids: Vec<String> = config
            .writer_node_ids
            .iter()
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().to_string())
            .collect();
        let wal_tail_interval: Duration = config.wal_tail_poll_interval.into();
        if !writer_node_ids.is_empty() && !wal_tail_interval.is_zero() {
            // Guard the recent-data-hole footgun: the querier's WAL tail must
            // hold at least the writer's unpersisted window. The writer keeps up
            // to 3x --wal-snapshot-size WAL periods buffered before force-
            // snapshot; if the tail cap is smaller it evicts un-persisted files
            // whose parquet doesn't exist yet, and recent-window queries silently
            // return EMPTY (June 2026 incident). Warn loudly rather than refuse,
            // so an operator is never blocked from booting in an emergency.
            if is_unsafe_wal_tail_sizing(config.wal_tail_max_files, config.wal_files_per_snapshot) {
                let min_safe = min_safe_wal_tail_files(config.wal_files_per_snapshot);
                warn!(
                    wal_tail_max_files = config.wal_tail_max_files,
                    wal_snapshot_size = config.wal_files_per_snapshot,
                    min_safe_wal_tail_max_files = min_safe,
                    "UNSAFE WAL-tail sizing: --wal-tail-max-files ({}) is below 3x \
                     --wal-snapshot-size ({} -> need >= {}). The querier may evict \
                     un-persisted tail files and return EMPTY results for recent \
                     time windows. Raise --wal-tail-max-files to >= {} (3x \
                     snapshot-size + margin), or lower --wal-snapshot-size.",
                    config.wal_tail_max_files,
                    config.wal_files_per_snapshot,
                    min_safe,
                    min_safe,
                );
            }
            info!(?writer_node_ids, interval = ?wal_tail_interval,
                "enabling layer C (wal tail)");
            let t = influxdb3_write::wal_tail::WalTailBuffer::new(
                Arc::clone(&object_store),
                Arc::clone(&catalog),
                writer_node_ids,
                config.wal_tail_max_files,
            );
            // Seed the persisted high-water from the snapshots folded at boot
            // before the first tick. The inventory poller only evicts on
            // snapshots it folds after boot, so without this a restarted
            // querier replays already-persisted WAL files and double-counts
            // their rows until the writer's next snapshot.
            for (writer, wal_seq) in write_buffer_impl.initial_wal_file_watermarks() {
                t.evict_up_to(&writer, wal_seq);
            }
            Arc::clone(&t).spawn(influxdb3_write::wal_tail::WalTailBufferArgs {
                poll_interval: wal_tail_interval,
                shutdown: shutdown_manager.register("wal_tail"),
                metric_registry: Arc::clone(&metrics),
            });
            Some(t)
        } else {
            None
        }
    } else {
        None
    };

    // Shared inventory high-water handle: the inventory poller publishes its
    // live cursors here and the compactor stamps them into each checkpoint it
    // writes. Only the multi-node compactor writes checkpoints, so only it needs
    // the handle; seed it with the boot-load cursors.
    let inventory_watermarks: Option<influxdb3_write::inventory_poller::SharedInventoryWatermarks> =
        matches!(config.mode, NodeMode::Compactor).then(|| {
            influxdb3_write::inventory_poller::InventoryWatermarks::shared(
                write_buffer_impl.initial_wal_watermarks(),
                write_buffer_impl.initial_wal_file_watermarks(),
                write_buffer_impl.initial_compaction_watermark(),
            )
        });

    // Inventory poller: pulls peer WAL snapshots + compaction manifests into
    // PersistedFiles + catalog without a restart. Only meaningful in modes
    // that share an inventory namespace.
    let inventory_poll_interval: Duration = config.inventory_poll_interval.into();
    if config.mode != NodeMode::All && !inventory_poll_interval.is_zero() {
        if let Some(inv) = &shared_inventory {
            // Gate 2: first poll tick folds the live inventory onto the loaded
            // view, so a querier doesn't return empty results in the cold-load
            // window. Created only here, where the poller actually runs.
            let first_tick_ready = querier_gated.then(|| {
                let f = Arc::new(std::sync::atomic::AtomicBool::new(false));
                readiness_gates.push(Arc::clone(&f));
                f
            });
            info!(
                interval = ?inventory_poll_interval,
                "spawning shared-inventory poller"
            );
            influxdb3_write::inventory_poller::spawn(
                influxdb3_write::inventory_poller::InventoryPollerArgs {
                    inventory: inv.clone(),
                    persisted_files: Arc::clone(&persisted_files),
                    catalog: Arc::clone(&catalog),
                    interval: inventory_poll_interval,
                    initial_wal_watermarks: write_buffer_impl.initial_wal_watermarks(),
                    initial_wal_file_watermarks: write_buffer_impl.initial_wal_file_watermarks(),
                    initial_compaction_watermark: write_buffer_impl.initial_compaction_watermark(),
                    shutdown: shutdown_manager.register("inventory_poller"),
                    wal_tail: wal_tail_buffer.clone(),
                    metric_registry: Arc::clone(&metrics),
                    first_tick_ready,
                    watermarks_out: inventory_watermarks.clone(),
                    // Only queriers heartbeat — they're the consumers that read
                    // compacted files and must converge before deletion.
                    heartbeat_node_id: querier_gated.then(|| node_id.to_string()),
                    time_provider: Arc::clone(&time_provider),
                },
            );
            // The poller's heartbeat now owns liveness (it advances the cursor as
            // it folds). Stop the boot heartbeat so the two don't race the
            // consumer file. The poller publishes its first heartbeat immediately
            // on spawn, so there is no liveness gap at the handoff.
            boot_heartbeat_stop.notify_one();
        }
    }

    // Finalize the readiness probe from the gates collected above. Non-querier
    // modes and degraded configs accumulate no gates → always ready.
    let query_readiness = influxdb3_server::http::ReadinessProbe::from_gates(readiness_gates);

    let object_deleter = Some(Arc::clone(&persisted_files) as _);

    deleter::run(
        DeleteManagerArgs {
            catalog: Arc::clone(&catalog),
            time_provider: Arc::clone(&time_provider),
            object_deleter,
            delete_grace_period: *config.delete_grace_period,
        },
        shutdown_manager.register("delete_manager"),
    );

    info!("setting up background mem check for query buffer");
    background_buffer_checker(
        config.force_snapshot_mem_size.as_num_bytes(),
        *config.force_snapshot_max_age,
        &write_buffer_impl,
    )
    .await;

    // Compaction runs in `all` and `compactor` modes. `writer` and `querier`
    // are explicitly not allowed to compact even if `--enable-compaction`
    // is left at its default `true`.
    let should_compact = config.mode.runs_compaction() && config.enable_compaction;
    if should_compact {
        info!("setting up compaction service ({:?} mode)", config.mode);
        let generation_durations = register_generation_durations(
            &catalog,
            config.gen1_duration.as_duration(),
            [
                config.gen2_duration.map(|d| d.as_duration()),
                config.gen3_duration.map(|d| d.as_duration()),
                config.gen4_duration.map(|d| d.as_duration()),
                config.gen5_duration.map(|d| d.as_duration()),
            ],
        )
        .await?;
        info!(?generation_durations, "compaction generation ladder");
        let compaction_config = influxdb3_write::compaction::CompactionConfig {
            enabled: true,
            interval: config.compaction_interval.into(),
            max_files_per_run: config.max_compaction_files,
            min_files_for_compaction: config.min_files_for_compaction,
            max_concurrent_compactions: config.max_concurrent_compactions,
            generation_durations,
            delete_grace: config.compaction_delete_grace.into(),
            keep_generations_trailing_window: config.keep_generations_trailing_window.into(),
            cold_gc_enabled: config.cold_gc_enabled,
            cold_gc_max_deletes_per_run: config.cold_gc_max_deletes_per_run,
            // Gate deletion of superseded files on queriers having folded the
            // compaction — robust to convergence lag under backfill, where a
            // fixed grace is insufficient. `delete_grace` stays as the small
            // in-flight-query backstop.
            consumer_convergence: Some(influxdb3_write::compaction::ConvergenceConfig {
                staleness_ttl: Duration::from_secs(300),
                max_wait: Duration::from_secs(3600),
                poll_interval: Duration::from_secs(5),
            }),
            checkpoint_every_n_cycles: 10,
            claim_ttl: Duration::from_secs(30 * 60),
            gen1_open_chunk_grace: Some(
                config
                    .compaction_open_chunk_grace
                    .map(Into::into)
                    .unwrap_or_else(|| config.gen1_duration.as_duration()),
            )
            .filter(|grace: &Duration| !grace.is_zero()),
            merge_overlaps_after: config.compaction_merge_overlaps_after.map(Into::into),
            rewrite_compacted_before: config.compaction_rewrite_files_before.map(|before| {
                iox_time::Time::from_datetime(chrono::DateTime::<chrono::Utc>::from(
                    std::time::SystemTime::from(before),
                ))
            }),
        };

        let mut compaction_service = influxdb3_write::compaction::CompactionService::new(
            compaction_config,
            Arc::clone(&catalog),
            Arc::clone(&write_buffer_impl) as Arc<dyn WriteBuffer>,
            Arc::clone(&persister),
            Arc::clone(&write_path_executor),
            Arc::clone(&object_store),
            Arc::clone(&time_provider),
            shutdown_manager.register("compaction"),
            Arc::clone(&metrics),
        );
        if let Some(inv) = &shared_inventory {
            compaction_service = compaction_service.with_shared_inventory(inv.clone());
        }
        if let Some(w) = &inventory_watermarks {
            compaction_service = compaction_service.with_inventory_watermarks(Arc::clone(w));
        }

        // Advisory compactor lease. Skipped when TTL=0 (single-node operator
        // opting out) or when running `all` mode (no peers expected).
        let lease_ttl: Duration = config.compactor_lease_ttl.into();
        if !lease_ttl.is_zero() && matches!(config.mode, NodeMode::Compactor) {
            info!("acquiring compactor lease (ttl={:?})", lease_ttl);
            let lease_owner = format!("{}-{}", node_id.as_ref(), *PROCESS_UUID_STR);
            let lease = Arc::new(influxdb3_write::leases::Lease::new(
                influxdb3_write::leases::LeaseConfig::new(
                    object_store::path::Path::from("_locks/compactor.lease"),
                    lease_owner,
                    lease_ttl,
                ),
                Arc::clone(&object_store),
            ));
            influxdb3_write::leases::run(
                Arc::clone(&lease),
                Arc::clone(&time_provider) as _,
                shutdown_manager.register("compactor_lease"),
                Some(influxdb3_write::leases::LeaseMetrics::new(
                    &metrics,
                    "compactor",
                )),
            );
            compaction_service = compaction_service.with_lease(lease);
        }

        let compaction_service = Arc::new(compaction_service);
        compaction_service.start();
        info!("compaction service started");
    } else if !config.mode.runs_compaction() {
        info!(
            "compaction service disabled (mode={:?} does not run compaction)",
            config.mode
        );
    } else {
        info!("compaction service disabled");
    }

    let processing_engine_env =
        setup_processing_engine_env_manager(&config.processing_engine_config);
    let python_env_metrics = Some(setup_python_env_metrics(&processing_engine_env));
    let plugin_trigger_invocation_registry = setup_plugin_trigger_invocation_registry();
    let plugin_trigger_invocation_metrics = Some(setup_plugin_trigger_invocation_telemetry(
        Arc::clone(&plugin_trigger_invocation_registry),
    ));

    info!("setting up telemetry store");
    let telemetry_store = setup_telemetry_store(TelemetryStoreSetupArgs {
        object_store_config: &config.object_store_config,
        instance_id: node_def.instance_id(),
        num_cpus,
        persisted_files: Some(persisted_files),
        telemetry_endpoint: &config.telemetry_endpoint,
        disable_upload: config.disable_telemetry_upload,
        serve_invocation_method: config.serve_invocation_method,
        catalog_uuid: catalog.catalog_uuid().to_string(),
        processing_engine_metrics: Arc::clone(&catalog) as Arc<dyn ProcessingEngineMetrics>,
        python_env_metrics,
        plugin_trigger_invocation_metrics,
        storage_engine: StorageEngineType::Parquet,
    })
    .await;

    // Querier wraps WriteBufferImpl in a CompositeWriteBuffer so reads see
    // the writer's un-persisted WAL tail (Layer C) in addition to the
    // locally-folded inventory (Layer A). Writer / compactor / all pass the
    // WriteBufferImpl through unchanged.
    let write_buffer: Arc<dyn WriteBuffer> = if matches!(config.mode, NodeMode::Querier) {
        Arc::new(
            influxdb3_write::composite_write_buffer::CompositeWriteBuffer::new(
                Arc::clone(&write_buffer_impl),
                wal_tail_buffer.clone(),
            ),
        ) as Arc<dyn WriteBuffer>
    } else {
        write_buffer_impl
    };

    let common_state = CommonServerState::new(
        Arc::clone(&catalog),
        Arc::clone(&metrics),
        trace_exporter,
        trace_header_parser,
        Arc::clone(&telemetry_store),
    );

    if config.without_auth {
        warn!(
            "server started without auth (`--without-auth` switch), all token creation and regeneration of admin token endpoints are disabled"
        );
    }

    let query_executor = Arc::new(QueryExecutorImpl::new(CreateQueryExecutorArgs {
        catalog: write_buffer.catalog(),
        write_buffer: Arc::clone(&write_buffer),
        exec: Arc::clone(&exec),
        metrics: Arc::clone(&metrics),
        datafusion_config: Arc::new(config.iox_query_datafusion_config.build()),
        query_log_size: config.query_log_max_entries,
        telemetry_store: Arc::clone(&telemetry_store),
        sys_events_store: Arc::clone(&sys_events_store),
        // convert to positive here so that we can avoid double negatives downstream
        started_with_auth: !config.without_auth,
        time_provider: Arc::clone(&time_provider) as _,
        max_concurrent_queries,
    }));

    // Take the listener back from the startup probe — same socket, so the
    // port (including an OS-assigned `:0`) never changes across handover.
    let listener = startup_probe.into_listener().await.map_err(Error::Server)?;
    server_ready.set(1);
    startup_phase.set("serving");

    // Only create recovery listener if explicitly enabled
    let admin_token_recovery_listener = if let Some(addr) = config.admin_token_recovery_bind_address
    {
        info!(%addr, "Admin token recovery endpoint enabled - WARNING: This allows unauthenticated admin token regeneration!");
        Some(TcpListener::bind(*addr).await.map_err(Error::BindAddress)?)
    } else {
        None
    };

    let processing_engine = ProcessingEngineManagerImpl::new_with_options(
        processing_engine_env,
        write_buffer.catalog(),
        node_id,
        Arc::new(InProcessWriteEndpoint::new(
            Arc::clone(&write_buffer) as Arc<dyn influxdb3_write::Bufferer>
        )),
        Arc::new(InProcessQueryEndpoint::new(Arc::clone(&query_executor) as _)),
        Arc::clone(&time_provider) as _,
        ProcessingEngineManagerOptions::new()
            .with_plugin_trigger_invocation_registry(Some(plugin_trigger_invocation_registry))
            .with_async_trigger_concurrency_limit(
                config
                    .processing_engine_config
                    .async_trigger_concurrency_limit,
            ),
    )
    .await
    .map_err(Error::PythonEnvironmentInitialization)?;

    // Update query executor with processing engine reference
    query_executor.set_processing_engine(Arc::clone(&processing_engine));

    let cert_file = config.cert_file;
    let key_file = config.key_file;

    // Start processing engine triggers
    Arc::clone(&processing_engine).start_triggers().await;

    write_buffer
        .wal()
        .add_file_notifier(Arc::clone(&processing_engine) as _);

    let authorizer: Arc<dyn influxdb3_authz::AuthProvider> = if config.without_auth {
        Arc::new(influxdb3_authz::NoAuthAuthenticator)
    } else {
        // Upstream Core wires the bare `TokenAuthenticator`, whose
        // `authorize_action` is a no-op (every valid token acts as admin).
        // The fork enforces token permissions with upstream's catalog-backed
        // authorizer, so read-only and database-scoped tokens are honoured on
        // every API, Flight and the v1 query API included.
        Arc::new(TokenAuthenticatorAndAuthorizer::new(
            Arc::new(TokenAuthenticator::new(
                Arc::clone(&catalog) as _,
                Arc::clone(&time_provider) as _,
            )),
            Arc::clone(&catalog) as _,
        ))
    };

    let endpoint_policy = influxdb3_server::http::EndpointPolicy {
        allow_write: config.mode.runs_ingest(),
        allow_query: config.mode.runs_query(),
    };
    let http = Arc::new(
        if config.test_mode {
            HttpApi::with_test_mode(
                common_state.clone(),
                Arc::clone(&time_provider) as _,
                Arc::clone(&write_buffer),
                Arc::clone(&query_executor) as _,
                Arc::clone(&processing_engine),
                restricted_plugin_trigger_types(&config.processing_engine_config),
                config.max_http_request_size.as_num_bytes(),
                Arc::clone(&authorizer),
                true,
            )
        } else {
            HttpApi::new(
                common_state.clone(),
                Arc::clone(&time_provider) as _,
                Arc::clone(&write_buffer),
                Arc::clone(&query_executor) as _,
                Arc::clone(&processing_engine),
                restricted_plugin_trigger_types(&config.processing_engine_config),
                config.max_http_request_size.as_num_bytes(),
                Arc::clone(&authorizer),
            )
        }
        .with_endpoint_policy(endpoint_policy)
        .with_readiness_gate(query_readiness),
    );

    // Only create recovery server if listener was created
    let admin_token_recovery_server = admin_token_recovery_listener.map(|listener| {
        Server::new(CreateServerArgs {
            common_state: common_state.clone(),
            http: Arc::clone(&http),
            authorizer: Arc::clone(&authorizer),
            listener,
            cert_file: cert_file.clone(),
            key_file: key_file.clone(),
            tls_minimum_version: (&config.tls_minimum_version).into(),
            shutdown_timeout: *config.shutdown_timeout,
        })
    });

    let server = Server::new(CreateServerArgs {
        common_state,
        http: Arc::clone(&http),
        authorizer,
        listener,
        cert_file,
        key_file,
        tls_minimum_version: (&config.tls_minimum_version).into(),
        shutdown_timeout: *config.shutdown_timeout,
    });

    // There are two different select! macros - tokio::select and futures::select
    //
    // tokio::select takes ownership of the passed future "moving" it into the
    // select block. This works well when not running select inside a loop, or
    // when using a future that can be dropped and recreated, often the case
    // with tokio's futures e.g. `channel.recv()`
    //
    // futures::select is more flexible as it doesn't take ownership of the provided
    // future. However, to safely provide this it imposes some additional
    // requirements
    //
    // All passed futures must implement FusedFuture - it is IB to poll a future
    // that has returned Poll::Ready(_). A FusedFuture has an is_terminated()
    // method that indicates if it is safe to poll - e.g. false if it has
    // returned Poll::Ready(_). futures::select uses this to implement its
    // functionality. futures::FutureExt adds a fuse() method that
    // wraps an arbitrary future and makes it a FusedFuture
    //
    // The additional requirement of futures::select is that if the future passed
    // outlives the select block, it must be Unpin or already Pinned

    // Create the FusedFutures that will be waited on before exiting the process
    let signal = wait_for_signal().fuse();
    let paths_without_authz: &'static [&'static str] = config
        .disable_authz
        .unwrap_or_default()
        .get_mapped_endpoints();

    info!(
        ?paths_without_authz,
        "setting up server with authz disabled for paths"
    );

    // Create trace layer before server is consumed by serve()
    #[cfg(all(unix, feature = "operator_socket"))]
    let operator_socket_trace_layer = server.create_http_trace_layer();

    let frontend = serve(
        server,
        frontend_shutdown.clone(),
        startup_timer,
        config.without_auth,
        paths_without_authz,
        config.tcp_listener_file_path,
    )
    .fuse();
    let backend = shutdown_manager.join().fuse();

    // Only start recovery endpoint if server was created
    let recovery_endpoint_enabled = admin_token_recovery_server.is_some();
    let recovery_frontend = if let Some(recovery_server) = admin_token_recovery_server {
        futures::future::Either::Left(
            serve_admin_token_recovery_endpoint(
                recovery_server,
                frontend_shutdown.clone(),
                config.admin_token_recovery_tcp_listener_file_path,
            )
            .fuse(),
        )
    } else {
        // Provide a future that never completes if recovery endpoint is disabled
        futures::future::Either::Right(
            futures::future::pending::<Result<(), influxdb3_server::Error>>().fuse(),
        )
    };

    // Pends forever unless a socket path is configured (Unix only, feature-gated)
    #[cfg(all(unix, feature = "operator_socket"))]
    let operator_socket_frontend = {
        let http = Arc::clone(&http);
        influxdb3_operator_socket::serve(
            config.operator_socket_path.clone(),
            operator_socket_trace_layer,
            frontend_shutdown.clone(),
            move |req| route_operator_request(Arc::clone(&http), req),
        )
        .fuse()
    };

    #[cfg(not(all(unix, feature = "operator_socket")))]
    let operator_socket_frontend =
        futures::future::pending::<influxdb3_operator_socket::Result<()>>().fuse();

    // pin_mut constructs a Pin<&mut T> from a T by preventing moving the T
    // from the current stack frame and constructing a Pin<&mut T> to it
    pin_mut!(signal);
    pin_mut!(frontend);
    pin_mut!(backend);
    pin_mut!(recovery_frontend);
    pin_mut!(operator_socket_frontend);

    let mut res = Ok(());
    let mut recovery_endpoint_active = recovery_endpoint_enabled;

    // Graceful shutdown can be triggered by sending SIGINT or SIGTERM to the
    // process, or by a background task exiting - most likely with an error
    while !frontend.is_terminated() {
        futures::select! {
            // External shutdown signal, e.g., `ctrl+c`
            _ = signal => info!("shutdown requested"),
            // `join` on the `ShutdownManager` has completed
            _ = backend => {
                // If something stops the process on the backend the frontend shutdown should have
                // been signaled in which case we can break the loop here once checking that it
                // has been cancelled.
                //
                // The select! could also pick this branch in the event that the frontend and
                // backend stop at the same time. That shouldn't be an issue so long as the frontend
                // has indeed stopped, so we check on exiting the loop that the frontend has
                // terminated before checking and waiting on the backend.
                if frontend_shutdown.is_cancelled() {
                    break;
                }
                error!("backend shutdown before frontend");
                res = res.and(Err(Error::LostBackend));
            }
            // HTTP/gRPC frontend has stopped
            result = frontend => {
                match result {
                    Ok(_) if frontend_shutdown.is_cancelled() => info!("HTTP/gRPC service shutdown"),
                    Ok(_) => {
                        error!("early HTTP/gRPC service exit");
                        res = res.and(Err(Error::LostHttpGrpc));
                    },
                    Err(error) => {
                        error!("HTTP/gRPC error");
                        res = res.and(Err(Error::Server(error)));
                    },
                }
            },
            // Admin token recovery endpoint has stopped
            recovery_result = recovery_frontend => {
                // Only process recovery endpoint results if it was actually enabled and active
                if recovery_endpoint_enabled && recovery_endpoint_active {
                    match recovery_result {
                        Ok(_) if frontend_shutdown.is_cancelled() => {
                            info!("Admin token recovery service shutdown");
                            // Only break if the main shutdown was also requested
                            if frontend.is_terminated() {
                                break;
                            }
                        }
                        Ok(_) => {
                            // Recovery endpoint can shut down normally after token regeneration
                            // This is expected behavior and should not cause an error
                            info!("Admin token recovery service exited normally after token regeneration");
                            recovery_endpoint_active = false;
                            // Since recovery_frontend is a FusedFuture, it won't be polled again
                            // after completion, so we don't need to do anything else
                            // Continue the loop - do NOT break or call shutdown
                            continue; // Skip shutdown_manager.shutdown() for this iteration
                        }
                        Err(error) => {
                            error!(%error, "admin token recovery service error");
                            res = res.and(Err(Error::Server(error)));
                            // Continue running the main server even if recovery endpoint had an error
                        }
                    }
                }
                // If recovery endpoint was disabled, this branch will never be taken again
                // because pending() futures never complete
            }
            // Operator socket has stopped
            operator_result = operator_socket_frontend => {
                match operator_result {
                    Ok(_) if frontend_shutdown.is_cancelled() => info!("operator socket shutdown"),
                    Ok(_) => {
                        error!("early operator socket exit");
                        res = res.and(Err(Error::LostOperatorSocket));
                    }
                    Err(error) => {
                        error!(%error, "operator socket error");
                        res = res.and(Err(Error::OperatorSocket(error)));
                    }
                }
            }
        }
        shutdown_manager.shutdown()
    }
    // ensure that the frontend has fully terminated so we dont close the connection on any clients
    if !frontend.is_terminated() {
        res = res.and(frontend.await.map_err(Error::Server));
    }
    info!("frontend shutdown completed");

    if !backend.is_terminated() {
        backend.await;
    }
    info!("backend shutdown completed");

    res
}

pub(crate) fn setup_processing_engine_env_manager(
    config: &ProcessingEngineConfig,
) -> ProcessingEngineEnvironmentManager {
    // The venv PipManager would use, when a plugin dir makes one possible.
    let venv_path = config.plugin_dir.as_deref().map(|plugin_dir| {
        environment::venv_path_for(plugin_dir, config.virtual_env_location.as_ref())
    });

    let package_manager: Arc<dyn PythonEnvironmentManager> = if config.disable_package_management {
        // Never build/probe a venv or shell out to pip, regardless of
        // --package-manager; the user manages the venv themselves.
        Arc::new(DisabledPackageManager)
    } else {
        match config.package_manager {
            PackageManager::Pip => Arc::new(PipManager),
            // Keep accepting the historical config value, but do not use uv.
            PackageManager::UV => Arc::new(PipManager),
            PackageManager::Disabled => Arc::new(DisabledPackageManager),
            // Discovery builds the one-per-process venv in the background and probes
            // pip inside it. `ready()` blocks until the build finishes; a venv that
            // cannot be built (or no plugin dir to build one in) means no pip.
            PackageManager::Discover => match venv_path {
                Some(path) => environment::get_or_init_venv(path)
                    .ready()
                    .map(|venv| venv.determine_package_manager())
                    .unwrap_or_else(|_| Arc::new(DisabledManager)),
                None => Arc::new(DisabledManager),
            },
        }
    };

    ProcessingEngineEnvironmentManager {
        plugin_dir: config.plugin_dir.clone(),
        virtual_env_location: config.virtual_env_location.clone(),
        package_manager,
        plugin_dir_only: false,
        plugin_repo: config.plugin_repo.clone(),
    }
}

#[derive(Debug)]
struct PythonEnvironmentMetricsImpl {
    has_python_environment: bool,
}

impl PythonEnvironmentMetricsImpl {
    fn new(environment: &ProcessingEngineEnvironmentManager) -> Self {
        Self {
            has_python_environment: environment.plugin_dir.is_some(),
        }
    }
}

impl PythonEnvironmentMetrics for PythonEnvironmentMetricsImpl {
    fn installed_packages(&self) -> std::result::Result<Vec<String>, MetricsError> {
        if !self.has_python_environment {
            return Ok(Vec::new());
        }

        list_installed_packages().map_err(|error| Box::new(error) as MetricsError)
    }
}

pub(crate) fn setup_python_env_metrics(
    environment: &ProcessingEngineEnvironmentManager,
) -> Arc<dyn PythonEnvironmentMetrics> {
    Arc::new(PythonEnvironmentMetricsImpl::new(environment))
}

fn restricted_plugin_trigger_types(config: &ProcessingEngineConfig) -> Vec<PluginType> {
    config
        .restrict_plugin_triggers_to
        .iter()
        .map(|trigger_type| match trigger_type {
            PluginTriggerType::Wal => PluginType::WalRows,
            PluginTriggerType::Schedule => PluginType::Schedule,
            PluginTriggerType::Request => PluginType::Request,
        })
        .collect()
}

/// `influxdb3_startup_phase{phase=...}`: 1 for the startup phase in progress, 0 for the others.
/// Together with the per-phase pending gauges this shows where a slow startup spends its time.
struct StartupPhase(Metric<U64Gauge>);

impl StartupPhase {
    const PHASES: [&'static str; 4] = [
        "catalog",
        "table_index_sync",
        "write_buffer_init",
        "serving",
    ];

    fn new(registry: &Registry) -> Self {
        Self(registry.register_metric::<U64Gauge>(
            "influxdb3_startup_phase",
            "1 for the startup phase in progress, 0 for the others",
        ))
    }

    fn set(&self, current: &'static str) {
        for phase in Self::PHASES {
            self.0
                .recorder(&[("phase", phase)])
                .set(u64::from(phase == current));
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn initialize_table_index_cache(
    node_id: Arc<str>,
    retention_check_interval: Duration,
    table_index_cache_config: TableIndexCacheConfig,
    metrics: &metric::Registry,
    object_store: Arc<dyn ObjectStore>,
    catalog: Arc<Catalog>,
    time_provider: Arc<dyn TimeProvider>,
    retention_handler_token: ShutdownToken,
) -> Result<Option<TableIndexCache>> {
    let table_index_cache = TableIndexCache::new(
        Arc::clone(&node_id),
        table_index_cache_config,
        Arc::clone(&object_store),
    );
    table_index_cache.register_metrics(metrics);

    info!(
        node_id = &*node_id,
        max_entries = ?table_index_cache_config.max_entries,
        concurrency_limit = table_index_cache_config.concurrency_limit,
        "Initializing table index cache"
    );

    // Initialize table index cache from any existing snapshots
    //
    // This needs to happen before WAL snapshotting, retention handling, or hard deletion could
    // begin executing so we have a quiescent time during which we can transform
    // `PersistedSnapshot` to `TableIndexSnapshot` to `TableIndex` to completion.
    //
    // Logged at warn so the step stays visible under a warn log filter: its duration grows with
    // the snapshot backlog and the server answers 503 until it is done.
    warn!("Syncing table indices from persisted snapshots before WAL replay");
    let sync_start = std::time::Instant::now();
    table_index_cache.initialize().await.map_err(|e| {
        warn!("Failed to initialize table index cache: {}", e);
        Error::WriteBufferInit(anyhow::anyhow!(
            "Failed to initialize table index cache: {}",
            e
        ))
    })?;
    warn!(
        duration_ms = sync_start.elapsed().as_millis(),
        "Synced table indices from persisted snapshots"
    );

    // Create and start the retention period handler
    let retention_handler = Arc::new(RetentionPeriodHandler::new(
        table_index_cache.clone(),
        Arc::clone(&catalog),
        Arc::clone(&time_provider) as _,
        retention_check_interval,
        node_id,
    ));

    tokio::spawn(async move {
        retention_handler
            .background_task(retention_handler_token)
            .await
    });

    Ok(Some(table_index_cache))
}

struct TelemetryStoreSetupArgs<'a> {
    object_store_config: &'a ObjectStoreConfig,
    instance_id: Arc<str>,
    num_cpus: usize,
    persisted_files: Option<Arc<PersistedFiles>>,
    telemetry_endpoint: &'a str,
    disable_upload: bool,
    catalog_uuid: String,
    serve_invocation_method: ServeInvocationMethod,
    processing_engine_metrics: Arc<dyn ProcessingEngineMetrics>,
    python_env_metrics: Option<Arc<dyn PythonEnvironmentMetrics>>,
    plugin_trigger_invocation_metrics: Option<Arc<dyn PluginTriggerInvocationMetrics>>,
    storage_engine: StorageEngineType,
}

async fn setup_telemetry_store(
    TelemetryStoreSetupArgs {
        object_store_config,
        instance_id,
        num_cpus,
        persisted_files,
        telemetry_endpoint,
        disable_upload,
        catalog_uuid,
        serve_invocation_method,
        processing_engine_metrics,
        python_env_metrics,
        plugin_trigger_invocation_metrics,
        storage_engine,
    }: TelemetryStoreSetupArgs<'_>,
) -> Arc<TelemetryStore> {
    let os = std::env::consts::OS;
    let influxdb_pkg_version = env!("CARGO_PKG_VERSION");
    let influxdb_pkg_name = env!("CARGO_PKG_NAME");
    // Following should show influxdb3-0.1.0
    let influx_version = format!("{influxdb_pkg_name}-{influxdb_pkg_version}");
    let obj_store_type = object_store_config.object_store;
    let storage_type = obj_store_type.as_str();
    let args = CreateTelemetryStoreArgs {
        instance_id,
        os: Arc::from(os),
        influx_version: Arc::from(influx_version),
        storage_type: Arc::from(storage_type),
        cores: num_cpus,
        persisted_files: persisted_files.map(|p| p as _),
        telemetry_endpoint: telemetry_endpoint.to_string(),
        catalog_uuid,
        serve_invocation_method,
        processing_engine_metrics,
        python_env_metrics,
        plugin_trigger_invocation_metrics,
        storage_engine,
    };

    if disable_upload {
        debug!("Initializing TelemetryStore with upload disabled.");
        TelemetryStore::new_without_background_runners_from_args(args)
    } else {
        debug!("Initializing TelemetryStore with upload enabled for {telemetry_endpoint}.");
        TelemetryStore::new(args).await
    }
}

async fn background_buffer_checker(
    mem_threshold_bytes: usize,
    max_unsnapshotted_age: Duration,
    write_buffer_impl: &Arc<WriteBufferImpl>,
) {
    debug!(
        mem_threshold_bytes,
        ?max_unsnapshotted_age,
        "setting up background buffer checker"
    );
    check_mem_and_force_snapshot_loop(
        Arc::clone(write_buffer_impl),
        mem_threshold_bytes,
        max_unsnapshotted_age,
        Duration::from_secs(10),
    )
    .await;
}

#[cfg(all(feature = "jemalloc_replacing_malloc", not(target_env = "msvc"),))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// Bake jemalloc heap-profiling defaults into the binary so an OOM/leak
// investigation has data from process start; enabling profiling only at
// triage time misses allocations made before the flip. The MALLOC_CONF
// env var takes precedence at process init, so operators can override
// (`MALLOC_CONF=prof:false` to disable entirely). The macro itself handles
// the per-platform symbol naming (`malloc_conf` vs `_rjem_malloc_conf`).
#[cfg(all(feature = "jemalloc_replacing_malloc", not(target_env = "msvc"),))]
jemalloc_stats::install_default_malloc_conf_for_profiling!();

use influxdb3_write::deleter::DeleteManagerArgs;
#[cfg(tokio_unstable)]
use tokio_metrics_bridge::setup_tokio_metrics;

/// Smallest `--wal-tail-max-files` that still covers the writer's worst-case
/// unpersisted window (3x `--wal-snapshot-size`, the cap before a force
/// snapshot). A tail below this evicts un-persisted files and punches a
/// recent-data hole in querier reads.
fn min_safe_wal_tail_files(wal_snapshot_size: usize) -> usize {
    wal_snapshot_size.saturating_mul(3)
}

/// True when the querier's WAL-tail cap is too small for the configured
/// snapshot size, risking empty results for recent time windows.
fn is_unsafe_wal_tail_sizing(wal_tail_max_files: usize, wal_snapshot_size: usize) -> bool {
    wal_tail_max_files < min_safe_wal_tail_files(wal_snapshot_size)
}

#[cfg(test)]
mod wal_tail_sizing_tests {
    use super::{is_unsafe_wal_tail_sizing, min_safe_wal_tail_files};

    #[test]
    fn min_safe_is_three_times_snapshot_size() {
        assert_eq!(min_safe_wal_tail_files(600), 1800);
        assert_eq!(min_safe_wal_tail_files(20), 60);
        assert_eq!(min_safe_wal_tail_files(0), 0);
    }

    #[test]
    fn flags_unsafe_below_three_times_snapshot_size() {
        // The reported footgun: tail 64 with snapshot-size 600.
        assert!(is_unsafe_wal_tail_sizing(64, 600));
        // Just below the boundary.
        assert!(is_unsafe_wal_tail_sizing(1799, 600));
    }

    #[test]
    fn allows_safe_sizings() {
        // The shipped default pairing.
        assert!(!is_unsafe_wal_tail_sizing(2000, 600));
        // Exactly at the boundary is allowed (>= min_safe).
        assert!(!is_unsafe_wal_tail_sizing(1800, 600));
        // tail 64 is safe only with a small snapshot size.
        assert!(!is_unsafe_wal_tail_sizing(64, 20));
    }
}

#[cfg(any(not(feature = "jemalloc_replacing_malloc"), target_env = "msvc"))]
pub fn build_malloc_conf() -> String {
    "system".to_string()
}

#[cfg(all(feature = "jemalloc_replacing_malloc", not(target_env = "msvc")))]
pub fn build_malloc_conf() -> String {
    tikv_jemalloc_ctl::config::malloc_conf::mib()
        .unwrap()
        .read()
        .unwrap()
        .to_string()
}

pub fn setup_metric_registry() -> Arc<metric::Registry> {
    let registry = Arc::new(metric::Registry::default());

    // See https://prometheus.io/docs/instrumenting/writing_clientlibs/#process-metrics
    registry
        .register_metric::<U64Gauge>(
            "process_start_time_seconds",
            "Start time of the process since unix epoch in seconds.",
        )
        .recorder(&[
            ("product_name", influxdb3_server::PRODUCT_NAME),
            ("version", INFLUXDB3_VERSION.as_ref()),
            ("git_hash", INFLUXDB3_GIT_HASH),
            ("uuid", PROCESS_UUID_STR.as_ref()),
        ])
        .set(PROCESS_START_TIME.timestamp() as u64);

    // Register jemalloc metrics
    #[cfg(all(feature = "jemalloc_replacing_malloc", not(target_env = "msvc")))]
    registry.register_instrument("jemalloc_metrics", jemalloc::JemallocMetrics::new);

    // Register tokio metric for main runtime
    #[cfg(tokio_unstable)]
    setup_tokio_metrics(
        tokio::runtime::Handle::current().metrics(),
        "main",
        Arc::clone(&registry),
    );

    registry
}

/// Initialize an admin token from a JSON file.
///
/// The token file must be in this format: `{"token": "apiv3_...", "name": "custom_name", "expiry_millis": 1234567890}`
///
/// If an admin token with the same name already exists, this function will succeed without creating a duplicate.
/// File permissions should be restricted (0600) to protect the token.
async fn initialize_admin_token_from_file(
    catalog: &Arc<Catalog>,
    token_file: &PathBuf,
) -> Result<()> {
    use sha2::{Digest, Sha512};

    info!(
        "Initializing admin token from file: {}",
        token_file.display()
    );

    // Check file permissions on Unix systems
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = tokio::fs::metadata(token_file).await.map_err(|e| {
            Error::TokenError(CatalogError::unexpected(format!(
                "Failed to read admin token file metadata: {e}",
            )))
        })?;
        let mode = metadata.permissions().mode();
        if mode & 0o077 != 0 {
            warn!(
                "Admin token file has insecure permissions: {:o}. Consider using chmod 0600.",
                mode & 0o777
            );
        }
    }

    // Read file content
    let content = tokio::fs::read_to_string(token_file).await.map_err(|e| {
        Error::TokenError(CatalogError::unexpected(format!(
            "Failed to read admin token file: {e}",
        )))
    })?;

    // Parse JSON format
    let admin_token_file: AdminTokenFile = serde_json::from_str(&content).map_err(|e| {
        Error::TokenError(CatalogError::unexpected(format!(
            "Failed to parse admin token file as JSON: {e}",
        )))
    })?;

    info!(
        "Loaded admin token from file, name: {}",
        admin_token_file.name
    );

    let token = admin_token_file.token;
    let name = admin_token_file.name;
    let expiry_millis = admin_token_file.expiry_millis;

    // Validate token format
    if !token.starts_with("apiv3_") {
        return Err(Error::TokenError(CatalogError::unexpected(
            "Invalid token format: must start with 'apiv3_'",
        )));
    }

    // Compute hash from token (same as authentication does)
    let hash = Sha512::digest(&token).to_vec();

    // Create admin token with computed hash and name
    match catalog
        .create_named_admin_token_with_hash(name.clone(), hash.clone(), expiry_millis)
        .await
    {
        Ok(()) => {
            info!("Admin token '{}' initialized from file", name);
            Ok(())
        }
        Err(CatalogError::TokenNameAlreadyExists(existing_name)) => {
            info!(
                "Admin token '{}' already exists, skipping initialization",
                existing_name
            );
            Ok(())
        }
        Err(CatalogError::TokenHashAlreadyExists) => {
            if let Some(existing_token) =
                influxdb3_authz::TokenProvider::get_token(&**catalog, hash.clone())
            {
                if existing_token.name.as_ref() == name && existing_token.is_admin() {
                    info!(
                        "Admin token '{}' with same token value already exists, skipping initialization",
                        name
                    );
                    Ok(())
                } else {
                    let err = CatalogError::unexpected(format!(
                        "Token hash collision: admin token file refers to token '{name}', but its hash is already used by existing token '{}' (admin={})",
                        existing_token.name,
                        existing_token.is_admin()
                    ));
                    error!("{}", err);
                    Err(Error::TokenError(err))
                }
            } else {
                let err = CatalogError::unexpected(format!(
                    "Token hash collision: admin token file refers to token '{name}', but its hash is already registered in the catalog"
                ));
                error!("{}", err);
                Err(Error::TokenError(err))
            }
        }
        Err(e) => Err(Error::TokenError(e)),
    }
}
