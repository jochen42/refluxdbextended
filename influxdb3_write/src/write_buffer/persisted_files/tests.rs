use crate::{ParquetFileId, YearMonth};
use datafusion::prelude::Expr;
use datafusion::prelude::col;
use datafusion::prelude::lit_timestamp_nano;
use influxdb3_catalog::catalog::CatalogSequenceNumber;
use influxdb3_catalog::catalog::{ColumnDefinition, FieldFamilyMode, TableDefinition};
use influxdb3_wal::{SnapshotSequenceNumber, WalFileSequenceNumber};
use observability_deps::tracing::info;
use pretty_assertions::assert_eq;
use std::sync::Arc;

use super::*;

#[test_log::test(test)]
fn test_get_metrics_after_initial_load() {
    // build_persisted_snapshots produces two snapshots carrying the same 5
    // paths — the boot fold dedupes by path, so only 5 files survive.
    let all_persisted_snapshot_files = build_persisted_snapshots();
    let persisted_file =
        PersistedFiles::new_from_persisted_snapshots(None, Arc::new(all_persisted_snapshot_files));

    let (file_count, size_in_mb, row_count) = persisted_file.get_metrics();

    info!(metrics = ?persisted_file.get_metrics(), "All files metrics");
    assert_eq!(5, file_count);
    assert_eq!(0.25, size_in_mb);
    assert_eq!(50, row_count);
}

#[test_log::test(test)]
fn test_get_metrics_after_update() {
    let all_persisted_snapshot_files = build_persisted_snapshots();
    let persisted_file =
        PersistedFiles::new_from_persisted_snapshots(None, Arc::new(all_persisted_snapshot_files));
    let parquet_files = build_parquet_files("update_", 5);
    let new_snapshot = build_snapshot(parquet_files, 1, 1, 1);
    persisted_file.add_persisted_snapshot_files(new_snapshot);

    let (file_count, size_in_mb, row_count) = persisted_file.get_metrics();

    info!(metrics = ?persisted_file.get_metrics(), "All files metrics");
    assert_eq!(10, file_count);
    assert_eq!(0.5, size_in_mb);
    assert_eq!(100, row_count);
}

#[test_log::test(test)]
fn test_get_metrics_after_update_with_duplicate_file() {
    let all_persisted_snapshot_files = build_persisted_snapshots();
    let already_existing_file = all_persisted_snapshot_files
        .last()
        .unwrap()
        .databases
        .get(&DbId::from(0))
        .unwrap()
        .tables
        .get(&TableId::from(0))
        .unwrap()
        .last()
        .cloned()
        .unwrap();

    let persisted_file =
        PersistedFiles::new_from_persisted_snapshots(None, Arc::new(all_persisted_snapshot_files));
    // 4 files whose paths match already-loaded ones, plus a literal clone of
    // an existing file — every one of them dedupes away, metrics unchanged.
    let mut parquet_files = build_parquet_files("file_", 4);
    info!(all_persisted_files = ?persisted_file, "Full persisted file");
    info!(already_existing_file = ?already_existing_file, "Existing file");
    parquet_files.push(already_existing_file);

    let new_snapshot = build_snapshot(parquet_files, 1, 1, 1);
    persisted_file.add_persisted_snapshot_files(new_snapshot);

    let (file_count, size_in_mb, row_count) = persisted_file.get_metrics();
    info!(all_persisted_files = ?persisted_file, "Full persisted file after");

    info!(metrics = ?persisted_file.get_metrics(), "All files metrics");
    assert_eq!(5, file_count);
    assert_eq!(0.25, size_in_mb);
    assert_eq!(50, row_count);
}

/// Production incident: a checkpoint and a WAL manifest both carried the same
/// file (with different process-local ids), and restart-amplified checkpoints
/// carried it many times over. The querier ended up with 18 copies of one
/// ref, and a compaction removal only dropped one of them — queries then
/// 404'd on the deleted object. Fold must collapse duplicates by path and a
/// removal must drop every copy.
#[test_log::test(test)]
fn test_duplicate_refs_collapse_and_removal_drops_all_copies() {
    let path = "main-writer-0/dbs/3/1/2025-12-20/11-00/0000017361.parquet";
    let file = ParquetFile {
        id: ParquetFileId::from(7),
        path: path.into(),
        size_bytes: 50_000,
        row_count: 10,
        chunk_time: 10,
        min_time: 10,
        max_time: 200,
    };
    let same_file_other_id = ParquetFile {
        id: ParquetFileId::from(99),
        ..file.clone()
    };

    // Checkpoint carries the file twice (restart amplification), the WAL
    // manifest re-adds it under a different id.
    let checkpoint = build_snapshot(vec![file.clone(), file.clone()], 1, 1, 1);
    let wal = build_snapshot(vec![same_file_other_id], 2, 2, 2);
    let persisted_file =
        PersistedFiles::new_from_persisted_snapshots(None, Arc::new(vec![checkpoint, wal]));

    let files = persisted_file.get_files(DbId::from(0), TableId::from(0));
    assert_eq!(1, files.len());

    let mut removal = build_snapshot(vec![], 3, 3, 3);
    let mut removed: SerdeVecMap<DbId, DatabaseTables> = SerdeVecMap::new();
    removed
        .entry(DbId::from(0))
        .or_default()
        .tables
        .entry(TableId::from(0))
        .or_default()
        .push(file.clone());
    removal.removed_files = removed;
    persisted_file.add_persisted_snapshot_files(removal);

    assert!(
        persisted_file
            .get_files(DbId::from(0), TableId::from(0))
            .is_empty()
    );
    let (file_count, _, _) = persisted_file.get_metrics();
    assert_eq!(0, file_count);
}

/// `ParquetFileId`s are process-local counters, so files persisted by
/// different nodes (writer gen1 inputs vs. compactor outputs) can share an
/// id within the same table. Removal must therefore match by path: matching
/// by id removed whichever file happened to sit first in the table vec —
/// in production the compactor output, leaving a stale ref to the deleted
/// gen1 input behind.
#[test_log::test(test)]
fn test_removed_files_match_by_path_across_node_id_collision() {
    let colliding_id = ParquetFileId::from(239);
    let compactor_output = ParquetFile {
        id: colliding_id,
        path: "main-compactor-0/dbs/db-31/t-0/gen4/2025-04-24/00-00/out.parquet".into(),
        size_bytes: 100,
        row_count: 10,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };
    let gen1_input = ParquetFile {
        id: colliding_id,
        path: "main-writer-0/dbs/31/0/2025-04-24/22-25/0000000359.parquet".into(),
        size_bytes: 50,
        row_count: 5,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };

    // Boot fold order: checkpoint (compactor output) first, WAL re-add of the
    // gen1 input second, compaction removal manifest last.
    let checkpoint = build_snapshot(vec![compactor_output.clone()], 1, 1, 1);
    let wal = build_snapshot(vec![gen1_input.clone()], 2, 2, 2);
    let mut removal = build_snapshot(vec![], 3, 3, 3);
    let mut removed: SerdeVecMap<DbId, DatabaseTables> = SerdeVecMap::new();
    removed
        .entry(DbId::from(0))
        .or_default()
        .tables
        .entry(TableId::from(0))
        .or_default()
        .push(gen1_input.clone());
    removal.removed_files = removed;

    let persisted_files = PersistedFiles::new_from_persisted_snapshots(
        None,
        Arc::new(vec![checkpoint, wal, removal]),
    );

    let files = persisted_files.get_files(DbId::from(0), TableId::from(0));
    assert_eq!(1, files.len());
    assert_eq!(compactor_output.path, files[0].path);
}

/// Same collision as above, but the removal arrives at runtime through
/// `add_persisted_snapshot_files` (the inventory-poller path on queriers).
#[test_log::test(test)]
fn test_removed_files_match_by_path_at_runtime() {
    let colliding_id = ParquetFileId::from(3);
    let compactor_output = ParquetFile {
        id: colliding_id,
        path: "main-compactor-0/dbs/db-2/t-1/gen2/2026-06-11/20-00/out.parquet".into(),
        size_bytes: 100,
        row_count: 10,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };
    let gen1_input = ParquetFile {
        id: colliding_id,
        path: "main-writer-0/dbs/2/1/2026-06-11/20-18/0000000120.parquet".into(),
        size_bytes: 50,
        row_count: 5,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };

    let persisted_files = PersistedFiles::new_from_persisted_snapshots(
        None,
        Arc::new(vec![
            build_snapshot(vec![compactor_output.clone()], 1, 1, 1),
            build_snapshot(vec![gen1_input.clone()], 2, 2, 2),
        ]),
    );

    let mut removal = build_snapshot(vec![], 3, 3, 3);
    let mut removed: SerdeVecMap<DbId, DatabaseTables> = SerdeVecMap::new();
    removed
        .entry(DbId::from(0))
        .or_default()
        .tables
        .entry(TableId::from(0))
        .or_default()
        .push(gen1_input.clone());
    removal.removed_files = removed;
    persisted_files.add_persisted_snapshot_files(removal);

    let files = persisted_files.get_files(DbId::from(0), TableId::from(0));
    assert_eq!(1, files.len());
    assert_eq!(compactor_output.path, files[0].path);
}

/// Phantom-ref root cause: a compaction `removed_files` for a writer gen1 file
/// is folded BEFORE the WAL snapshot that adds it (reorder under backfill, or a
/// checkpoint that baked the removal below its high-water while the add sits
/// above it). The removal finds nothing to drop, so without a tombstone the
/// later add resurrects the deleted gen1 file — a phantom ref that 404s. The
/// fold must record a tombstone on the absent removal and suppress the re-add.
#[test_log::test(test)]
fn test_tombstone_suppresses_reordered_readd() {
    let gen1 = ParquetFile {
        id: ParquetFileId::from(1),
        path: "main-writer-0/dbs/24/2/2026-01-10/09-00/0000001800.parquet".into(),
        size_bytes: 50,
        row_count: 5,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };

    let persisted = PersistedFiles::new(None);

    // Removal arrives first, targeting a file not present yet.
    let mut removal = build_snapshot(vec![], 1, 1, 1);
    let mut removed: SerdeVecMap<DbId, DatabaseTables> = SerdeVecMap::new();
    removed
        .entry(DbId::from(0))
        .or_default()
        .tables
        .entry(TableId::from(0))
        .or_default()
        .push(gen1.clone());
    removal.removed_files = removed;
    persisted.add_persisted_snapshot_files(removal);

    // Tombstone recorded; nothing visible.
    assert_eq!(persisted.tombstone_count(), 1);
    assert!(
        persisted
            .get_files(DbId::from(0), TableId::from(0))
            .is_empty()
    );

    // The add lands later — it must be suppressed, not resurrected.
    persisted.add_persisted_snapshot_files(build_snapshot(vec![gen1.clone()], 2, 2, 2));
    assert!(
        persisted
            .get_files(DbId::from(0), TableId::from(0))
            .is_empty(),
        "reordered add resurrected a compaction-deleted gen1 file (phantom ref)"
    );
}

/// The 469K-eviction churn: a long-superseded gen1 gets relisted by a later
/// fold whose WAL seq is far ABOVE the file's own (a periodic full re-fold), so
/// a reorder tombstone keyed to the file's seq would be GC'd by the high-water
/// and let the phantom resurrect, evict, and resurrect again every pass. A
/// validator eviction-tombstone (`ObjectGone`) must survive high-water GC and
/// keep suppressing the re-add — object paths are write-once, so this can never
/// hide live data.
#[test_log::test(test)]
fn test_eviction_tombstone_survives_gc_and_suppresses_readd() {
    let gen1 = ParquetFile {
        id: ParquetFileId::from(1),
        // file stem encodes wal_seq 1800
        path: "main-writer-0/dbs/24/2/2026-01-10/09-00/0000001800.parquet".into(),
        size_bytes: 50,
        row_count: 5,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };

    let persisted = PersistedFiles::new(None);

    // Validator confirmed the object gone and evicted it -> durable tombstone.
    persisted.tombstone_evicted_paths([gen1.path.to_string()]);
    assert_eq!(persisted.tombstone_count(), 1);

    // High-water GC far past the file's own wal_seq (1800) must NOT drop it; a
    // reorder tombstone keyed to 1800 would be collected here.
    persisted.gc_tombstones(
        &std::collections::HashMap::from([("main-writer-0".to_string(), 9_999_999u64)]),
        None,
    );
    assert_eq!(
        persisted.tombstone_count(),
        1,
        "eviction tombstone must survive high-water GC"
    );

    // A later fold relisting the gen1 (seq above the file's own) is suppressed.
    persisted.add_persisted_snapshot_files(build_snapshot(vec![gen1.clone()], 9999, 9999, 9999));
    assert!(
        persisted
            .get_files(DbId::from(0), TableId::from(0))
            .is_empty(),
        "eviction-tombstoned gen1 resurrected by a later re-fold (the 469K churn)"
    );
}

/// A tombstone is dropped once the writer's WAL high-water passes the source
/// snapshot (it can never be re-folded after that, so the file can't re-add).
/// Below the mark it is retained; at/above it is collected.
#[test_log::test(test)]
fn test_tombstone_gc_by_high_water() {
    let gen1 = ParquetFile {
        id: ParquetFileId::from(1),
        path: "main-writer-0/dbs/24/2/2026-01-10/09-00/0000001800.parquet".into(),
        size_bytes: 50,
        row_count: 5,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };
    let persisted = PersistedFiles::new(None);
    let mut removal = build_snapshot(vec![], 1, 1, 1);
    let mut removed: SerdeVecMap<DbId, DatabaseTables> = SerdeVecMap::new();
    removed
        .entry(DbId::from(0))
        .or_default()
        .tables
        .entry(TableId::from(0))
        .or_default()
        .push(gen1.clone());
    removal.removed_files = removed;
    persisted.add_persisted_snapshot_files(removal);
    assert_eq!(persisted.tombstone_count(), 1);

    // High-water still below the source seq (1800): retained.
    persisted.gc_tombstones(
        &std::collections::HashMap::from([("main-writer-0".to_string(), 1799u64)]),
        None,
    );
    assert_eq!(persisted.tombstone_count(), 1);

    // High-water reaches the source seq: collected.
    persisted.gc_tombstones(
        &std::collections::HashMap::from([("main-writer-0".to_string(), 1800u64)]),
        None,
    );
    assert!(persisted.tombstone_count() == 0);
}

/// The common path — add then remove, in order — must NOT leave a tombstone, so
/// the tombstone set stays bounded under normal compaction.
#[test_log::test(test)]
fn test_in_order_removal_leaves_no_tombstone() {
    let gen1 = ParquetFile {
        id: ParquetFileId::from(1),
        path: "main-writer-0/dbs/24/2/2026-01-10/09-00/0000001800.parquet".into(),
        size_bytes: 50,
        row_count: 5,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };
    let persisted = PersistedFiles::new(None);
    persisted.add_persisted_snapshot_files(build_snapshot(vec![gen1.clone()], 1, 1, 1));

    let mut removal = build_snapshot(vec![], 2, 2, 2);
    let mut removed: SerdeVecMap<DbId, DatabaseTables> = SerdeVecMap::new();
    removed
        .entry(DbId::from(0))
        .or_default()
        .tables
        .entry(TableId::from(0))
        .or_default()
        .push(gen1.clone());
    removal.removed_files = removed;
    persisted.add_persisted_snapshot_files(removal);

    assert!(
        persisted
            .get_files(DbId::from(0), TableId::from(0))
            .is_empty()
    );
    assert!(
        persisted.tombstone_count() == 0,
        "in-order removal should not create a tombstone"
    );
}

/// Seeding tombstones from a checkpoint (the querier boot path) suppresses a
/// re-listed gen1 file whose removal sits below the checkpoint high-water.
#[test_log::test(test)]
fn test_seed_tombstones_suppresses_readd() {
    let path = "main-writer-0/dbs/24/2/2026-01-10/09-00/0000001800.parquet".to_owned();
    let gen1 = ParquetFile {
        id: ParquetFileId::from(1),
        path: path.as_str().into(),
        size_bytes: 50,
        row_count: 5,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };
    let persisted = PersistedFiles::new(None);
    persisted.seed_tombstones(vec![(path, 1800)], vec![]);

    persisted.add_persisted_snapshot_files(build_snapshot(vec![gen1], 5, 5, 5));
    assert!(
        persisted
            .get_files(DbId::from(0), TableId::from(0))
            .is_empty(),
        "seeded tombstone did not suppress checkpoint re-add"
    );
}

/// The gen2 case the gen1-only fix missed (prod 404 on
/// `…/gen2/2025-12-28/…019ec5ca….parquet`): a compactor-path file whose removal
/// (gen2→gen3) is folded before its add (gen1→gen2). Compactor paths have a
/// ULID stem so they don't parse as gen1 — the tombstone is keyed on the
/// removing compaction id and GC'd against the compaction high-water.
#[test_log::test(test)]
fn test_compaction_tombstone_suppresses_reordered_readd() {
    let gen2 = ParquetFile {
        id: ParquetFileId::from(1),
        path: "main-compactor-0/dbs/0169c974-24/1e94c01c-2/gen2/2025-12-28/00-00/\
               019ec5ca-d4d7-7ce3-9fd2-dd40ebd3d7eb.parquet"
            .into(),
        size_bytes: 50,
        row_count: 5,
        chunk_time: 0,
        min_time: 0,
        max_time: 100,
    };
    let persisted = PersistedFiles::new(None);

    // gen2→gen3 removal arrives first (removing compaction id 019ec5ff),
    // target not present yet.
    let mut removal = build_snapshot(vec![], 1, 1, 1);
    let mut removed: SerdeVecMap<DbId, DatabaseTables> = SerdeVecMap::new();
    removed
        .entry(DbId::from(0))
        .or_default()
        .tables
        .entry(TableId::from(0))
        .or_default()
        .push(gen2.clone());
    removal.removed_files = removed;
    persisted.add_persisted_compaction_files(removal, "019ec5ff");
    assert_eq!(persisted.tombstone_count(), 1);

    // gen1→gen2 add lands later (older compaction id) — must be suppressed.
    persisted.add_persisted_compaction_files(build_snapshot(vec![gen2], 2, 2, 2), "019ec5aa");
    assert!(
        persisted
            .get_files(DbId::from(0), TableId::from(0))
            .is_empty(),
        "reordered add resurrected a compaction-deleted gen2 file (phantom ref)"
    );

    // GC against the compaction high-water: below the removing id it is kept,
    // at/above it is collected.
    persisted.gc_tombstones(&std::collections::HashMap::new(), Some("019ec5fe"));
    assert_eq!(persisted.tombstone_count(), 1);
    persisted.gc_tombstones(&std::collections::HashMap::new(), Some("019ec5ff"));
    assert!(persisted.tombstone_count() == 0);
}

#[test]
fn test_get_files_with_filters() {
    let parquet_files = (0..100)
        .step_by(10)
        .map(|i| {
            let chunk_time = i;
            ParquetFile {
                id: ParquetFileId::new(),
                path: format!("/path/{i:03}.parquet").into(),
                size_bytes: 1,
                row_count: 1,
                chunk_time,
                min_time: chunk_time,
                max_time: chunk_time + 10,
            }
        })
        .collect();
    let persisted_snapshots = vec![build_snapshot(parquet_files, 0, 0, 0)];
    let persisted_files =
        PersistedFiles::new_from_persisted_snapshots(None, Arc::new(persisted_snapshots));

    struct TestCase<'a> {
        filter: &'a [Expr],
        expected_n_files: usize,
    }

    let test_cases = [
        TestCase {
            filter: &[],
            expected_n_files: 10,
        },
        TestCase {
            filter: &[col("time").gt(lit_timestamp_nano(0))],
            expected_n_files: 10,
        },
        TestCase {
            filter: &[col("time").gt(lit_timestamp_nano(50))],
            expected_n_files: 5,
        },
        TestCase {
            filter: &[col("time").gt(lit_timestamp_nano(90))],
            expected_n_files: 1,
        },
        TestCase {
            filter: &[col("time").gt(lit_timestamp_nano(100))],
            expected_n_files: 0,
        },
        TestCase {
            filter: &[col("time").lt(lit_timestamp_nano(100))],
            expected_n_files: 10,
        },
        TestCase {
            filter: &[col("time").lt(lit_timestamp_nano(50))],
            expected_n_files: 5,
        },
        TestCase {
            filter: &[col("time").lt(lit_timestamp_nano(10))],
            expected_n_files: 1,
        },
        TestCase {
            filter: &[col("time").lt(lit_timestamp_nano(0))],
            expected_n_files: 0,
        },
        TestCase {
            filter: &[col("time")
                .gt(lit_timestamp_nano(20))
                .and(col("time").lt(lit_timestamp_nano(40)))],
            expected_n_files: 2,
        },
        TestCase {
            filter: &[col("time")
                .gt(lit_timestamp_nano(20))
                .and(col("time").lt(lit_timestamp_nano(30)))],
            expected_n_files: 1,
        },
        TestCase {
            filter: &[col("time")
                .gt(lit_timestamp_nano(21))
                .and(col("time").lt(lit_timestamp_nano(29)))],
            expected_n_files: 1,
        },
        TestCase {
            filter: &[col("time")
                .gt(lit_timestamp_nano(0))
                .and(col("time").lt(lit_timestamp_nano(100)))],
            expected_n_files: 10,
        },
    ];

    let table_def = Arc::new(
        TableDefinition::new(
            TableId::from(0),
            "test-tbl".into(),
            vec![ColumnDefinition::timestamp(0)],
            vec![],
            vec![],
            None,
            FieldFamilyMode::Aware,
        )
        .unwrap(),
    );

    for t in test_cases {
        let filter = ChunkFilter::new(&table_def, t.filter).unwrap();
        let filtered_files =
            persisted_files.get_files_filtered(DbId::from(0), TableId::from(0), &filter);
        assert_eq!(
            t.expected_n_files,
            filtered_files.len(),
            "wrong number of filtered files:\n\
            result: {filtered_files:?}\n\
            filter provided: {filter:?}"
        );
    }
}

/// Folding many snapshots at once gives the same state as folding them one by
/// one: files and their order, metrics, and tombstones. The input has files
/// that are added twice, removed before their add, removed twice, and copies of
/// one path in the list at the start.
#[test]
fn many_snapshots_at_once_give_the_state_of_one_by_one() {
    for seed in 1..=200u64 {
        let mut state = seed;
        let mut random = |below: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % below
        };
        let file = |random: &mut dyn FnMut(u64) -> u64| {
            let n = random(40);
            let path = match n % 3 {
                0 => format!("node-0/dbs/0/0/2026-12-01/00-00/{n:010}.parquet"),
                1 => format!("node-0/dbs/0/0/gen2/2026-12-01/00-00/{n}.parquet"),
                _ => format!("other/{n}.parquet"),
            };
            ParquetFile {
                id: ParquetFileId::from(n),
                path: path.into(),
                size_bytes: 1_000_000 * (n + 1),
                row_count: n + 1,
                chunk_time: 0,
                min_time: n as i64,
                max_time: n as i64,
            }
        };
        let place = |random: &mut dyn FnMut(u64) -> u64| {
            (
                DbId::from(random(2) as u32),
                TableId::from(random(2) as u32),
            )
        };
        let mut start = Inner::default();
        for _ in 0..random(12) {
            let (db_id, table_id) = place(&mut random);
            let file = file(&mut random);
            start.parquet_files_count += 1;
            start.parquet_files_row_count += file.row_count;
            start.parquet_files_size_mb += as_mb(file.size_bytes);
            start
                .files
                .entry(db_id)
                .or_default()
                .entry(table_id)
                .or_default()
                .push(file);
        }
        let mut one_by_one = Inner {
            files: start.files.clone(),
            ..Default::default()
        };
        one_by_one.parquet_files_count = start.parquet_files_count;
        one_by_one.parquet_files_row_count = start.parquet_files_row_count;
        one_by_one.parquet_files_size_mb = start.parquet_files_size_mb;

        let snapshots: Vec<PersistedSnapshot> = (0..30)
            .map(|n| {
                let mut snapshot = build_snapshot(vec![], n, n, n);
                for _ in 0..random(4) {
                    let (db_id, table_id) = place(&mut random);
                    snapshot.add_parquet_file(db_id, table_id, file(&mut random));
                }
                for _ in 0..random(4) {
                    let (db_id, table_id) = place(&mut random);
                    snapshot
                        .removed_files
                        .entry(db_id)
                        .or_default()
                        .tables
                        .entry(table_id)
                        .or_default()
                        .push(file(&mut random));
                }
                snapshot
            })
            .collect();

        for snapshot in snapshots.clone() {
            one_by_one.add_persisted_snapshot(snapshot, None);
        }
        let mut at_once = start;
        at_once.add_persisted_snapshots(snapshots);

        assert_eq!(one_by_one.files, at_once.files, "seed {seed}");
        assert_eq!(one_by_one.parquet_files_count, at_once.parquet_files_count);
        assert_eq!(
            one_by_one.parquet_files_row_count,
            at_once.parquet_files_row_count
        );
        assert_eq!(
            one_by_one.parquet_files_size_mb,
            at_once.parquet_files_size_mb
        );
        let tombstones = |inner: &Inner| {
            let mut all: Vec<String> = inner
                .removed_tombstones
                .iter()
                .map(|(path, gc)| format!("{path} {gc:?}"))
                .collect();
            all.sort();
            all
        };
        assert_eq!(tombstones(&one_by_one), tombstones(&at_once), "seed {seed}");
    }
}

fn build_persisted_snapshots() -> Vec<PersistedSnapshot> {
    let mut all_persisted_snapshot_files = Vec::new();
    let parquet_files_1 = build_parquet_files("file_", 5);
    all_persisted_snapshot_files.push(build_snapshot(parquet_files_1, 1, 1, 1));

    let parquet_files_2 = build_parquet_files("file_", 5);
    all_persisted_snapshot_files.push(build_snapshot(parquet_files_2, 2, 2, 2));

    all_persisted_snapshot_files
}

fn build_snapshot(
    parquet_files: Vec<ParquetFile>,
    snapshot_id: u64,
    wal_id: u64,
    catalog_id: u64,
) -> PersistedSnapshot {
    let snap1 = SnapshotSequenceNumber::new(snapshot_id);
    let wal1 = WalFileSequenceNumber::new(wal_id);
    let cat1 = CatalogSequenceNumber::new(catalog_id);
    let mut new_snapshot = PersistedSnapshot::new("sample-host-id".to_owned(), snap1, wal1, cat1);
    parquet_files.into_iter().for_each(|file| {
        // TODO: Check why `add_parquet_file` method does not check if file is
        //       already present. This is checked when trying to add a new PersistedSnapshot
        //       as part of snapshotting process.
        new_snapshot.add_parquet_file(DbId::from(0), TableId::from(0), file);
    });
    new_snapshot
}

fn build_parquet_files(prefix: &str, num_files: u32) -> Vec<ParquetFile> {
    let parquet_files: Vec<ParquetFile> = (0..num_files)
        .map(|i| ParquetFile {
            id: ParquetFileId::new(),
            path: format!("/random/path/{prefix}_{i}.parquet").into(),
            size_bytes: 50_000,
            row_count: 10,
            chunk_time: 10,
            min_time: 10,
            max_time: 200,
        })
        .collect();
    parquet_files
}

#[tokio::test]
async fn test_remove_files_for_deletion_deleted_database() {
    let parquet_files = build_parquet_files("file_", 5);
    let mut snapshot = build_snapshot(parquet_files.clone(), 1, 1, 1);

    // Add files to a second database
    let db_id2 = DbId::from(1);
    let table_id2 = TableId::from(1);
    let more_files = build_parquet_files("db2_", 3);
    for file in more_files.iter() {
        snapshot.add_parquet_file(db_id2, table_id2, file.clone());
    }

    let persisted_files =
        PersistedFiles::new_from_persisted_snapshots(None, Arc::new(vec![snapshot]));

    // Delete the first database
    persisted_files
        .delete_database(DbId::from(0))
        .await
        .unwrap();

    // Create a mock catalog that returns no retention periods
    let catalog = Catalog::new_in_memory("test").await.unwrap();

    let removed = persisted_files.remove_files_for_deletion(catalog);

    // Verify all files from database 0 are removed
    assert_eq!(removed.len(), 1);
    let db_tables = removed.get(&DbId::from(0)).unwrap();
    assert_eq!(db_tables.tables.len(), 1);
    let table_files = db_tables.tables.get(&TableId::from(0)).unwrap();
    assert_eq!(table_files.len(), 5);

    // Verify database 1 files remain
    let remaining_files = persisted_files.get_files(db_id2, table_id2);
    assert_eq!(remaining_files.len(), 3);

    // Verify metrics are updated
    let (file_count, size_mb, row_count) = persisted_files.get_metrics();
    assert_eq!(file_count, 3);
    assert!((size_mb - 0.15).abs() < 0.0001); // 3 files * 50_000 bytes (check with epsilon for floating point)
    assert_eq!(row_count, 30); // 3 files * 10 rows
}

#[tokio::test]
async fn test_remove_files_for_deletion_deleted_tables() {
    let parquet_files = build_parquet_files("file_", 3);
    let mut snapshot = build_snapshot(parquet_files.clone(), 1, 1, 1);

    // Add files to multiple tables in the same database
    let db_id = DbId::from(0);
    let table_id1 = TableId::from(0);
    let table_id2 = TableId::from(1);
    let table_id3 = TableId::from(2);

    let table2_files = build_parquet_files("table2_", 4);
    for file in table2_files.iter() {
        snapshot.add_parquet_file(db_id, table_id2, file.clone());
    }

    let table3_files: Vec<ParquetFile> = build_parquet_files("table_3", 2);
    for file in table3_files.iter() {
        snapshot.add_parquet_file(db_id, table_id3, file.clone());
    }

    let persisted_files =
        PersistedFiles::new_from_persisted_snapshots(None, Arc::new(vec![snapshot]));

    // Delete specific tables
    persisted_files
        .delete_table(db_id, table_id1)
        .await
        .unwrap();
    persisted_files
        .delete_table(db_id, table_id3)
        .await
        .unwrap();

    let catalog = Catalog::new_in_memory("test").await.unwrap();

    let removed = persisted_files.remove_files_for_deletion(catalog);

    // Verify only tables 1 and 3 are removed
    assert_eq!(removed.len(), 1);
    let db_tables = removed.get(&db_id).unwrap();
    assert_eq!(db_tables.tables.len(), 2);

    let table1_removed = db_tables.tables.get(&table_id1).unwrap();
    assert_eq!(table1_removed.len(), 3);

    let table3_removed = db_tables.tables.get(&table_id3).unwrap();
    assert_eq!(table3_removed.len(), 2);

    // Verify table 2 remains
    let table2_remaining = persisted_files.get_files(db_id, table_id2);
    assert_eq!(table2_remaining.len(), 4);

    // Verify metrics
    let (file_count, size_mb, row_count) = persisted_files.get_metrics();
    assert_eq!(file_count, 4);
    assert_eq!(size_mb, 0.2); // 4 files * 50_000 bytes
    assert_eq!(row_count, 40); // 4 files * 10 rows
}

#[tokio::test]
async fn test_remove_files_for_deletion_clears_deleted_data() {
    let parquet_files = build_parquet_files("file_", 3);
    let snapshot = build_snapshot(parquet_files.clone(), 1, 1, 1);
    let persisted_files =
        PersistedFiles::new_from_persisted_snapshots(None, Arc::new(vec![snapshot]));

    // Delete a database
    persisted_files
        .delete_database(DbId::from(0))
        .await
        .unwrap();

    // Verify deleted_data is populated
    {
        let inner = persisted_files.inner.read();
        assert_eq!(inner.deleted_data.len(), 1);
    }

    let catalog = Catalog::new_in_memory("test").await.unwrap();

    persisted_files.remove_files_for_deletion(catalog);

    // Verify deleted_data is cleared after removal
    {
        let inner = persisted_files.inner.read();
        assert_eq!(inner.deleted_data.len(), 0);
    }
}

fn build_checkpoint(
    year_month: &str,
    parquet_files: Vec<ParquetFile>,
    pending_removed: Vec<ParquetFile>,
) -> PersistedSnapshotCheckpoint {
    let db_id = DbId::from(0);
    let table_id = TableId::from(0);

    let year_month: YearMonth = year_month.parse().unwrap();
    let mut checkpoint = PersistedSnapshotCheckpoint::new("test-node".to_string(), year_month);

    for file in parquet_files {
        checkpoint.add_file(db_id, table_id, file);
    }

    for file in pending_removed {
        checkpoint.add_pending_removed(db_id, table_id, file);
    }

    checkpoint
}

#[test]
fn test_new_from_checkpoints_single_checkpoint() {
    let parquet_files = build_parquet_files("jan_", 5);
    let checkpoint = build_checkpoint("2025-01", parquet_files, vec![]);

    let persisted_files =
        PersistedFiles::new_from_checkpoints_and_snapshots(None, vec![checkpoint], vec![]);

    let (file_count, size_mb, row_count) = persisted_files.get_metrics();
    assert_eq!(5, file_count);
    assert_eq!(0.25, size_mb); // 5 files * 50_000 bytes
    assert_eq!(50, row_count); // 5 files * 10 rows
}

#[test]
fn test_new_from_checkpoints_multiple_months() {
    let jan_files = build_parquet_files("jan_", 3);
    let feb_files = build_parquet_files("feb_", 4);

    let jan_checkpoint = build_checkpoint("2025-01", jan_files, vec![]);
    let feb_checkpoint = build_checkpoint("2025-02", feb_files, vec![]);

    // Pass checkpoints in reverse order to test sorting
    let persisted_files = PersistedFiles::new_from_checkpoints_and_snapshots(
        None,
        vec![feb_checkpoint, jan_checkpoint],
        vec![],
    );

    let (file_count, size_mb, row_count) = persisted_files.get_metrics();
    assert_eq!(7, file_count);
    assert_eq!(0.35, size_mb); // 7 files * 50_000 bytes
    assert_eq!(70, row_count); // 7 files * 10 rows
}

#[test]
fn test_new_from_checkpoints_with_pending_removed() {
    // Create a file that exists in January
    let jan_file = ParquetFile {
        id: ParquetFileId::new(),
        path: "/jan/file.parquet".into(),
        size_bytes: 50_000,
        row_count: 10,
        chunk_time: 10,
        min_time: 10,
        max_time: 200,
    };

    let jan_checkpoint = build_checkpoint("2025-01", vec![jan_file.clone()], vec![]);

    // February has pending_removed referencing the January file
    let feb_files = build_parquet_files("feb_", 2);
    let feb_checkpoint = build_checkpoint("2025-02", feb_files, vec![jan_file]);

    let persisted_files = PersistedFiles::new_from_checkpoints_and_snapshots(
        None,
        vec![jan_checkpoint, feb_checkpoint],
        vec![],
    );

    let (file_count, size_mb, row_count) = persisted_files.get_metrics();
    // Jan had 1 file, Feb added 2, then Feb's pending_removed removed 1 from Jan
    assert_eq!(2, file_count);
    assert!((size_mb - 0.1).abs() < 0.0001); // 2 files * 50_000 bytes
    assert_eq!(20, row_count); // 2 files * 10 rows
}

#[test]
fn test_new_from_checkpoints_with_additional_snapshots() {
    let jan_files = build_parquet_files("jan_", 3);
    let jan_checkpoint = build_checkpoint("2025-01", jan_files, vec![]);

    // Additional snapshot with more files
    let snapshot_files = build_parquet_files("snapshot_", 2);
    let snapshot = build_snapshot(snapshot_files, 10, 10, 10);

    let persisted_files = PersistedFiles::new_from_checkpoints_and_snapshots(
        None,
        vec![jan_checkpoint],
        vec![snapshot],
    );

    let (file_count, size_mb, row_count) = persisted_files.get_metrics();
    assert_eq!(5, file_count); // 3 from checkpoint + 2 from snapshot
    assert_eq!(0.25, size_mb);
    assert_eq!(50, row_count);
}

#[test]
fn test_new_from_checkpoints_empty() {
    let persisted_files = PersistedFiles::new_from_checkpoints_and_snapshots(None, vec![], vec![]);

    let (file_count, size_mb, row_count) = persisted_files.get_metrics();
    assert_eq!(0, file_count);
    assert_eq!(0.0, size_mb);
    assert_eq!(0, row_count);
}

#[test]
fn test_new_from_checkpoints_pending_removed_missing_db() {
    // Create a pending_removed that references a non-existent database
    let missing_file = ParquetFile {
        id: ParquetFileId::new(),
        path: "/missing/file.parquet".into(),
        size_bytes: 50_000,
        row_count: 10,
        chunk_time: 10,
        min_time: 10,
        max_time: 200,
    };

    // Checkpoint has no files but has pending_removed
    let checkpoint = build_checkpoint("2025-01", vec![], vec![missing_file]);

    // Should not panic, just skip the missing reference
    let persisted_files =
        PersistedFiles::new_from_checkpoints_and_snapshots(None, vec![checkpoint], vec![]);

    let (file_count, _, _) = persisted_files.get_metrics();
    assert_eq!(0, file_count);
}

#[test]
fn parse_gen1_path_accepts_split_chunk_ordinal_suffix() {
    assert_eq!(
        parse_gen1_path("writer-a/dbs/1/2/2026-09-05/14-00/0000001337.parquet"),
        Some(("writer-a".to_string(), 1337))
    );
    // upstream >= 3.9.11: the n-th split chunk of one snapshot appends `-n`
    // and shares the WAL sequence with its siblings
    assert_eq!(
        parse_gen1_path("writer-a/dbs/1/2/2026-09-05/14-00/0000001337-2.parquet"),
        Some(("writer-a".to_string(), 1337))
    );
    // compactor output (ULID stem under genN) and malformed stems never parse
    assert_eq!(
        parse_gen1_path("compactor/dbs/1-x/2-y/gen2/2026-09-05/14-00/01J8ZK9Q7YV4S.parquet"),
        None
    );
    assert_eq!(
        parse_gen1_path("writer-a/dbs/1/2/2026-09-05/14-00/0000001337-.parquet"),
        None
    );
    assert_eq!(
        parse_gen1_path("writer-a/dbs/1/2/2026-09-05/14-00/0000001337-x.parquet"),
        None
    );
    assert_eq!(
        parse_gen1_path("/dbs/1/2/2026-09-05/14-00/0000001337.parquet"),
        None
    );
}

fn build_snapshot_removing(db_id: DbId, table_id: TableId, snapshot_id: u64) -> PersistedSnapshot {
    let mut snapshot = build_snapshot(vec![], snapshot_id, snapshot_id, snapshot_id);
    let file = build_parquet_files("removed_", 1).pop().unwrap();
    snapshot
        .removed_files
        .entry(db_id)
        .or_default()
        .tables
        .entry(table_id)
        .or_default()
        .push(file);
    snapshot
}

#[test]
fn test_remove_files_by_id_non_contiguous() {
    let mut files = build_parquet_files("file_", 6);
    let all_ids: Vec<ParquetFileId> = files.iter().map(|f| f.id).collect();
    // Removing every other file leaves gaps that `swap_remove` fills from the back, so an
    // element that lands in a gap must already have been tested.
    let ids: HashSet<ParquetFileId> = all_ids.iter().copied().step_by(2).collect();

    let removed = remove_files_by_id(&mut files, &ids);

    assert_eq!(
        RemovedFiles {
            count: 3,
            size_bytes: 150_000,
            row_count: 30,
        },
        removed
    );
    let mut remaining: Vec<ParquetFileId> = files.iter().map(|f| f.id).collect();
    remaining.sort_unstable();
    let mut expected: Vec<ParquetFileId> = all_ids.iter().copied().skip(1).step_by(2).collect();
    expected.sort_unstable();
    assert_eq!(expected, remaining);

    // Ids that are not present remove nothing.
    let absent: HashSet<ParquetFileId> = ids;
    assert_eq!(
        RemovedFiles::default(),
        remove_files_by_id(&mut files, &absent)
    );
    assert_eq!(3, files.len());
}

/// Fold one snapshot with a fresh tombstone set (upstream's two-argument fold).
fn fold(snapshot: &PersistedSnapshot, files: &mut DatabaseToTables) -> SnapshotFoldDelta {
    update_persisted_files_with_snapshot(snapshot, files, &mut HashMap::new(), None)
}

#[test]
fn test_removed_files_drop_previously_merged_files() {
    let parquet_files = build_parquet_files("file_", 5);
    let adding = build_snapshot(parquet_files.clone(), 1, 1, 1);
    let mut removing = build_snapshot(vec![], 2, 2, 2);
    removing
        .removed_files
        .entry(DbId::from(0))
        .or_default()
        .tables
        .entry(TableId::from(0))
        .or_default()
        .extend(parquet_files.iter().step_by(2).cloned());
    let mut files: DatabaseToTables = HashMap::new();

    let added = fold(&adding, &mut files);
    let removed = fold(&removing, &mut files);

    assert_eq!(5, added.added_count);
    assert_eq!(
        (3, 150_000, 30),
        (
            removed.removed_count,
            removed.removed_size_bytes,
            removed.removed_row_count
        )
    );
    let mut remaining: Vec<ParquetFileId> = files[&DbId::from(0)][&TableId::from(0)]
        .iter()
        .map(|f| f.id)
        .collect();
    remaining.sort_unstable();
    let mut expected: Vec<ParquetFileId> = parquet_files
        .iter()
        .skip(1)
        .step_by(2)
        .map(|f| f.id)
        .collect();
    expected.sort_unstable();
    assert_eq!(expected, remaining);
}

#[test]
fn test_removed_files_for_unmerged_ids_change_nothing() {
    // A removal for an id the table does not hold must leave the table untouched, including
    // when the removal is merged before the snapshot that added the file.
    let parquet_files = build_parquet_files("file_", 3);
    let adding = build_snapshot(parquet_files, 1, 1, 1);
    let removing = build_snapshot_removing(DbId::from(0), TableId::from(0), 2);
    let mut files: DatabaseToTables = HashMap::new();

    let added = fold(&adding, &mut files);
    let removed = fold(&removing, &mut files);

    assert_eq!(3, added.added_count);
    assert_eq!(
        (0, 0, 0),
        (
            removed.removed_count,
            removed.removed_size_bytes,
            removed.removed_row_count
        )
    );
    assert_eq!(3, files[&DbId::from(0)][&TableId::from(0)].len());
}

#[test]
fn persist_order_puts_compacted_files_before_gen1_files() {
    let file = |id: u64, path: &str| ParquetFile {
        id: ParquetFileId::from(id),
        path: path.into(),
        size_bytes: 1,
        row_count: 1,
        chunk_time: 0,
        min_time: 0,
        max_time: 1,
    };
    // The compaction that wrote file 9 ran while the writer persisted file 6.
    let mut files = vec![
        file(7, "w/dbs/1/2/2026-12-20/07-00/0000000007.parquet"),
        file(9, "c/dbs/db-1/t-2/gen3/2026-12-19/00-00/b.parquet"),
        file(6, "w/dbs/1/2/2026-12-20/07-00/0000000006.parquet"),
        file(4, "c/dbs/db-1/t-2/gen2/2026-12-20/06-00/a.parquet"),
    ];
    sort_by_persist_order(&mut files);
    let ids: Vec<u64> = files.iter().map(|f| f.id.as_u64()).collect();
    assert_eq!(ids, vec![4, 9, 6, 7]);
}
