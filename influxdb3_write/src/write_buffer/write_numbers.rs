//! Which of two compacted files holds the later writes.
//!
//! The id of a compacted file tells when it was compacted, not when its rows
//! were written: a compaction that takes old files late gives their rows a
//! higher id than an earlier compaction of newer files. The manifests tell
//! more. Each one names the files that went into its outputs, so every
//! compacted file goes back to the gen1 files of the writer, and the name of a
//! gen1 file has the number of the WAL file that it was persisted from.

use std::sync::Arc;

use hashbrown::{HashMap, HashSet};

use super::persisted_files::{parse_gen1_path, sort_by_persist_order};
use crate::{ParquetFile, PersistedSnapshot};

/// The highest WAL file number in a file. The numbers of two writer nodes do
/// not compare.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WriteNumber {
    node_id: Arc<str>,
    wal_file: u64,
}

/// The write numbers of the compacted files that can be traced back to gen1
/// files of one writer.
#[derive(Debug, Default)]
pub(crate) struct WriteNumbers {
    compacted: HashMap<Arc<str>, WriteNumber>,
}

impl WriteNumbers {
    /// Trace the outputs of all manifests. A manifest can come before the one
    /// that made its inputs: old versions made the id at the start of a job.
    pub(crate) fn from_manifests(manifests: &[PersistedSnapshot]) -> Self {
        let mut numbers = Self::default();
        let mut open: Vec<(&ParquetFile, &[ParquetFile])> = Vec::new();
        for manifest in manifests {
            for (db_id, tables) in manifest.databases.iter() {
                for (table_id, outputs) in tables.tables.iter() {
                    let inputs = manifest
                        .removed_files
                        .get(db_id)
                        .and_then(|tables| tables.tables.get(table_id))
                        .map(Vec::as_slice)
                        .unwrap_or_default();
                    open.extend(outputs.iter().map(|output| (output, inputs)));
                }
            }
        }
        loop {
            let before = open.len();
            open.retain(|(output, inputs)| !numbers.trace(output, inputs));
            if open.is_empty() || open.len() == before {
                return numbers;
            }
        }
    }

    /// Trace one output of a compaction. False if one of its inputs is not
    /// known or if they come from more than one writer.
    pub(crate) fn trace(&mut self, output: &ParquetFile, inputs: &[ParquetFile]) -> bool {
        let mut highest: Option<WriteNumber> = None;
        // A job can write more than one file. Only the inputs that reach into
        // the time range of a file can have rows in it.
        for input in inputs
            .iter()
            .filter(|f| f.max_time >= output.min_time && f.min_time <= output.max_time)
        {
            let Some(number) = self.number(input) else {
                return false;
            };
            match &mut highest {
                None => highest = Some(number),
                Some(highest) if highest.node_id == number.node_id => {
                    highest.wal_file = highest.wal_file.max(number.wal_file);
                }
                Some(_) => return false,
            }
        }
        let Some(highest) = highest else {
            return false;
        };
        self.compacted.insert(Arc::clone(&output.path), highest);
        true
    }

    fn number(&self, file: &ParquetFile) -> Option<WriteNumber> {
        if let Some((node_id, wal_file)) = parse_gen1_path(&file.path) {
            return Some(WriteNumber {
                node_id: node_id.into(),
                wal_file,
            });
        }
        self.compacted.get(&file.path).cloned()
    }

    pub(crate) fn retain(&mut self, live: &HashSet<Arc<str>>) {
        self.compacted.retain(|path, _| live.contains(path));
        self.compacted.shrink_to_fit();
    }

    pub(crate) fn remove(&mut self, files: &[ParquetFile]) {
        for file in files {
            self.compacted.remove(&file.path);
        }
    }

    /// Put files in the order in which their rows were written: as
    /// [`sort_by_persist_order`], and the compacted files among them by their
    /// write number. If one of these has no number, or if they come from more
    /// than one writer, their ids decide.
    pub(crate) fn sort(&self, files: &mut [ParquetFile]) {
        sort_by_persist_order(files);
        let compacted = files.partition_point(|f| f.path.contains("/gen"));
        let compacted = &mut files[..compacted];
        if compacted.len() < 2 || self.compacted.is_empty() {
            return;
        }
        let Some(first) = self.compacted.get(&compacted[0].path) else {
            return;
        };
        if compacted.iter().all(|f| {
            self.compacted
                .get(&f.path)
                .is_some_and(|n| n.node_id == first.node_id)
        }) {
            compacted.sort_by_key(|f| self.compacted[&f.path].wal_file);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use influxdb3_catalog::catalog::CatalogSequenceNumber;
    use influxdb3_id::{DbId, ParquetFileId, TableId};
    use influxdb3_wal::{SnapshotSequenceNumber, WalFileSequenceNumber};

    fn file(id: u64, path: &str, min_time: i64, max_time: i64) -> ParquetFile {
        ParquetFile {
            id: ParquetFileId::from(id),
            path: path.into(),
            size_bytes: 1,
            row_count: 1,
            chunk_time: 0,
            min_time,
            max_time,
        }
    }

    fn gen1(node: &str, wal_file: u64, min_time: i64, max_time: i64) -> ParquetFile {
        let path = format!("{node}/dbs/1/2/2026-12-01/00-00/{wal_file:010}.parquet");
        file(wal_file, &path, min_time, max_time)
    }

    fn compacted(id: u64, min_time: i64, max_time: i64) -> ParquetFile {
        let path = format!("c-0/dbs/db-1/t-2/gen3/2026-12-01/00-00/019ff00d-{id}.parquet");
        file(id, &path, min_time, max_time)
    }

    fn manifest(outputs: &[&ParquetFile], inputs: &[&ParquetFile]) -> PersistedSnapshot {
        let (db_id, table_id) = (DbId::from(1), TableId::from(2));
        let mut manifest = PersistedSnapshot::new(
            "c-0",
            SnapshotSequenceNumber::new(0),
            WalFileSequenceNumber::new(0),
            CatalogSequenceNumber::new(0),
        );
        for output in outputs {
            manifest.add_parquet_file(db_id, table_id, (*output).clone());
        }
        manifest
            .removed_files
            .entry(db_id)
            .or_default()
            .tables
            .entry(table_id)
            .or_default()
            .extend(inputs.iter().map(|f| (*f).clone()));
        manifest
    }

    fn sorted(numbers: &WriteNumbers, files: &[&ParquetFile]) -> Vec<u64> {
        let mut files: Vec<ParquetFile> = files.iter().map(|f| (*f).clone()).collect();
        numbers.sort(&mut files);
        files.iter().map(|f| f.id.as_u64()).collect()
    }

    /// Old rows that were compacted twice, the second time after the newer
    /// rows: the file with the newer rows is the later one. The manifests are
    /// not in the order of the jobs. A gen1 file stays the last.
    #[test]
    fn the_file_with_the_later_writes_is_the_later_file() {
        let (old_1, old_2) = (compacted(100, 0, 50), compacted(102, 0, 50));
        let new = compacted(101, 40, 90);
        let numbers = WriteNumbers::from_manifests(&[
            manifest(&[&old_2], &[&old_1]),
            manifest(&[&new], &[&gen1("w-0", 7, 40, 90), &gen1("w-0", 8, 60, 70)]),
            manifest(&[&old_1], &[&gen1("w-0", 3, 0, 50)]),
        ]);
        let late = gen1("w-0", 5, 40, 40);
        assert_eq!(sorted(&numbers, &[&new, &late, &old_2]), vec![102, 101, 5]);
    }

    /// An output has only the number of the inputs that reach into its range.
    #[test]
    fn each_output_of_a_job_has_its_own_number() {
        let (low, high) = (compacted(100, 0, 49), compacted(101, 50, 99));
        let between = compacted(99, 0, 99);
        let numbers = WriteNumbers::from_manifests(&[
            manifest(
                &[&low, &high],
                &[&gen1("w-0", 3, 0, 40), &gen1("w-0", 9, 60, 99)],
            ),
            manifest(&[&between], &[&gen1("w-0", 5, 0, 99)]),
        ]);
        assert_eq!(
            sorted(&numbers, &[&high, &between, &low]),
            vec![100, 99, 101]
        );
    }

    /// Without a complete trace the ids decide, as before.
    #[test]
    fn the_ids_decide_without_a_complete_trace() {
        let (old, new) = (compacted(102, 0, 50), compacted(101, 40, 90));
        let unknown = compacted(50, 0, 50);
        let one_unknown = WriteNumbers::from_manifests(&[
            manifest(&[&old], &[&unknown]),
            manifest(&[&new], &[&gen1("w-0", 7, 40, 90)]),
        ]);
        assert_eq!(sorted(&one_unknown, &[&old, &new]), vec![101, 102]);

        let two_writers = WriteNumbers::from_manifests(&[
            manifest(&[&old], &[&gen1("w-0", 3, 0, 50)]),
            manifest(&[&new], &[&gen1("w-1", 7, 40, 90)]),
        ]);
        assert_eq!(sorted(&two_writers, &[&old, &new]), vec![101, 102]);
    }
}
