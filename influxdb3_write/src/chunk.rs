use arrow::array::RecordBatch;
use data_types::{ChunkId, ChunkOrder, PartitionHashId, PartitionKey, TableId};
use datafusion::common::Statistics;
use iox_query::chunk_statistics::ChunkStatistics;
use iox_query::{QueryChunk, QueryChunkData};
use parquet_file::storage::DataSourceExecInput;
use schema::Schema;
use schema::sort::SortKey;
use std::any::Any;
use std::sync::{Arc, LazyLock};

/// The partition id of every chunk that a query or a compaction reads.
///
/// The planner deduplicates only chunks that share a partition id: it takes a
/// partition as a set of rows whose primary keys are in no other partition
/// (`iox_query::physical_optimizer::dedup::split::SplitDedup`). An id derived
/// from the `chunk_time` of a file does not have this property here. A
/// compaction output starts at the lowest time of its inputs and can cover
/// more than one window of its generation, so two files that hold a row for
/// the same primary key can have different chunk times. With one id for all
/// chunks, the time ranges of the chunks alone decide which chunks the planner
/// deduplicates together.
pub fn query_chunk_partition_id() -> PartitionHashId {
    static ID: LazyLock<PartitionHashId> =
        LazyLock::new(|| PartitionHashId::new(TableId::new(0), &PartitionKey::from("all")));
    ID.clone()
}

#[derive(Debug)]
pub struct BufferChunk {
    pub batches: Vec<RecordBatch>,
    pub schema: Schema,
    pub stats: Arc<ChunkStatistics>,
    pub partition_id: PartitionHashId,
    pub sort_key: Option<SortKey>,
    pub id: data_types::ChunkId,
    pub chunk_order: data_types::ChunkOrder,
}

impl QueryChunk for BufferChunk {
    fn stats(&self) -> Arc<Statistics> {
        Arc::clone(&self.stats.statistics())
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn partition_id(&self) -> &PartitionHashId {
        &self.partition_id
    }

    fn sort_key(&self) -> Option<&SortKey> {
        self.sort_key.as_ref()
    }

    fn id(&self) -> data_types::ChunkId {
        self.id
    }

    fn may_contain_pk_duplicates(&self) -> bool {
        true
    }

    fn data(&self) -> QueryChunkData {
        QueryChunkData::in_mem(self.batches.clone(), Arc::clone(self.schema.inner()))
    }

    fn chunk_type(&self) -> &str {
        "BufferChunk"
    }

    fn order(&self) -> data_types::ChunkOrder {
        self.chunk_order
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Debug)]
pub struct ParquetChunk {
    pub schema: Schema,
    pub stats: Arc<ChunkStatistics>,
    pub partition_id: PartitionHashId,
    pub sort_key: Option<SortKey>,
    pub id: ChunkId,
    pub chunk_order: ChunkOrder,
    pub parquet_exec: DataSourceExecInput,
    /// The file can hold more than one row for a key. A file that the writer
    /// persisted or that a compaction wrote holds one row for each key; a file
    /// from a compaction of a version with the partition id defect may not
    /// (see `CompactionConfig::rewrite_compacted_before`).
    pub may_contain_pk_duplicates: bool,
}

impl QueryChunk for ParquetChunk {
    fn stats(&self) -> Arc<Statistics> {
        Arc::clone(&self.stats.statistics())
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn partition_id(&self) -> &PartitionHashId {
        &self.partition_id
    }

    fn sort_key(&self) -> Option<&SortKey> {
        self.sort_key.as_ref()
    }

    fn id(&self) -> ChunkId {
        self.id
    }

    fn may_contain_pk_duplicates(&self) -> bool {
        self.may_contain_pk_duplicates
    }

    fn data(&self) -> QueryChunkData {
        QueryChunkData::Parquet(self.parquet_exec.clone())
    }

    fn chunk_type(&self) -> &str {
        "Parquet"
    }

    fn order(&self) -> ChunkOrder {
        self.chunk_order
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
