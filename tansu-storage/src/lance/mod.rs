// Copyright ⓒ 2024-2025 Peter Morgan <peter.james.morgan@gmail.com>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as
// published by the Free Software Foundation, either version 3 of the
// License, or (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

//! Lance MemWAL storage backend for Tansu.
//!
//! This module implements the Storage trait using Lance MemWAL as the underlying
//! storage engine. Each Kafka partition maps to one Lance region with its own
//! RegionWriter.

pub mod convert;
pub mod schema;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use lance::dataset::mem_wal::read::{TrailingWalReader, TrailingWalReaderConfig};
use lance::dataset::mem_wal::write::{RegionWriter, RegionWriterConfig};
use lance_io::object_store::ObjectStore;
use tokio::sync::RwLock;
use tracing::{debug, info};
use url::Url;
use uuid::Uuid;

use tansu_sans_io::{
    ConfigResource, ErrorCode, add_partitions_to_txn_response::AddPartitionsToTxnTopicResult,
    create_topics_request::CreatableTopic, delete_groups_response::DeletableGroupResult,
    delete_records_request::DeleteRecordsTopic, delete_records_response::DeleteRecordsTopicResult,
    describe_cluster_response::DescribeClusterBroker,
    describe_configs_response::DescribeConfigsResult,
    describe_topic_partitions_response::DescribeTopicPartitionsResponseTopic,
    incremental_alter_configs_request::AlterConfigsResource,
    incremental_alter_configs_response::AlterConfigsResourceResponse,
    list_groups_response::ListedGroup, record::deflated,
};

use crate::{
    BrokerRegistrationRequest, Error, GroupDetail, IsolationLevel, ListOffset, ListOffsetResponse,
    MetadataResponse, NamedGroupDetail, OffsetCommitRequest, OffsetStage, ProducerIdResponse,
    Result, Storage, TopicId, Topition, TxnAddPartitionsRequest, TxnAddPartitionsResponse,
    TxnOffsetCommitRequest, TxnOffsetCommitResponseTopic, UpdateError, Version,
};
use tansu_schema::Registry;

use convert::{arrow_to_inflated_batch, inflated_batch_to_arrow};
use schema::kafka_record_schema;

/// Configuration for LanceStore.
#[derive(Debug, Clone)]
pub struct LanceStoreConfig {
    /// Base path for Lance data storage.
    pub base_path: String,
    /// Whether writes should wait for WAL durability.
    pub durable_write: bool,
    /// Maximum WAL buffer size in bytes.
    pub max_wal_buffer_size: usize,
    /// Maximum WAL flush interval.
    pub max_wal_flush_interval: Duration,
}

impl Default for LanceStoreConfig {
    fn default() -> Self {
        Self {
            base_path: "./lance_data".to_string(),
            durable_write: true,
            max_wal_buffer_size: 10 * 1024 * 1024, // 10MB
            max_wal_flush_interval: Duration::from_millis(100),
        }
    }
}

/// Lance-backed storage for Tansu using MemWAL.
///
/// Each Kafka partition maps to one Lance region with its own RegionWriter.
/// Producers use RegionWriter, consumers use TrailingWalReader.
#[derive(Clone)]
pub struct LanceStore {
    cluster: String,
    node: i32,
    advertised_listener: Url,
    config: LanceStoreConfig,

    /// Object store for Lance datasets.
    object_store: Arc<ObjectStore>,

    /// Per-partition region writers (for producers).
    /// Key: Topition (topic + partition) -> RegionWriter
    writers: Arc<RwLock<BTreeMap<Topition, Arc<RegionWriter>>>>,

    /// Per-partition trailing readers (for consumers).
    /// Key: Topition (topic + partition) -> TrailingWalReader
    readers: Arc<RwLock<BTreeMap<Topition, Arc<RwLock<TrailingWalReader>>>>>,

    /// Topic metadata.
    /// Key: topic name -> TopicMetadata
    topics: Arc<RwLock<BTreeMap<String, TopicMetadata>>>,

    /// Consumer group state.
    /// Key: group_id -> ConsumerGroupState
    groups: Arc<RwLock<BTreeMap<String, ConsumerGroupState>>>,

    /// Producer state.
    /// Key: producer_id -> ProducerState
    producers: Arc<RwLock<BTreeMap<i64, ProducerState>>>,

    /// Schema registry (optional).
    #[allow(dead_code)]
    schemas: Option<Registry>,
}

/// Topic metadata.
#[derive(Clone, Debug)]
struct TopicMetadata {
    uuid: Uuid,
    #[allow(dead_code)]
    partition_count: i32,
    #[allow(dead_code)]
    replication_factor: i16,
    #[allow(dead_code)]
    configs: BTreeMap<String, String>,
}

/// Consumer group state (internal representation).
#[derive(Clone, Debug, Default)]
struct ConsumerGroupState {
    detail: GroupDetail,
    version: Version,
    committed_offsets: BTreeMap<Topition, i64>,
}

/// Producer state.
#[derive(Clone, Debug, Default)]
struct ProducerState {
    epoch: i16,
    #[allow(dead_code)]
    transaction_id: Option<String>,
    #[allow(dead_code)]
    sequences: BTreeMap<Topition, i32>,
}

impl std::fmt::Debug for LanceStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LanceStore")
            .field("cluster", &self.cluster)
            .field("node", &self.node)
            .field("base_path", &self.config.base_path)
            .finish()
    }
}

impl LanceStore {
    /// Create a new LanceStore.
    pub async fn new(
        cluster: String,
        node: i32,
        advertised_listener: Url,
        config: LanceStoreConfig,
        schemas: Option<Registry>,
    ) -> Result<Self> {
        // Create object store from path
        let (object_store, _base_path) =
            ObjectStore::from_uri(&config.base_path)
                .await
                .map_err(|e| {
                    Error::Io(Arc::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        format!("Failed to create object store: {}", e),
                    )))
                })?;

        info!(
            "Created LanceStore for cluster {} at {}",
            cluster, config.base_path
        );

        Ok(Self {
            cluster,
            node,
            advertised_listener,
            config,
            object_store,
            writers: Arc::new(RwLock::new(BTreeMap::new())),
            readers: Arc::new(RwLock::new(BTreeMap::new())),
            topics: Arc::new(RwLock::new(BTreeMap::new())),
            groups: Arc::new(RwLock::new(BTreeMap::new())),
            producers: Arc::new(RwLock::new(BTreeMap::new())),
            schemas,
        })
    }

    /// Get or create a RegionWriter for the given topition.
    async fn get_or_create_writer(&self, topition: &Topition) -> Result<Arc<RegionWriter>> {
        // Fast path: check if writer already exists
        {
            let writers = self.writers.read().await;
            if let Some(writer) = writers.get(topition) {
                return Ok(writer.clone());
            }
        }

        // Slow path: create new writer
        let mut writers = self.writers.write().await;

        // Double-check after acquiring write lock
        if let Some(writer) = writers.get(topition) {
            return Ok(writer.clone());
        }

        let writer = self.create_writer_for_topition(topition).await?;
        let writer = Arc::new(writer);
        let _ = writers.insert(topition.clone(), writer.clone());

        Ok(writer)
    }

    /// Create a new RegionWriter for the given topition.
    async fn create_writer_for_topition(&self, topition: &Topition) -> Result<RegionWriter> {
        let region_id = self.region_id_for_topition(topition);
        let region_uri = self.region_uri(topition);

        let config = RegionWriterConfig {
            region_id,
            region_spec_id: 0, // Not governed by spec
            durable_write: self.config.durable_write,
            sync_indexed_write: false,
            max_wal_buffer_size: self.config.max_wal_buffer_size,
            max_wal_flush_interval: Some(self.config.max_wal_flush_interval),
            ..Default::default()
        };

        let schema = kafka_record_schema();

        // Get the Path from ObjectStore using from_uri to ensure consistent Path type
        let (_, region_path) = ObjectStore::from_uri(&region_uri).await.map_err(|e| {
            Error::Io(Arc::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Failed to parse region path: {}", e),
            )))
        })?;

        info!(
            "Creating RegionWriter for {:?} (region_id: {})",
            topition, region_id
        );

        RegionWriter::open(
            self.object_store.clone(),
            region_path,
            region_uri,
            config,
            schema,
            vec![], // No indexes for now
        )
        .await
        .map_err(|e| {
            Error::Io(Arc::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Failed to create RegionWriter: {}", e),
            )))
        })
    }

    /// Generate a deterministic region ID for a topition.
    fn region_id_for_topition(&self, topition: &Topition) -> Uuid {
        let name = format!(
            "{}/{}/{}",
            self.cluster,
            topition.topic(),
            topition.partition()
        );
        // Use UUID namespace to create deterministic UUID
        Uuid::new_v5(&Uuid::NAMESPACE_DNS, name.as_bytes())
    }

    /// Generate the storage URI for a topition.
    fn region_uri(&self, topition: &Topition) -> String {
        format!(
            "{}/clusters/{}/topics/{}/partitions/{:010}",
            self.config.base_path,
            self.cluster,
            topition.topic(),
            topition.partition()
        )
    }

    /// Get the writer for a topition if it exists.
    async fn get_writer(&self, topition: &Topition) -> Option<Arc<RegionWriter>> {
        let writers = self.writers.read().await;
        writers.get(topition).cloned()
    }

    /// Get or create a TrailingWalReader for the given topition.
    async fn get_or_create_reader(
        &self,
        topition: &Topition,
    ) -> Result<Arc<RwLock<TrailingWalReader>>> {
        // Fast path: check if reader already exists
        {
            let readers = self.readers.read().await;
            if let Some(reader) = readers.get(topition) {
                return Ok(reader.clone());
            }
        }

        // Slow path: create new reader
        let mut readers = self.readers.write().await;

        // Double-check after acquiring write lock
        if let Some(reader) = readers.get(topition) {
            return Ok(reader.clone());
        }

        let reader = self.create_reader_for_topition(topition).await?;
        let reader = Arc::new(RwLock::new(reader));
        let _ = readers.insert(topition.clone(), reader.clone());

        Ok(reader)
    }

    /// Create a new TrailingWalReader for the given topition.
    async fn create_reader_for_topition(&self, topition: &Topition) -> Result<TrailingWalReader> {
        let region_id = self.region_id_for_topition(topition);
        let region_uri = self.region_uri(topition);

        // Get the Path from ObjectStore using from_uri
        let (_, region_path) = ObjectStore::from_uri(&region_uri).await.map_err(|e| {
            Error::Io(Arc::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Failed to parse region path for reader: {}", e),
            )))
        })?;

        info!(
            "Creating TrailingWalReader for {:?} (region_id: {})",
            topition, region_id
        );

        TrailingWalReader::open_with_config(
            self.object_store.clone(),
            region_path,
            region_id,
            TrailingWalReaderConfig::default(),
        )
        .await
        .map_err(|e| {
            Error::Io(Arc::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Failed to create TrailingWalReader: {}", e),
            )))
        })
    }
}

#[async_trait]
impl Storage for LanceStore {
    async fn register_broker(&self, _broker_registration: BrokerRegistrationRequest) -> Result<()> {
        // For now, just acknowledge the registration
        debug!("Broker registered with LanceStore");
        Ok(())
    }

    async fn create_topic(&self, topic: CreatableTopic, validate_only: bool) -> Result<Uuid> {
        let topic_name = &topic.name;
        let partition_count = topic.num_partitions;
        let replication_factor = topic.replication_factor;

        if validate_only {
            return Ok(Uuid::new_v4());
        }

        let uuid = Uuid::new_v4();
        let metadata = TopicMetadata {
            uuid,
            partition_count,
            replication_factor,
            configs: BTreeMap::new(),
        };

        let mut topics = self.topics.write().await;
        let _ = topics.insert(topic_name.clone(), metadata);

        info!(
            "Created topic {} with {} partitions (uuid: {})",
            topic_name, partition_count, uuid
        );

        Ok(uuid)
    }

    async fn incremental_alter_resource(
        &self,
        _resource: AlterConfigsResource,
    ) -> Result<AlterConfigsResourceResponse> {
        Ok(AlterConfigsResourceResponse::default())
    }

    async fn delete_records(
        &self,
        _topics: &[DeleteRecordsTopic],
    ) -> Result<Vec<DeleteRecordsTopicResult>> {
        Ok(vec![])
    }

    async fn delete_topic(&self, topic_id: &TopicId) -> Result<ErrorCode> {
        let topic_name = match topic_id {
            TopicId::Name(name) => name.clone(),
            TopicId::Id(uuid) => {
                // Find topic by UUID
                let topics = self.topics.read().await;
                topics
                    .iter()
                    .find(|(_, meta)| meta.uuid == *uuid)
                    .map(|(name, _)| name.clone())
                    .ok_or_else(|| Error::Message(format!("Topic not found: {}", uuid)))?
            }
        };

        let mut topics = self.topics.write().await;
        let _ = topics.remove(&topic_name);

        // Remove all partition writers
        let mut writers = self.writers.write().await;
        writers.retain(|t, _| t.topic() != topic_name);

        info!("Deleted topic {}", topic_name);
        Ok(ErrorCode::None)
    }

    async fn brokers(&self) -> Result<Vec<DescribeClusterBroker>> {
        Ok(vec![
            DescribeClusterBroker::default()
                .broker_id(self.node)
                .host(
                    self.advertised_listener
                        .host_str()
                        .unwrap_or("localhost")
                        .to_string(),
                )
                .port(self.advertised_listener.port().unwrap_or(9092) as i32)
                .rack(None),
        ])
    }

    async fn produce(
        &self,
        _transaction_id: Option<&str>,
        topition: &Topition,
        batch: deflated::Batch,
    ) -> Result<i64> {
        // Get or create writer for this partition
        let writer = self.get_or_create_writer(topition).await?;

        // Get current row count as base offset
        let stats = writer.memtable_stats().await;
        let base_offset = stats.row_count as i64;

        // Convert deflated batch to inflated, then to Arrow
        let inflated = tansu_sans_io::record::inflated::Batch::try_from(&batch)
            .map_err(|e| Error::Message(format!("Failed to inflate batch: {}", e)))?;

        let arrow_batch = inflated_batch_to_arrow(&inflated, base_offset)?;

        // Write to MemWAL
        let _result = writer.put(vec![arrow_batch]).await.map_err(|e| {
            Error::Io(Arc::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Failed to write to MemWAL: {}", e),
            )))
        })?;

        debug!(
            "Produced {} records to {:?} at offset {}",
            inflated.records.len(),
            topition,
            base_offset
        );

        Ok(base_offset)
    }

    async fn fetch(
        &self,
        topition: &'_ Topition,
        offset: i64,
        _min_bytes: u32,
        max_bytes: u32,
        _isolation: IsolationLevel,
    ) -> Result<Vec<deflated::Batch>> {
        // Get or create reader for this partition
        let reader_arc = match self.get_or_create_reader(topition).await {
            Ok(r) => r,
            Err(_) => return Ok(vec![]), // Region doesn't exist yet
        };

        // Refresh the reader to pick up new WAL entries
        {
            let mut reader = reader_arc.write().await;
            if let Err(e) = reader.refresh().await {
                debug!("Failed to refresh reader for {:?}: {}", topition, e);
            }
        }

        // Calculate max rows from max_bytes (rough estimate: 1KB per record)
        let max_rows = (max_bytes as usize / 1024).max(1);

        // Read from the trailing reader
        let reader = reader_arc.read().await;
        let Some((arrow_batches, _next_offset)) = reader.read_from(offset as u64, max_rows) else {
            return Ok(vec![]); // No data available
        };

        // Convert Arrow batches back to deflated Kafka batches
        let mut batches = Vec::new();
        for arrow_batch in arrow_batches {
            let inflated = arrow_to_inflated_batch(&arrow_batch)?;
            let deflated = deflated::Batch::try_from(inflated)
                .map_err(|e| Error::Message(format!("Failed to deflate batch: {}", e)))?;
            batches.push(deflated);
        }

        Ok(batches)
    }

    async fn offset_stage(&self, topition: &Topition) -> Result<OffsetStage> {
        // Try to get writer first (producer-side view)
        if let Some(writer) = self.get_writer(topition).await {
            let stats = writer.memtable_stats().await;

            // high_watermark is the total row count
            // last_stable is approximated (all written data is stable for now)
            // log_start is 0 (no compaction yet)
            return Ok(OffsetStage {
                last_stable: stats.row_count as i64,
                high_watermark: stats.row_count as i64,
                log_start: 0,
            });
        }

        // Fall back to reader (consumer-side view)
        if let Ok(reader_arc) = self.get_or_create_reader(topition).await {
            let reader = reader_arc.read().await;
            return Ok(OffsetStage {
                last_stable: reader.high_watermark() as i64,
                high_watermark: reader.high_watermark() as i64,
                log_start: reader.log_start_offset() as i64,
            });
        }

        // Partition doesn't exist
        Ok(OffsetStage {
            last_stable: 0,
            high_watermark: 0,
            log_start: 0,
        })
    }

    async fn list_offsets(
        &self,
        _isolation_level: IsolationLevel,
        offsets: &[(Topition, ListOffset)],
    ) -> Result<Vec<(Topition, ListOffsetResponse)>> {
        let mut results = Vec::with_capacity(offsets.len());

        for (topition, list_offset) in offsets {
            let offset_stage = self.offset_stage(topition).await?;

            let offset = match list_offset {
                ListOffset::Earliest => offset_stage.log_start,
                ListOffset::Latest => offset_stage.high_watermark,
                ListOffset::Timestamp(_ts) => {
                    // TODO: Implement timestamp-based offset lookup
                    offset_stage.high_watermark
                }
            };

            let timestamp = SystemTime::now();

            results.push((
                topition.clone(),
                ListOffsetResponse {
                    error_code: ErrorCode::None,
                    timestamp: Some(timestamp),
                    offset: Some(offset),
                },
            ));
        }

        Ok(results)
    }

    async fn offset_commit(
        &self,
        group_id: &str,
        _retention_time_ms: Option<Duration>,
        offsets: &[(Topition, OffsetCommitRequest)],
    ) -> Result<Vec<(Topition, ErrorCode)>> {
        let mut groups = self.groups.write().await;
        let group = groups.entry(group_id.to_string()).or_default();

        let mut results = Vec::with_capacity(offsets.len());
        for (topition, request) in offsets {
            let _ = group
                .committed_offsets
                .insert(topition.clone(), request.offset);
            results.push((topition.clone(), ErrorCode::None));
        }

        Ok(results)
    }

    async fn offset_fetch(
        &self,
        group_id: Option<&str>,
        topics: &[Topition],
        _require_stable: Option<bool>,
    ) -> Result<BTreeMap<Topition, i64>> {
        let groups = self.groups.read().await;

        let Some(group_id) = group_id else {
            return Ok(BTreeMap::new());
        };

        let Some(group) = groups.get(group_id) else {
            return Ok(BTreeMap::new());
        };

        let mut result = BTreeMap::new();
        for topition in topics {
            if let Some(&offset) = group.committed_offsets.get(topition) {
                let _ = result.insert(topition.clone(), offset);
            }
        }

        Ok(result)
    }

    async fn committed_offset_topitions(&self, group_id: &str) -> Result<BTreeMap<Topition, i64>> {
        let groups = self.groups.read().await;
        let Some(group) = groups.get(group_id) else {
            return Ok(BTreeMap::new());
        };
        Ok(group.committed_offsets.clone())
    }

    async fn metadata(&self, _topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
        Ok(MetadataResponse::default())
    }

    async fn describe_config(
        &self,
        _name: &str,
        _resource: ConfigResource,
        _keys: Option<&[String]>,
    ) -> Result<DescribeConfigsResult> {
        Ok(DescribeConfigsResult::default())
    }

    async fn list_groups(&self, _states_filter: Option<&[String]>) -> Result<Vec<ListedGroup>> {
        let groups = self.groups.read().await;
        Ok(groups
            .keys()
            .map(|id| {
                ListedGroup::default()
                    .group_id(id.clone())
                    .protocol_type("consumer".into())
                    .group_state(Some("Stable".into()))
                    .group_type(Some("classic".into()))
            })
            .collect())
    }

    async fn delete_groups(
        &self,
        group_ids: Option<&[String]>,
    ) -> Result<Vec<DeletableGroupResult>> {
        let mut groups = self.groups.write().await;
        let mut results = Vec::new();

        if let Some(ids) = group_ids {
            for id in ids {
                let _ = groups.remove(id);
                results.push(
                    DeletableGroupResult::default()
                        .group_id(id.clone())
                        .error_code(ErrorCode::None.into()),
                );
            }
        }

        Ok(results)
    }

    async fn describe_groups(
        &self,
        group_ids: Option<&[String]>,
        _include_authorized_operations: bool,
    ) -> Result<Vec<NamedGroupDetail>> {
        let groups = self.groups.read().await;
        let mut results = Vec::new();

        if let Some(ids) = group_ids {
            for id in ids {
                if let Some(group) = groups.get(id) {
                    results.push(NamedGroupDetail::found(id.clone(), group.detail.clone()));
                } else {
                    results.push(NamedGroupDetail::error_code(
                        id.clone(),
                        ErrorCode::GroupIdNotFound,
                    ));
                }
            }
        }

        Ok(results)
    }

    async fn describe_topic_partitions(
        &self,
        _topics: Option<&[TopicId]>,
        _partition_limit: i32,
        _cursor: Option<Topition>,
    ) -> Result<Vec<DescribeTopicPartitionsResponseTopic>> {
        Ok(vec![])
    }

    async fn update_group(
        &self,
        group_id: &str,
        detail: GroupDetail,
        version: Option<Version>,
    ) -> std::result::Result<Version, UpdateError<GroupDetail>> {
        let mut groups = self.groups.write().await;
        let group = groups.entry(group_id.to_string()).or_default();

        // Check version if provided
        if let Some(expected_version) = version {
            if group.version != expected_version {
                return Err(UpdateError::Outdated {
                    current: group.detail.clone(),
                    version: group.version.clone(),
                });
            }
        }

        group.detail = detail;
        // Generate new version using UUID
        group.version = Version::from(&Uuid::new_v4());

        Ok(group.version.clone())
    }

    async fn init_producer(
        &self,
        transaction_id: Option<&str>,
        _transaction_timeout_ms: i32,
        producer_id: Option<i64>,
        producer_epoch: Option<i16>,
    ) -> Result<ProducerIdResponse> {
        let mut producers = self.producers.write().await;

        let (id, epoch) = if let Some(pid) = producer_id {
            let producer = producers.entry(pid).or_default();
            if let Some(expected_epoch) = producer_epoch {
                if producer.epoch != expected_epoch {
                    producer.epoch += 1;
                }
            }
            producer.transaction_id = transaction_id.map(|s| s.to_string());
            (pid, producer.epoch)
        } else {
            let id = rand::random::<i64>().abs();
            let epoch = 0i16;
            let _ = producers.insert(
                id,
                ProducerState {
                    epoch,
                    transaction_id: transaction_id.map(|s| s.to_string()),
                    sequences: BTreeMap::new(),
                },
            );
            (id, epoch)
        };

        Ok(ProducerIdResponse {
            error: ErrorCode::None,
            id,
            epoch,
        })
    }

    async fn txn_add_offsets(
        &self,
        _transaction_id: &str,
        _producer_id: i64,
        _producer_epoch: i16,
        _group_id: &str,
    ) -> Result<ErrorCode> {
        Ok(ErrorCode::None)
    }

    async fn txn_add_partitions(
        &self,
        partitions: TxnAddPartitionsRequest,
    ) -> Result<TxnAddPartitionsResponse> {
        // Return empty results for now
        match partitions {
            TxnAddPartitionsRequest::VersionZeroToThree { topics, .. } => {
                let results: Vec<AddPartitionsToTxnTopicResult> = topics
                    .iter()
                    .map(|topic| {
                        AddPartitionsToTxnTopicResult::default()
                            .name(topic.name.clone())
                            .results_by_partition(Some(vec![]))
                    })
                    .collect();
                Ok(TxnAddPartitionsResponse::VersionZeroToThree(results))
            }
            TxnAddPartitionsRequest::VersionFourPlus { .. } => {
                Ok(TxnAddPartitionsResponse::VersionFourPlus(vec![]))
            }
        }
    }

    async fn txn_offset_commit(
        &self,
        _offsets: TxnOffsetCommitRequest,
    ) -> Result<Vec<TxnOffsetCommitResponseTopic>> {
        Ok(vec![])
    }

    async fn txn_end(
        &self,
        _transaction_id: &str,
        _producer_id: i64,
        _producer_epoch: i16,
        _committed: bool,
    ) -> Result<ErrorCode> {
        Ok(ErrorCode::None)
    }

    async fn maintain(&self, _now: SystemTime) -> Result<()> {
        Ok(())
    }

    async fn cluster_id(&self) -> Result<String> {
        Ok(self.cluster.clone())
    }

    async fn node(&self) -> Result<i32> {
        Ok(self.node)
    }

    async fn advertised_listener(&self) -> Result<Url> {
        Ok(self.advertised_listener.clone())
    }

    async fn ping(&self) -> Result<()> {
        Ok(())
    }
}
