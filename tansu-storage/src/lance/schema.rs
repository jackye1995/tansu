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

//! Arrow schema definitions for Kafka records stored in Lance.

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use std::sync::Arc;

/// Create the Arrow schema for Kafka records.
///
/// Each row represents a single Kafka record. The schema includes:
/// - `offset`: The absolute offset of the record within the partition
/// - `timestamp`: Record timestamp in milliseconds since epoch
/// - `key`: Optional record key as binary data
/// - `value`: Optional record value as binary data
/// - `headers`: Optional list of key-value header pairs
/// - Batch metadata fields for reconstruction
pub fn kafka_record_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        // Absolute offset within partition (Kafka offset)
        Field::new("offset", DataType::Int64, false),
        // Timestamp (milliseconds since epoch)
        Field::new("timestamp", DataType::Int64, false),
        // Record key (nullable binary)
        Field::new("key", DataType::Binary, true),
        // Record value (nullable binary)
        Field::new("value", DataType::Binary, true),
        // Headers as list of structs
        Field::new("headers", headers_list_type(), true),
        // Batch metadata (for reconstruction to Kafka wire format)
        Field::new("producer_id", DataType::Int64, false),
        Field::new("producer_epoch", DataType::Int16, false),
        Field::new("base_sequence", DataType::Int32, false),
        // Batch-level attributes (compression, timestamp type, etc.)
        Field::new("attributes", DataType::Int16, false),
    ]))
}

/// Create the data type for Kafka record headers.
///
/// Headers are stored as a list of structs with key (string) and value (binary) fields.
fn headers_list_type() -> DataType {
    DataType::List(Arc::new(Field::new(
        "header",
        DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("value", DataType::Binary, true),
        ])),
        true,
    )))
}

/// Schema for the topics registry table (_topics).
pub fn topics_registry_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("topic_name", DataType::Utf8, false),
        Field::new("topic_uuid", DataType::Utf8, false),
        Field::new("partition_count", DataType::Int32, false),
        Field::new("replication_factor", DataType::Int16, false),
        Field::new("configs", DataType::Utf8, true), // JSON map
        Field::new("created_at", DataType::Int64, false),
        Field::new("updated_at", DataType::Int64, false),
    ]))
}

/// Schema for the consumer groups table (_groups).
pub fn groups_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("group_id", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("generation", DataType::Int32, false),
        Field::new("protocol_type", DataType::Utf8, true),
        Field::new("protocol", DataType::Utf8, true),
        Field::new("leader", DataType::Utf8, true),
        Field::new("members", DataType::Utf8, true), // JSON array
        Field::new("offsets", DataType::Utf8, true), // JSON map: {topic: {partition: offset}}
        Field::new("updated_at", DataType::Int64, false),
    ]))
}

/// Schema for the producers table (_producers).
pub fn producers_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("producer_id", DataType::Int64, false),
        Field::new("producer_epoch", DataType::Int16, false),
        Field::new("transaction_id", DataType::Utf8, true),
        Field::new("sequences", DataType::Utf8, true), // JSON map: {topic: {partition: sequence}}
        Field::new("updated_at", DataType::Int64, false),
    ]))
}

/// Schema for the transactions table (_transactions).
pub fn transactions_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("transaction_id", DataType::Utf8, false),
        Field::new("producer_id", DataType::Int64, false),
        Field::new("producer_epoch", DataType::Int16, false),
        Field::new("state", DataType::Utf8, false), // "ongoing", "prepare_commit", "prepare_abort", "completed"
        Field::new("produces", DataType::Utf8, true), // JSON: {topic: {partition: {first_offset, last_offset}}}
        Field::new("offsets", DataType::Utf8, true),  // JSON: {group: {topic: {partition: offset}}}
        Field::new("timeout_ms", DataType::Int32, false),
        Field::new("started_at", DataType::Int64, false),
        Field::new("updated_at", DataType::Int64, false),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_kafka_record_schema() {
        let schema = kafka_record_schema();
        assert_eq!(schema.fields().len(), 9);
        assert_eq!(schema.field(0).name(), "offset");
        assert_eq!(schema.field(1).name(), "timestamp");
        assert_eq!(schema.field(2).name(), "key");
        assert_eq!(schema.field(3).name(), "value");
        assert_eq!(schema.field(4).name(), "headers");
    }

    #[test]
    fn test_topics_registry_schema() {
        let schema = topics_registry_schema();
        assert_eq!(schema.fields().len(), 7);
        assert_eq!(schema.field(0).name(), "topic_name");
    }

    #[test]
    fn test_groups_schema() {
        let schema = groups_schema();
        assert_eq!(schema.fields().len(), 9);
        assert_eq!(schema.field(0).name(), "group_id");
    }
}
