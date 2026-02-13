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

//! Conversion utilities between Kafka record format and Arrow RecordBatch.

use arrow_array::{
    Array, ArrayRef, BinaryArray, Int16Array, Int32Array, Int64Array, ListArray, RecordBatch,
    StructArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields};
use bytes::Bytes;
use std::sync::Arc;
use tansu_sans_io::record::{Header, Record, inflated};

use super::schema::kafka_record_schema;
use crate::Error;

/// Convert an inflated Kafka batch to an Arrow RecordBatch.
///
/// Each record in the batch becomes a row in the RecordBatch.
///
/// # Arguments
///
/// * `batch` - The inflated Kafka batch containing records
/// * `base_offset` - The base offset assigned to this batch
///
/// # Returns
///
/// An Arrow RecordBatch with one row per Kafka record.
pub fn inflated_batch_to_arrow(
    batch: &inflated::Batch,
    base_offset: i64,
) -> Result<RecordBatch, Error> {
    let num_records = batch.records.len();

    // Build column arrays
    let mut offsets = Vec::with_capacity(num_records);
    let mut timestamps = Vec::with_capacity(num_records);
    let mut keys: Vec<Option<&[u8]>> = Vec::with_capacity(num_records);
    let mut values: Vec<Option<&[u8]>> = Vec::with_capacity(num_records);
    let mut producer_ids = Vec::with_capacity(num_records);
    let mut producer_epochs = Vec::with_capacity(num_records);
    let mut base_sequences = Vec::with_capacity(num_records);
    let mut attributes = Vec::with_capacity(num_records);

    // Headers are more complex - we build list offsets and flattened header data
    let mut header_offsets: Vec<i32> = vec![0];
    let mut header_keys: Vec<Option<String>> = Vec::new();
    let mut header_values: Vec<Option<&[u8]>> = Vec::new();

    for record in &batch.records {
        // Calculate absolute offset
        let offset = base_offset + record.offset_delta as i64;
        offsets.push(offset);

        // Calculate absolute timestamp
        let timestamp = batch.base_timestamp + record.timestamp_delta;
        timestamps.push(timestamp);

        // Key and value
        keys.push(record.key.as_ref().map(|b| b.as_ref()));
        values.push(record.value.as_ref().map(|b| b.as_ref()));

        // Batch metadata (same for all records in batch)
        producer_ids.push(batch.producer_id);
        producer_epochs.push(batch.producer_epoch);
        base_sequences.push(batch.base_sequence);
        attributes.push(batch.attributes);

        // Headers
        for header in &record.headers {
            header_keys.push(
                header
                    .key
                    .as_ref()
                    .map(|b| String::from_utf8_lossy(b).into_owned()),
            );
            header_values.push(header.value.as_ref().map(|b| b.as_ref()));
        }
        header_offsets.push(header_offsets.last().unwrap() + record.headers.len() as i32);
    }

    // Build Arrow arrays
    let offset_array: ArrayRef = Arc::new(Int64Array::from(offsets));
    let timestamp_array: ArrayRef = Arc::new(Int64Array::from(timestamps));
    let key_array: ArrayRef = Arc::new(BinaryArray::from(keys));
    let value_array: ArrayRef = Arc::new(BinaryArray::from(values));
    let producer_id_array: ArrayRef = Arc::new(Int64Array::from(producer_ids));
    let producer_epoch_array: ArrayRef = Arc::new(Int16Array::from(producer_epochs));
    let base_sequence_array: ArrayRef = Arc::new(Int32Array::from(base_sequences));
    let attributes_array: ArrayRef = Arc::new(Int16Array::from(attributes));

    // Build headers list array
    let headers_array = build_headers_list_array(header_offsets, header_keys, header_values)?;

    let schema = kafka_record_schema();
    RecordBatch::try_new(
        schema,
        vec![
            offset_array,
            timestamp_array,
            key_array,
            value_array,
            headers_array,
            producer_id_array,
            producer_epoch_array,
            base_sequence_array,
            attributes_array,
        ],
    )
    .map_err(|e| Error::Conversion(format!("Failed to create RecordBatch: {}", e)))
}

/// Build a ListArray for headers from flattened data.
fn build_headers_list_array(
    offsets: Vec<i32>,
    keys: Vec<Option<String>>,
    values: Vec<Option<&[u8]>>,
) -> Result<ArrayRef, Error> {
    use arrow_array::StringArray;

    // Build the struct array for headers
    let key_array: ArrayRef = Arc::new(StringArray::from(keys));
    let value_array: ArrayRef = Arc::new(BinaryArray::from(values));

    let struct_fields = Fields::from(vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("value", DataType::Binary, true),
    ]);

    let struct_array = StructArray::new(
        struct_fields.clone(),
        vec![key_array, value_array],
        None, // no nulls at struct level
    );

    // Build the list array
    let list_field = Field::new("header", DataType::Struct(struct_fields), true);
    let offset_buffer = OffsetBuffer::new(ScalarBuffer::from(offsets));

    let list_array = ListArray::new(
        Arc::new(list_field),
        offset_buffer,
        Arc::new(struct_array),
        None,
    );

    Ok(Arc::new(list_array))
}

/// Convert an Arrow RecordBatch back to an inflated Kafka batch.
///
/// This reconstructs the Kafka batch structure from the columnar Arrow format.
///
/// # Arguments
///
/// * `batch` - The Arrow RecordBatch
///
/// # Returns
///
/// An inflated Kafka batch.
pub fn arrow_to_inflated_batch(batch: &RecordBatch) -> Result<inflated::Batch, Error> {
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Err(Error::Conversion("Cannot convert empty RecordBatch".into()));
    }

    // Extract columns
    let offsets = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::Conversion("offset column not Int64".into()))?;

    let timestamps = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::Conversion("timestamp column not Int64".into()))?;

    let keys = batch
        .column(2)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| Error::Conversion("key column not Binary".into()))?;

    let values = batch
        .column(3)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| Error::Conversion("value column not Binary".into()))?;

    let headers_list = batch
        .column(4)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| Error::Conversion("headers column not List".into()))?;

    let producer_ids = batch
        .column(5)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::Conversion("producer_id column not Int64".into()))?;

    let producer_epochs = batch
        .column(6)
        .as_any()
        .downcast_ref::<Int16Array>()
        .ok_or_else(|| Error::Conversion("producer_epoch column not Int16".into()))?;

    let base_sequences = batch
        .column(7)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| Error::Conversion("base_sequence column not Int32".into()))?;

    let attributes = batch
        .column(8)
        .as_any()
        .downcast_ref::<Int16Array>()
        .ok_or_else(|| Error::Conversion("attributes column not Int16".into()))?;

    // Determine batch metadata from first row
    let base_offset = offsets.value(0);
    let base_timestamp = timestamps.value(0);
    let producer_id = producer_ids.value(0);
    let producer_epoch = producer_epochs.value(0);
    let base_sequence = base_sequences.value(0);
    let batch_attributes = attributes.value(0);

    // Build records
    let mut records = Vec::with_capacity(num_rows);
    let mut max_timestamp = base_timestamp;

    for i in 0..num_rows {
        let offset = offsets.value(i);
        let timestamp = timestamps.value(i);
        max_timestamp = max_timestamp.max(timestamp);

        let offset_delta = (offset - base_offset) as i32;
        let timestamp_delta = timestamp - base_timestamp;

        let key = if keys.is_null(i) {
            None
        } else {
            Some(Bytes::copy_from_slice(keys.value(i)))
        };

        let value = if values.is_null(i) {
            None
        } else {
            Some(Bytes::copy_from_slice(values.value(i)))
        };

        // Extract headers for this record
        let headers = extract_headers_for_row(headers_list, i)?;

        let record = Record {
            length: 0, // Will be calculated when encoding
            attributes: 0,
            timestamp_delta,
            offset_delta,
            key,
            value,
            headers,
        };
        records.push(record);
    }

    let last_offset_delta = (offsets.value(num_rows - 1) - base_offset) as i32;

    Ok(inflated::Batch {
        base_offset,
        batch_length: 0, // Will be calculated when encoding
        partition_leader_epoch: -1,
        magic: 2,
        crc: 0, // Will be calculated when encoding
        attributes: batch_attributes,
        last_offset_delta,
        base_timestamp,
        max_timestamp,
        producer_id,
        producer_epoch,
        base_sequence,
        records,
    })
}

/// Extract headers for a specific row from the headers ListArray.
fn extract_headers_for_row(headers_list: &ListArray, row: usize) -> Result<Vec<Header>, Error> {
    use arrow_array::StringArray;

    if headers_list.is_null(row) {
        return Ok(vec![]);
    }

    let start = headers_list.value_offsets()[row] as usize;
    let end = headers_list.value_offsets()[row + 1] as usize;

    let struct_array = headers_list
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| Error::Conversion("headers inner not Struct".into()))?;

    let key_array = struct_array
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| Error::Conversion("header key not String".into()))?;

    let value_array = struct_array
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| Error::Conversion("header value not Binary".into()))?;

    let mut headers = Vec::with_capacity(end - start);
    for i in start..end {
        let key = if key_array.is_null(i) {
            None
        } else {
            Some(Bytes::copy_from_slice(key_array.value(i).as_bytes()))
        };

        let value = if value_array.is_null(i) {
            None
        } else {
            Some(Bytes::copy_from_slice(value_array.value(i)))
        };

        headers.push(Header { key, value });
    }

    Ok(headers)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_batch() -> inflated::Batch {
        let record1 = Record {
            length: 0,
            attributes: 0,
            timestamp_delta: 0,
            offset_delta: 0,
            key: Some(Bytes::from("key1")),
            value: Some(Bytes::from("value1")),
            headers: vec![Header {
                key: Some(Bytes::from("h1")),
                value: Some(Bytes::from("v1")),
            }],
        };

        let record2 = Record {
            length: 0,
            attributes: 0,
            timestamp_delta: 100,
            offset_delta: 1,
            key: None,
            value: Some(Bytes::from("value2")),
            headers: vec![],
        };

        inflated::Batch {
            base_offset: 100,
            batch_length: 0,
            partition_leader_epoch: -1,
            magic: 2,
            crc: 0,
            attributes: 0,
            last_offset_delta: 1,
            base_timestamp: 1000000,
            max_timestamp: 1000100,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: vec![record1, record2],
        }
    }

    #[test]
    fn test_roundtrip_conversion() {
        let original = create_test_batch();
        let base_offset = 100;

        // Convert to Arrow
        let arrow_batch = inflated_batch_to_arrow(&original, base_offset).unwrap();
        assert_eq!(arrow_batch.num_rows(), 2);

        // Convert back
        let reconstructed = arrow_to_inflated_batch(&arrow_batch).unwrap();

        // Verify key fields match
        assert_eq!(reconstructed.base_offset, original.base_offset);
        assert_eq!(reconstructed.base_timestamp, original.base_timestamp);
        assert_eq!(reconstructed.records.len(), original.records.len());

        // Verify first record
        assert_eq!(reconstructed.records[0].key, original.records[0].key);
        assert_eq!(reconstructed.records[0].value, original.records[0].value);
        assert_eq!(
            reconstructed.records[0].headers.len(),
            original.records[0].headers.len()
        );

        // Verify second record
        assert_eq!(reconstructed.records[1].key, original.records[1].key);
        assert_eq!(reconstructed.records[1].value, original.records[1].value);
    }
}
