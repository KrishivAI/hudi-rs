/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
//! A slice's log records for an engine that merges them itself.
//!
//! [`LogRows`] walks the log files of one file slice as the merge does (committed blocks only, rolled-back
//! ones left out, log compactions resolved) and hands their records out block by block, oldest first, instead
//! of folding them into a map: the caller decides which version of a row wins, and where the memory for that
//! goes.
//!
//! Records whose merge folds columns of several versions together (partial updates, custom mergers) are not
//! handed out: [`LogRows::refusal`] says so and the caller reads the slice through
//! [`FileGroupReader::read_file_slice_stream`](crate::file_group::reader::FileGroupReader::read_file_slice_stream).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use arrow_array::builder::{Decimal128Builder, Float64Builder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
use arrow_schema::{DataType, SchemaRef};

use crate::Result;
use crate::config::HudiConfigs;
use crate::error::CoreError;
use crate::file_group::log_file::content::{Decoder, PARTIAL_UPDATE_SCHEMA_KEY};
use crate::file_group::log_file::log_block::{BlockType, LogBlock, LogBlockContent};
use crate::file_group::log_file::BlockMetadataKey;
use crate::file_group::reader_v2::buffer::record_positions::decode_record_positions;
use crate::file_group::reader_v2::buffered_record::OrderingValue;
use crate::file_group::reader_v2::log_record_reader::BaseHoodieLogRecordReader;
use crate::file_group::reader_v2::reader_context::ReaderContext;
use crate::file_group::reader_v2::record_context::DeleteMarkers;
use crate::schema::batch_evolution::project_batch_to_schema;

/// How the versions of a row are ordered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogOrder {
    /// The newest commit wins.
    CommitTime,
    /// The greatest ordering value wins, the newest commit among equals.
    EventTime,
}

/// How a table's log records are merged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogMerge {
    /// How the versions of a row are ordered.
    pub order: LogOrder,
    /// The fields whose values order them, for [`LogOrder::EventTime`].
    pub ordering_fields: Vec<String>,
    /// Why the versions cannot be merged one at a time, if they cannot.
    pub refusal: Option<String>,
}

impl LogMerge {
    pub(crate) fn of(context: &ReaderContext) -> Self {
        let mut refusal = None;
        let order = match context.merge_mode.to_uppercase().as_str() {
            "" | "COMMIT_TIME_ORDERING" => LogOrder::CommitTime,
            "EVENT_TIME_ORDERING" => LogOrder::EventTime,
            other => {
                refusal = Some(format!("merge mode {other}"));
                LogOrder::CommitTime
            }
        };
        let (unavailable, ignore_defaults) = context.partial_update_rules();
        if unavailable.is_some() || ignore_defaults {
            refusal = Some("partial update rules".to_string());
        }
        Self {
            order,
            ordering_fields: context.ordering_field_names().to_vec(),
            refusal,
        }
    }
}

/// The records of (part of) one log block, in the block's order.
#[derive(Clone, Debug)]
pub struct LogRowBlock {
    /// The record keys.
    pub keys: StringArray,
    /// The records, in the schema the read asked for. `None` for a delete block, which has none.
    pub rows: Option<RecordBatch>,
    /// The records of `rows` that delete their row; `None` when none does.
    pub deletes: Option<BooleanArray>,
    /// The ordering values (see [`ordering_array`]); `None` when merging by commit time.
    pub ordering: Option<ArrayRef>,
    /// The base file rows the records are versions of, when [`LogRows::by_position`].
    pub positions: Option<Vec<u64>>,
}

/// The log records of one file slice, block by block.
pub struct LogRows {
    reader: BaseHoodieLogRecordReader,
    decoder: Decoder,
    /// The blocks to read, oldest first.
    blocks: Vec<LogBlock>,
    /// Runs of blocks whose content is fetched together, in order.
    windows: VecDeque<Vec<usize>>,
    fetched: HashMap<usize, bytes::Bytes>,
    next_block: usize,
    /// Batches of the current block.
    ready: VecDeque<LogRowBlock>,
    /// What data records are projected to.
    schema: SchemaRef,
    order: LogOrder,
    ordering_type: Option<DataType>,
    by_position: bool,
    refusal: Option<String>,
}

impl std::fmt::Debug for LogRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogRows")
            .field("blocks", &self.blocks.len())
            .field("order", &self.order)
            .field("by_position", &self.by_position)
            .field("refusal", &self.refusal)
            .finish_non_exhaustive()
    }
}

impl LogRows {
    /// Walks the block headers of the slice `reader` was built for. `base_instant` is the commit time of its
    /// base file.
    pub(crate) async fn open(
        mut reader: BaseHoodieLogRecordReader,
        schema: SchemaRef,
        ordering_type: Option<DataType>,
        base_instant: Option<&str>,
    ) -> Result<Self> {
        let blocks = reader.admitted_blocks().await?;
        let context = reader.reader_context.clone();
        let LogMerge {
            order,
            mut refusal,
            ..
        } = LogMerge::of(&context);
        let carries_rows = |b: &LogBlock| {
            matches!(
                b.block_type,
                BlockType::AvroData | BlockType::ParquetData | BlockType::HfileData | BlockType::Delete
            )
        };
        if blocks.iter().any(|b| {
            b.header
                .get(&BlockMetadataKey::IsPartial)
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        }) {
            refusal = Some("partial updates".to_string());
        }
        // Positions count only when every block has them for this base file: a row is found by its position
        // or by its key, not by both.
        let by_position = base_instant.is_some()
            && blocks.iter().filter(|b| carries_rows(b)).all(|b| {
                b.base_file_instant_time_of_positions() == base_instant
                    && b.record_positions_header().is_some_and(|h| !h.is_empty())
            });
        let budget = crate::storage::reader::stream_window_size(&HudiConfigs::new(
            context.table_config.clone(),
        ))
        .map_err(CoreError::ReadLogFileError)?;
        let windows = BaseHoodieLogRecordReader::plan_content_windows(&blocks, budget).into();
        Ok(Self {
            decoder: reader.block_decoder(),
            reader,
            blocks,
            windows,
            fetched: HashMap::new(),
            next_block: 0,
            ready: VecDeque::new(),
            schema,
            order,
            ordering_type,
            by_position,
            refusal,
        })
    }

    /// Why the records cannot be merged one version at a time, if they cannot.
    #[must_use]
    pub fn refusal(&self) -> Option<&str> {
        self.refusal.as_deref()
    }

    /// How the versions of a row are ordered.
    #[must_use]
    pub fn order(&self) -> LogOrder {
        self.order
    }

    /// Whether every block says which base file rows its records are versions of. If not, rows are found by
    /// their keys.
    #[must_use]
    pub fn by_position(&self) -> bool {
        self.by_position
    }

    /// The most bytes of encoded log content held at once: the largest run of blocks fetched together.
    #[must_use]
    pub fn window_bytes(&self) -> u64 {
        let length = |i: &usize| {
            self.blocks[*i]
                .deferred_content
                .as_ref()
                .map_or(0, |c| c.location.content_length)
        };
        self.windows
            .iter()
            .map(|w| w.iter().map(length).sum())
            .max()
            .unwrap_or(0)
    }

    /// The next records; `None` after the last block.
    ///
    /// # Errors
    /// A failed read, a block that cannot be decoded, or records whose ordering values are not of the table's
    /// ordering type.
    pub async fn next(&mut self) -> Result<Option<LogRowBlock>> {
        if let Some(reason) = &self.refusal {
            return Err(CoreError::Unsupported(format!(
                "log records with {reason} cannot be read version by version"
            )));
        }
        loop {
            if let Some(ready) = self.ready.pop_front() {
                return Ok(Some(ready));
            }
            let at = self.next_block;
            if at >= self.blocks.len() {
                return Ok(None);
            }
            if self.windows.front().is_some_and(|w| w.first() == Some(&at))
                && let Some(window) = self.windows.pop_front()
            {
                BaseHoodieLogRecordReader::fetch_window(&mut self.blocks, &window, &mut self.fetched)
                    .await?;
            }
            self.next_block += 1;
            self.decode(at)?;
        }
    }

    /// Decodes block `at` into `ready` and lets its bytes go.
    fn decode(&mut self, at: usize) -> Result<()> {
        let block = &mut self.blocks[at];
        if !matches!(
            block.block_type,
            BlockType::AvroData | BlockType::ParquetData | BlockType::HfileData | BlockType::Delete
        ) {
            block.resident_content = None;
            block.deferred_content = None;
            return Ok(());
        }
        let bytes = BaseHoodieLogRecordReader::queued_block_content(block, self.fetched.remove(&at))?;
        if let Some(bytes) = bytes {
            block.decode_fetched(&self.decoder, bytes)?;
        }
        let LogBlockContent::Records(content) = std::mem::take(&mut block.content) else {
            return Err(CoreError::LogBlockError(
                "a log block without records".to_string(),
            ));
        };
        let mut positions = match block.record_positions_header() {
            Some(header) if self.by_position => Some(decode_record_positions(header)?.into_iter()),
            _ => None,
        };
        let rows: usize = content.num_data_rows() + content.num_delete_rows();
        if let Some(p) = &positions
            && p.len() != rows
        {
            return Err(CoreError::LogBlockError(format!(
                "a log block of {rows} records has {} record positions",
                p.len()
            )));
        }
        let context = self.reader.reader_context.clone();
        let records = &context.record_context;
        let ordering = |values: Option<Vec<Option<OrderingValue>>>, rows: usize| {
            let (LogOrder::EventTime, Some(to)) = (self.order, &self.ordering_type) else {
                return Ok(None);
            };
            ordering_array(values.unwrap_or_else(|| vec![None; rows]), to).map(Some)
        };
        for batch in content.data_batches {
            if batch
                .schema()
                .metadata()
                .contains_key(PARTIAL_UPDATE_SCHEMA_KEY)
            {
                return Err(CoreError::Unsupported(
                    "partial updates in a log block that does not say so".to_string(),
                ));
            }
            let n = batch.num_rows();
            let markers = DeleteMarkers::new(&batch, context.schema_handler.delete_context());
            let deletes: Vec<bool> = (0..n).map(|row| markers.is_delete(row)).collect();
            self.ready.push_back(LogRowBlock {
                keys: records.record_key_array(&batch)?,
                deletes: deletes
                    .contains(&true)
                    .then(|| BooleanArray::from(deletes)),
                ordering: ordering(records.get_ordering_values(&batch)?, n)?,
                positions: positions.as_mut().map(|p| p.by_ref().take(n).collect()),
                rows: Some(project_batch_to_schema(&batch, &self.schema)?),
            });
        }
        for (batch, _) in content.delete_batches {
            let (keys, values): (Vec<String>, Vec<Option<OrderingValue>>) = records
                .delete_batch_to_keys_with_ordering(&batch)?
                .into_iter()
                .unzip();
            let n = keys.len();
            self.ready.push_back(LogRowBlock {
                keys: StringArray::from(keys),
                rows: None,
                deletes: None,
                ordering: ordering(Some(values), n)?,
                positions: positions.as_mut().map(|p| p.by_ref().take(n).collect()),
            });
        }
        Ok(())
    }
}

/// The type ordering values of a column of type `from` are compared in: `Int64` for integers, dates,
/// timestamps and booleans, `Float64`, `Utf8`, or the decimal itself. `None` for a type that has no order.
#[must_use]
pub fn ordering_type(from: &DataType) -> Option<DataType> {
    Some(match from {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Boolean
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(..) => DataType::Int64,
        DataType::Float32 | DataType::Float64 => DataType::Float64,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::Decimal128(_, scale) if (0..=38).contains(scale) => {
            DataType::Decimal128(38, *scale)
        }
        _ => return None,
    })
}

/// `values` as an array of type `to`, one of [`ordering_type`]'s. A record without an ordering value (NULL, or
/// the default that stands for none) is NULL.
fn ordering_array(values: Vec<Option<OrderingValue>>, to: &DataType) -> Result<ArrayRef> {
    let mismatch = |v: &OrderingValue| {
        CoreError::Unsupported(format!(
            "an ordering value {v:?} in a table whose ordering type is {to}"
        ))
    };
    let values = values
        .into_iter()
        .map(|v| v.filter(|v| !matches!(v, OrderingValue::Default)));
    Ok(match to {
        DataType::Int64 => {
            let mut b = Int64Builder::new();
            for v in values {
                b.append_option(match v {
                    None => None,
                    Some(OrderingValue::Long(v)) => Some(v),
                    Some(v) => return Err(mismatch(&v)),
                });
            }
            Arc::new(b.finish())
        }
        DataType::Float64 => {
            let mut b = Float64Builder::new();
            for v in values {
                b.append_option(match v {
                    None => None,
                    Some(OrderingValue::Double(v)) => Some(v),
                    Some(v) => return Err(mismatch(&v)),
                });
            }
            Arc::new(b.finish())
        }
        DataType::Utf8 => {
            let mut b = StringBuilder::new();
            for v in values {
                b.append_option(match v {
                    None => None,
                    Some(OrderingValue::String(v)) => Some(v),
                    Some(v) => return Err(mismatch(&v)),
                });
            }
            Arc::new(b.finish())
        }
        DataType::Decimal128(precision, to_scale) => {
            let mut b = Decimal128Builder::new().with_precision_and_scale(*precision, *to_scale)?;
            for v in values {
                b.append_option(match v {
                    None => None,
                    Some(OrderingValue::Decimal { unscaled, scale }) if scale == *to_scale => {
                        Some(unscaled)
                    }
                    Some(v) => return Err(mismatch(&v)),
                });
            }
            Arc::new(b.finish())
        }
        other => {
            return Err(CoreError::Unsupported(format!(
                "ordering values of type {other}"
            )));
        }
    })
}
