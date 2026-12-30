//! Size rows before IPC. Flight's generic splitter slices by buffer capacity;
//! the IPC writer then includes every backing buffer of every byte-view slice.

use crate::common::array_slice_size;
use arrow_select::dictionary::garbage_collect_any_dictionary;
use datafusion::arrow::array::{ArrayRef, AsArray, GenericByteViewArray, RecordBatch};
use datafusion::arrow::datatypes::{ByteViewType, DataType};
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use std::sync::Arc;

/// One source batch at a time. Nothing polls the next input until the caller
/// takes the last slice. Dropping the stream releases the retained batch and
/// its reservation, including while a frame is blocked by backpressure.
pub(super) fn split(
    input: SendableRecordBatchStream,
    limit: usize,
    pool: Arc<dyn MemoryPool>,
) -> BoxStream<'static, Result<RecordBatch>> {
    input
        .map(move |batch| {
            let slices = Fragments::new(batch?, limit.max(1), &pool)?;
            Ok::<_, DataFusionError>(stream::iter(slices))
        })
        .try_flatten()
        .boxed()
}

struct Fragments {
    batch: Option<RecordBatch>,
    offset: usize,
    step: usize,
    limit: usize,
    held: Option<MemoryReservation>,
}

impl Fragments {
    fn new(batch: RecordBatch, limit: usize, pool: &Arc<dyn MemoryPool>) -> Result<Self> {
        // Dictionaries are separate IPC messages. Prune once, then let all
        // slices share the same dictionary and its key domain.
        let batch = prune_dictionaries(batch)?;
        let bytes = if limit == usize::MAX {
            0
        } else {
            payload_size(&batch)
        };
        let parts = bytes.div_ceil(limit).max(1);
        let step = batch.num_rows().div_ceil(parts).max(1);
        let held = if step < batch.num_rows() {
            let held = MemoryConsumer::new("WorkerFragment").register(pool);
            held.try_grow(get_record_batch_memory_size(&batch))?;
            Some(held)
        } else {
            None
        };
        Ok(Self {
            batch: Some(batch),
            offset: 0,
            step,
            limit,
            held,
        })
    }
}

impl Iterator for Fragments {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.batch.take()?;
        let rows = batch.num_rows();
        if self.offset == 0 && self.step >= rows {
            return Some(compact_views(batch));
        }

        // Equal row counts are an estimate. Refine oversized slices when
        // variable lengths are skewed. A single row is indivisible.
        let mut len = self.step.min(rows - self.offset);
        loop {
            let slice = batch.slice(self.offset, len);
            let bytes = payload_size(&slice);
            if bytes <= self.limit || len == 1 {
                self.offset += len;
                if self.offset < rows {
                    // Grow back after a run of unusually long rows. Bound
                    // each adjustment so one outlier cannot set the pace
                    // for the rest of the batch.
                    self.step = if bytes <= self.limit / 2 {
                        len.saturating_mul(2)
                    } else {
                        len
                    };
                    self.batch = Some(batch);
                } else {
                    // There is no retained input while the last encoded
                    // frame waits for the downstream queue.
                    self.held = None;
                }
                return Some(compact_views(slice));
            }
            len = len.div_ceil(2);
        }
    }
}

fn payload_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| {
            if let Some(dictionary) = column.as_any_dictionary_opt() {
                array_slice_size(dictionary.keys())
            } else {
                array_slice_size(column.as_ref())
            }
        })
        .fold(0, usize::saturating_add)
}

fn prune_dictionaries(batch: RecordBatch) -> Result<RecordBatch> {
    if !batch
        .columns()
        .iter()
        .any(|a| a.as_any_dictionary_opt().is_some())
    {
        return Ok(batch);
    }
    let (schema, mut columns, _) = batch.into_parts();
    for column in &mut columns {
        if let Some(dictionary) = column.as_any_dictionary_opt() {
            let pruned = garbage_collect_any_dictionary(dictionary)?;
            let dictionary = pruned.as_any_dictionary();
            *column = match compact_view(dictionary.values()) {
                Some(values) => dictionary.with_values(values),
                None => pruned,
            };
        }
    }
    Ok(RecordBatch::try_new(schema, columns)?)
}

fn compact_views(batch: RecordBatch) -> Result<RecordBatch> {
    if !batch.columns().iter().any(|column| {
        matches!(
            column.data_type(),
            DataType::Utf8View | DataType::BinaryView
        )
    }) {
        return Ok(batch);
    }
    let (schema, mut columns, _) = batch.into_parts();
    for column in &mut columns {
        if let Some(view) = compact_view(column) {
            *column = view;
        }
    }
    Ok(RecordBatch::try_new(schema, columns)?)
}

fn compact_view(array: &ArrayRef) -> Option<ArrayRef> {
    array
        .as_string_view_opt()
        .and_then(compact)
        .or_else(|| array.as_binary_view_opt().and_then(compact))
}

// Even when referenced lengths add up to the full buffer size, repeated
// references can hide unused ranges. Compact only the rows actually sent.
fn compact<T: ByteViewType>(view: &GenericByteViewArray<T>) -> Option<ArrayRef> {
    (!view.data_buffers().is_empty()).then(|| Arc::new(view.gc()) as ArrayRef)
}
