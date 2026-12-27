//! Decide on the producer's actual rows after repartition, before Flight
//! compression and fragmentation. In-process streams pay no wire cost.

use super::worker_service::encoder;
use crate::worker::GroupPayload;
use arrow_flight::FlightData;
use arrow_flight::error::{FlightError, Result as FlightResult};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, UInt64Type};
use datafusion::arrow::ipc::writer::IpcWriteOptions;
use datafusion::common::{Result, internal_err};
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::sync::Arc;
use tokio::sync::oneshot;

/// Only this capability allows schema changes within a Flight response.
/// Version 1 peers continue to use a single layout for the whole call.
pub(super) const ADAPTIVE: &str = "2";

const SAMPLE: usize = 64;

/// The decision is local to one partition stream. It cannot change the
/// partition, aggregate state or number of rows. An omitted vector is
/// reconstructed by GroupHashLayout::receive before any table probe.
pub(super) struct Policy {
    groups: GroupPayload,
    pool: Arc<dyn MemoryPool>,
    compressed: bool,
    carrying: bool,
}

impl Policy {
    pub(super) fn new(groups: GroupPayload, pool: Arc<dyn MemoryPool>, compressed: bool) -> Self {
        Self {
            groups,
            pool,
            compressed,
            carrying: false,
        }
    }

    pub(super) fn select(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        let width = self.groups.schema.fields().len();
        if batch.num_columns() != width + 1 {
            return internal_err!("Expected a grouped producer batch");
        }
        let Some(hashes) = batch.column(width).as_primitive_opt::<UInt64Type>() else {
            return internal_err!("Expected a UInt64 group hash");
        };
        if hashes.null_count() != 0 {
            return internal_err!("Unexpected null group hash");
        }
        self.carrying = self.worth_sending(&batch, hashes.values());
        if self.carrying {
            return Ok(batch);
        }
        let (_, mut columns, _) = batch.into_parts();
        columns.truncate(width);
        Ok(RecordBatch::try_new(
            Arc::clone(&self.groups.schema),
            columns,
        )?)
    }

    fn worth_sending(&self, batch: &RecordBatch, hashes: &[u64]) -> bool {
        let rows = batch.num_rows();
        // Tiny fragments cannot reliably amortize a layout change. Keep
        // headroom for the vector in the encoder and the queued frame.
        if rows < 2 * SAMPLE {
            return false;
        }
        if let MemoryLimit::Finite(limit) = self.pool.memory_limit()
            && limit.saturating_sub(self.pool.reserved()) < rows.saturating_mul(2 * size_of::<u64>())
        {
            return false;
        }

        // Charge eight extra bytes against the distinct key bytes a receiver
        // would have to read. Require 8:1 to enter, 6:1 to stay. Compression
        // makes random hashes relatively dearer. These are conservative cost
        // estimates, not assumptions about a particular link's throughput.
        let ratio = if self.carrying { 6 } else { 8 };
        let target = size_of::<u64>() * ratio * if self.compressed { 2 } else { 1 };
        let mut sample = [(0_u64, 0_usize); SAMPLE];
        // Spread the sample across both ends, avoiding a power-of-two
        // stride on full Arrow batches. Offsets and view lengths suffice.
        let stride = (rows - 1) / (SAMPLE - 1);
        let remainder = (rows - 1) % (SAMPLE - 1);
        for (i, entry) in sample.iter_mut().enumerate() {
            let row = i * stride + i * remainder / (SAMPLE - 1);
            let mut size = 0_usize;
            for &column in self.groups.columns.iter() {
                let array = batch.column(column);
                if array.is_null(row) {
                    continue;
                }
                let length = match array.data_type() {
                    DataType::Utf8View => array.as_string_view().views()[row] as u32 as usize,
                    DataType::BinaryView => array.as_binary_view().views()[row] as u32 as usize,
                    DataType::Utf8 => array.as_string::<i32>().value_length(row) as usize,
                    DataType::LargeUtf8 => array.as_string::<i64>().value_length(row) as usize,
                    DataType::Binary => array.as_binary::<i32>().value_length(row) as usize,
                    DataType::LargeBinary => array.as_binary::<i64>().value_length(row) as usize,
                    _ => 0,
                };
                size = size.saturating_add(length);
            }
            *entry = (hashes[row], size.min(4 * target));
        }
        // Short keys fail even before discounting repeated values.
        if sample.iter().map(|&(_, size)| size).sum::<usize>() < SAMPLE * target {
            return false;
        }
        // Each hash contributes at most once. Collisions only reduce the
        // estimate. Cap outliers so a few large values cannot fund a batch.
        sample.sort_unstable_by_key(|&(hash, _)| hash);
        let mut previous = None;
        let mut distinct = 0;
        let mut bytes = 0;
        for (hash, size) in sample {
            if previous != Some(hash) && size > 0 {
                previous = Some(hash);
                distinct += 1;
                bytes += size;
            }
        }
        distinct >= SAMPLE / 2 && bytes >= SAMPLE * target
    }
}

type Batches = BoxStream<'static, FlightResult<RecordBatch>>;
type Next = Option<(RecordBatch, Batches)>;

/// One stock Flight encoder per consecutive run of the same layout. Flatten
/// polls runs sequentially. The one-shot moves the first changed batch and
/// remaining input to the next run without a task, read-ahead or batch copy.
pub(super) fn encode(
    mut batches: Batches,
    options: IpcWriteOptions,
    max_size: usize,
) -> BoxStream<'static, FlightResult<FlightData>> {
    let first = async move {
        let batch = batches.try_next().await?;
        Ok::<Next, FlightError>(batch.map(|batch| (batch, batches)))
    }
    .boxed();
    stream::try_unfold(first, move |next| {
        let options = options.clone();
        async move {
            let Some((first, input)) = next.await? else {
                return Ok::<_, FlightError>(None);
            };
            let width = first.num_columns();
            let (send, receive) = oneshot::channel::<Next>();
            let tail = stream::unfold((input, send), move |(mut input, send)| async move {
                match input.next().await {
                    None => {
                        let _ = send.send(None);
                        None
                    }
                    Some(Ok(batch)) if batch.num_columns() != width => {
                        let _ = send.send(Some((batch, input)));
                        None
                    }
                    Some(item) => Some((item, (input, send))),
                }
            });
            let encoder = encoder(options, max_size)
                .with_schema(first.schema())
                .build(stream::iter([Ok(first)]).chain(tail));
            let next = async move {
                receive.await.map_err(|_| FlightError::protocol("Grouped Flight input lost"))
            }
            .boxed();
            Ok(Some((encoder, next)))
        }
    })
    .try_flatten()
    .boxed()
}
