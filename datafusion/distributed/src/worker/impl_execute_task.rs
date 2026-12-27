use crate::ExecuteTaskRequest;
use crate::common::catch_panic_stream;
use crate::worker::worker_service::Worker;
#[cfg(feature = "grpc")]
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Result, exec_err, internal_datafusion_err};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
#[cfg(feature = "grpc")]
use datafusion::physical_expr::Partitioning;
#[cfg(feature = "grpc")]
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::TryStreamExt;
use std::sync::Arc;
use std::time::Duration;

const WAIT_PLAN_TIMEOUT_SECS: u64 = 10;

/// Only an adaptive transport needs source key positions to price the vector.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum HashRequest {
    Ordinary,
    Fixed,
    #[cfg(feature = "grpc")]
    Adaptive,
}

/// Proof that these streams came from execute_group_output. Use the actual
/// producer columns, never a field name supplied by the incoming data.
#[cfg(feature = "grpc")]
#[derive(Clone)]
pub(crate) struct GroupPayload {
    pub(crate) schema: SchemaRef,
    pub(crate) columns: Arc<[usize]>,
}

pub(crate) struct PartitionStreams {
    pub(crate) streams: Vec<SendableRecordBatchStream>,
    pub(crate) context: Arc<TaskContext>,
    #[cfg(feature = "grpc")]
    pub(crate) groups: Option<GroupPayload>,
}

/// Builds several per-partition streams by retrieving the appropriate entry from [TaskDataEntries]
/// based on the task key extracted from [ExecuteTaskRequest].
///
/// This method is async mainly for the key retrieval operation from [TaskDataEntries], but it does
/// not start polling any stream, it just instantiates them.
impl Worker {
    pub async fn execute_task(
        &self,
        request: ExecuteTaskRequest,
    ) -> Result<(Vec<SendableRecordBatchStream>, Arc<TaskContext>)> {
        let output = self
            .execute_partition_range(request, HashRequest::Ordinary)
            .await?;
        Ok((output.streams, output.context))
    }

    pub(crate) async fn execute_partition_range(
        &self,
        request: ExecuteTaskRequest,
        hashes: HashRequest,
    ) -> Result<PartitionStreams> {
        let entry = self
            .task_data_entries
            .get_with(request.task_key, async { Default::default() })
            .await;

        // Other request is responsible for writing the plan that belongs to this TaskKey, so
        // we'll resolve immediately if it was already there, or wait until it's ready.
        let task_data = match entry.read(Duration::from_secs(WAIT_PLAN_TIMEOUT_SECS)).await {
            Ok(task_data) => task_data,
            Err(e) => {
                // Entries do not expire by time, so the empty one this request created goes now.
                self.release(request.task_key, &entry, true).await;
                return exec_err!("Worker::execute_task timed-out while waiting for the plan to be set by the coordinator. ({e})");
            }
        }
        .map_err(DataFusionError::Shared)?;
        task_data.task_data_metrics.mark_execution_started_once();

        let grouped = hashes != HashRequest::Ordinary;
        let (plan, carry) = task_data.plan(request.producer_head, grouped)?;
        let outcome_tracker = task_data.outcome_tracker;
        let task_ctx = task_data.task_ctx;
        let partition_count = plan.properties().partitioning.partition_count();
        let plan_name = plan.name();
        let exchange = if carry {
            Some(
                plan.downcast_ref::<RepartitionExec>()
                    .ok_or_else(|| internal_datafusion_err!("Missing grouped producer"))?,
            )
        } else {
            None
        };
        // DataFusion validates the full route in execute_group_output.
        // Its worker-selection salt is a literal, never a payload column.
        #[cfg(feature = "grpc")]
        let groups = match (hashes, exchange.map(RepartitionExec::partitioning)) {
            (HashRequest::Adaptive, Some(Partitioning::Hash(keys, _))) => Some(GroupPayload {
                schema: plan.schema(),
                columns: keys
                    .iter()
                    .filter_map(|expr| expr.downcast_ref::<Column>().map(Column::index))
                    .collect(),
            }),
            _ => None,
        };

        // Execute all the requested partitions at once, and collect all the streams so that they
        // can be merged into a single one at the end of this function.
        let n_streams = request.target_partition_end - request.target_partition_start;
        let mut streams = Vec::with_capacity(n_streams);
        for partition in request.target_partition_start..request.target_partition_end {
            if partition >= partition_count {
                return exec_err!(
                    "partition {partition} not available. The head plan {plan_name} of the stage just has {partition_count} partitions"
                );
            }

            // Catch panics inside the tracker so that they are recorded as the task's failure,
            // and so that a panic fails the query with an error whichever caller polls the stream.
            let stream = if let Some(exchange) = exchange {
                let stream = exchange.execute_group_output(partition, Arc::clone(&task_ctx))?;
                if grouped {
                    stream
                } else {
                    // A legacy consumer sharing this producer expects the original schema.
                    let schema = plan.schema();
                    let columns = (0..schema.fields().len()).collect::<Vec<_>>();
                    Box::pin(RecordBatchStreamAdapter::new(
                        schema,
                        stream.and_then(move |batch| {
                            std::future::ready(
                                batch.project(&columns).map_err(DataFusionError::from),
                            )
                        }),
                    )) as SendableRecordBatchStream
                }
            } else {
                plan.execute(partition, Arc::clone(&task_ctx))?
            };
            let stream_schema = stream.schema();
            let stream = outcome_tracker.track(catch_panic_stream(stream));
            streams.push(Box::pin(RecordBatchStreamAdapter::new(stream_schema, stream)) as _);
        }
        Ok(PartitionStreams {
            streams,
            context: task_ctx,
            #[cfg(feature = "grpc")]
            groups,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::{ExecuteTaskRequest, ProducerHead, TaskKey, Worker};
    use uuid::Uuid;

    /// Entries no longer expire by time, so a request whose plan never arrives must not leave
    /// its empty entry behind for the life of the worker.
    #[tokio::test(start_paused = true)]
    async fn a_request_whose_plan_never_arrives_removes_its_entry() {
        let worker = Worker::default();
        let task_key = TaskKey {
            query_id: Uuid::nil(),
            stage_id: 1,
            task_number: 0,
        };
        let result = worker
            .execute_task(ExecuteTaskRequest {
                task_key,
                target_partition_start: 0,
                target_partition_end: 1,
                producer_head: ProducerHead::None,
            })
            .await;
        assert!(result.is_err());
        worker.task_data_entries.run_pending_tasks().await;
        assert!(!worker.task_data_entries.contains_key(&task_key));
    }
}
