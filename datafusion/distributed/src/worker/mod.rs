mod impl_coordinator_channel;
mod impl_execute_task;
mod session_builder;
mod single_write_multi_read;
mod task_data;
#[cfg(any(test, feature = "integration"))]
pub(crate) mod test_utils;
mod worker_connection_pool;
mod worker_service;

#[cfg(feature = "grpc")]
pub(crate) use impl_execute_task::GroupPayload;
pub(crate) use impl_execute_task::HashRequest;
pub(crate) use single_write_multi_read::SingleWriteMultiRead;
pub(crate) use worker_connection_pool::WorkerConnectionPool;

pub use impl_coordinator_channel::CoordinatorChannelResult;
pub use session_builder::{
    DefaultSessionBuilder, MappedWorkerSessionBuilder, MappedWorkerSessionBuilderExt,
    WorkerQueryContext, WorkerSessionBuilder,
};
pub use task_data::TaskData;
pub use worker_service::Worker;

/// Internal execute-task capability. The config prefix is reserved against
/// passthrough headers. An unaware transport can omit it and send ordinary rows.
pub(crate) const GROUP_HASH_HEADER: &str = "x-datafusion-distributed-config-group-hash";
pub(crate) const GROUP_HASH_VERSION: &str = "1";
