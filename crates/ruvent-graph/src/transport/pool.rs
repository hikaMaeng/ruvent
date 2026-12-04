use ruvent_client::worker::Retry;
use std::{future::Future, io, sync::OnceLock, time::Duration};
use tokio::{
    runtime::{Builder, Runtime},
    task::JoinHandle,
};

/// Runs the whole application handler on a separate runtime so its task-local
/// state travels with it. Each service limits admission before submitting work.
pub(super) struct ExecutionPool {
    threads: usize,
    runtime: OnceLock<io::Result<Runtime>>,
}

impl ExecutionPool {
    pub(super) fn new(slots: u32) -> Self {
        let cores = std::thread::available_parallelism().map_or(1, |count| count.get());
        Self { threads: (slots.max(1) as usize).min(cores), runtime: OnceLock::new() }
    }

    pub(super) async fn run<T, F>(&self, work: F) -> Result<T, Retry>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, Retry>> + Send + 'static,
    {
        let runtime = self
            .runtime
            .get_or_init(|| Builder::new_multi_thread().worker_threads(self.threads).thread_name("ruvent-graph-executor").enable_all().build())
            .as_ref()
            .map_err(|error| Retry::failed(Duration::from_secs(1)).because(error.to_string()))?;
        let mut task = ExecutionTask(runtime.spawn(work));
        (&mut task.0).await.map_err(|error| Retry::failed(Duration::from_secs(1)).because(error.to_string()))?
    }
}

impl Drop for ExecutionPool {
    fn drop(&mut self) {
        if let Some(Ok(runtime)) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

struct ExecutionTask<T>(JoinHandle<T>);

impl<T> Drop for ExecutionTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
