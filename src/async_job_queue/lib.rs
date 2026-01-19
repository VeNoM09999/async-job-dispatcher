use std::{
    sync::{Arc, atomic::AtomicUsize},
    time::Duration,
};

use crate::JobError;
use tokio::sync::mpsc::{self};

// Basic Job Queue
enum JobStatus {
    Completed,
    Failed,
    Timedout,
}

struct TimeoutManager;

impl TimeoutManager {
    async fn start(duration_time: u64) {
        tokio::time::sleep(Duration::from_secs(duration_time)).await;
        println!("Job Timed out!");
    }
}
struct RetryManager {
    retry_times: usize,
}

impl RetryManager {
    async fn start<F, Fut>(job: F, max_retries: usize, sender: &mpsc::Sender<JobStatus>)
    where
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), JobError>> + Send + 'static,
    {
        let mut retry_times = 0;
        while retry_times <= max_retries {
            let result = job();
            let option_res = tokio::select! {
                job_res = result => Some(job_res),
                _ = TimeoutManager::start(10) => None
            };
            match option_res {
                Some(res) => match res {
                    Ok(_) => {
                        let _ = sender.send(JobStatus::Completed).await;
                    }
                    Err(_) => {
                        let _ = sender.send(JobStatus::Failed).await;
                    }
                },
                None => {
                    let _ = sender.send(JobStatus::Timedout).await;
                    retry_times += 1;
                }
            }
        }
    }
}

struct Worker {
    retry_manager: RetryManager,
}

impl Worker {
    async fn run<F, Fut>(
        &self,
        mut recv: mpsc::Receiver<F>,
        metrics_sender: Option<mpsc::Sender<JobStatus>>,
    ) where
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), JobError>> + Send + 'static,
    {
        loop {
            let job = tokio::select! {
                  job = recv.recv() => job,
                  else => None
            };

            match job {
                None => {
                    eprintln!("Worker Shutting down...");
                    break;
                }
                Some(j) => {
                    if let Some(ref sender) = metrics_sender {
                        RetryManager::start(j, 22, sender).await
                    }
                }
            }
        }
    }
}

pub struct MetricsManager {
    enabled: bool,
    job_processed: AtomicUsize,
    job_failed: AtomicUsize,
}

impl MetricsManager {
    fn completed(&self) {
        self.job_processed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn failed(&self) {
        self.job_failed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

pub struct Dispatcher<F, Fut>
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), JobError>> + Send + 'static,
{
    sender: mpsc::Sender<F>,
    metrics: Arc<MetricsManager>,
}

impl<F, Fut> Dispatcher<F, Fut>
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), JobError>> + Send + 'static,
{
    pub async fn dispatch(&self, func: F) {
        let _ = self.sender.send(func).await;
    }

    pub fn shutdown(self) {
        drop(self.sender);
    }

    pub fn metrics(&self) -> Result<(usize, usize), Box<dyn std::error::Error>> {
        if self.metrics.enabled {
            Ok((
                self.metrics
                    .job_processed
                    .load(std::sync::atomic::Ordering::Relaxed),
                self.metrics
                    .job_failed
                    .load(std::sync::atomic::Ordering::Relaxed),
            ))
        } else {
            Err("Metrics is disabled".into())
        }
    }
}

pub struct DispatcherBuilder {
    worker_pool_size: usize,
    metrics: bool,
    queue_capacity: usize,
}

impl DispatcherBuilder {
    pub fn new() -> Self {
        Self {
            worker_pool_size: 2,
            metrics: false,
            queue_capacity: 100,
        }
    }

    pub fn workers(mut self, quantity: usize) -> Self {
        self.worker_pool_size = quantity;
        self
    }

    pub fn metrics(mut self, enable: bool) -> Self {
        self.metrics = enable;
        self
    }

    pub fn build<F, Fut>(self) -> Dispatcher<F, Fut>
    where
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), JobError>> + Send + 'static,
    {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<F>(self.queue_capacity);
        let metrics_manager = Arc::new(MetricsManager {
            enabled: self.metrics,
            job_failed: AtomicUsize::new(0),
            job_processed: AtomicUsize::new(0),
        });

        let metrics_sender = if self.metrics {
            let cloned_manager = Arc::clone(&metrics_manager);
            let (metric_tx, mut metric_rx) = tokio::sync::mpsc::channel::<JobStatus>(100);
            tokio::task::spawn(async move {
                while let Some(status) = metric_rx.recv().await {
                    match status {
                        JobStatus::Completed => {
                            cloned_manager.completed();
                        }
                        JobStatus::Failed => {
                            cloned_manager.failed();
                        }
                        JobStatus::Timedout => {}
                    }
                }
            });
            Some(metric_tx)
        } else {
            None
        };

        let mut worker_senders = Vec::with_capacity(self.worker_pool_size);

        for _ in 0..self.worker_pool_size {
            let (worker_tx, worker_rx) = mpsc::channel::<F>(100);
            worker_senders.push(worker_tx);
            let cloned_metrics_sender = metrics_sender.clone();

            tokio::task::spawn(async {
                let worker = Worker {
                    retry_manager: RetryManager { retry_times: 2 },
                };

                worker.run(worker_rx, cloned_metrics_sender).await
            });
        }

        tokio::task::spawn(async move {
            let mut idx = 0;
            while let Some(job) = rx.recv().await {
                let tx = &worker_senders[idx % worker_senders.len()];
                match tx.send(job).await {
                    Ok(_) => {}
                    Err(err) => {
                        eprintln!("Receiver Died Full Error : {}", err);
                    }
                }
                idx += 1;
            }

            drop(worker_senders);
        });

        Dispatcher {
            sender: tx,
            metrics: metrics_manager,
        }
    }
}

// TODO : Timeouts
// TODO : Retry
