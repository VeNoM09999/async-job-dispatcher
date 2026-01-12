use std::sync::{Arc, atomic::AtomicUsize};

use crate::Job;
use tokio::sync::mpsc;

// Basic Job Queue
enum JobStatus {
    Completed,
    Failed,
}

struct Worker;

impl Worker {
    async fn run(mut recv: mpsc::Receiver<Job>, metrics_sender: Option<mpsc::Sender<JobStatus>>) {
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
                    let result = j.await;
                    if let Some(ref sender) = metrics_sender {
                        match result {
                            Err(e) => {
                                let _ = sender.send(JobStatus::Failed).await;
                            }
                            Ok(()) => {
                                let _ = sender.send(JobStatus::Completed).await;
                            }
                        }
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

pub struct Dispatcher {
    sender: mpsc::Sender<Job>,
    metrics: Arc<MetricsManager>,
}

impl Dispatcher {
    pub async fn dispatch(&self, func: Job) {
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

    pub fn build(self) -> Dispatcher {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Job>(self.queue_capacity);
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
                    }
                }
            });
            Some(metric_tx)
        } else {
            None
        };

        let mut worker_senders = Vec::with_capacity(self.worker_pool_size);

        for _ in 0..self.worker_pool_size {
            let (worker_tx, worker_rx) = mpsc::channel::<Job>(100);
            worker_senders.push(worker_tx);
            let cloned_metrics_sender = metrics_sender.clone();

            tokio::task::spawn(async { Worker::run(worker_rx, cloned_metrics_sender).await });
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
