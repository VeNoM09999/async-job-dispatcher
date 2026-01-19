#![allow(dead_code, unused_variables)]

use crate::async_job_queue::lib::DispatcherBuilder;
use std::time::Duration;
mod async_job_queue;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dispacther = DispatcherBuilder::new().metrics(true).workers(5).build();
    let producer = async {
        for _ in 0..50 {
            let job_factory = || {
                Box::pin(async {
                    println!("Job Started");
                    tokio::time::sleep(Duration::from_secs(11)).await;
                    println!("Job Ended");
                    Ok(())
                })
            };
            dispacther.dispatch(job_factory).await
        }
    };

    producer.await;
    tokio::time::sleep(Duration::from_secs(7)).await;

    let metrics = dispacther.metrics();
    dispacther.shutdown();
    if let Ok(metric) = metrics {
        println!("Job Processed : {}, Jobs Failed: {}", metric.0, metric.1);
    }

    tokio::time::sleep(Duration::from_secs(120)).await;
    Ok(())
}

enum JobError {
    NetworkFailure,
    Timeout,
}
