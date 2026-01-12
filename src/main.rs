#![allow(dead_code, unused_variables)]

use crate::async_job_queue::lib::DispatcherBuilder;
use std::{future::Future, pin::Pin, time::Duration};
mod async_job_queue;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dispacther = DispatcherBuilder::new().metrics(true).workers(5).build();
    let producer = async {
        for _ in 0..50 {
            dispacther
                .dispatch(Box::pin(async {
                    println!("Job Started");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    println!("Job Ended");
                    Ok(())
                }))
                .await
        }
    };

    producer.await;
    tokio::time::sleep(Duration::from_secs(7)).await;

    let metrics = dispacther.metrics();
    dispacther.shutdown();
    //     drop(dispacther);
    if let Ok(metric) = metrics {
        println!("Job Processed : {}, Jobs Failed: {}", metric.0, metric.1);
    }

    tokio::time::sleep(Duration::from_secs(120)).await;
    Ok(())
}

type Job = Pin<Box<dyn Future<Output = Result<(), JobError>> + Send + 'static>>;

enum JobError {
    NetworkFailure,
}
