# Project Async Job Dispatcher


## Features
- Can provide number of workers
- Retry on job timeouts
- Metrics
- Gracefull workers shutdown
- No Locks , Only Channels

# Usage
```
    // Creating Dispatcher for managing/assigning incoming job to workers
    let dispacther = DispatcherBuilder::new().metrics(true).workers(2).build();

    // Producing jobs and dispatching them
    let producer = async {
        for _ in 0..50 {
            let job_factory = || {
                Box::pin(async {
                    tokio::time::sleep(Duration::from_secs(9)).await;
                    Ok(())
                })
            };
            dispacther.dispatch(job_factory).await
        }
    };
    producer.await;

    // For Gracefull shutdowns
    dispacther.shutdown();


```


# More Information 
1. `Retries`

- Can perform retries if job timed out default 60s. If job failes more than two times it will be considered as failed.

2. `Metrics`

- Keeps tracks of the successfully processed jobs and failed jobs. It can be toggled on and off when creating dispatcher.

3. `No Locks`

- It means no mutex or RWLock was used for synchronization of jobs. All job are send/distributed to workers via `tokio::sync::mpsc::channel` with a backpressure

4. `Gracefull shutdowns`

- Once the Shutdown is called the sender will stop receiving jobs (dropped) and  all the queud jobs will completed by workers and later workers will be dropped.


# Working

## DispatcherBuilder 
- Its pupose is to build the final dispatcher with arguments like metrics enabled, workers count, retry count.

## Dispatcher
- 

## Worker
- 
## Retry Manager
- 
## Timeout Manager
- 
## Metrics Manager
- 