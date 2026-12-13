//! A task for the operator to strike, restore, and see in a snapshot.

use docket::{Docket, Task, Worker};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Task)]
#[task(name = "trace")]
struct Trace {
    message: String,
}

pub async fn produce(docket: &Docket) -> docket::Result<()> {
    docket.strikes_loaded().await;
    docket
        .add(Trace {
            message: "received".into(),
        })
        .key("order")
        .await?;
    Ok(())
}

pub fn worker(docket: &Docket, worker: Worker) -> Worker {
    docket.register(|_, args: Trace| async move {
        tracing::info!("{}", args.message);
        Ok::<_, docket::Error>(())
    });
    worker
}
