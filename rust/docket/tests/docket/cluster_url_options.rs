//! What the credentials and the scheme of a cluster URL do to subscriptions.
//! pydocket's tests of these are in `test_cluster_url_options.py` and
//! `test_cluster_url_credentials.py`.

use docket::{BasicAuth, Docket};

use crate::credentials::{allow, completes, nodes};
use crate::support::cluster::Cluster;
use crate::support::{Echo, url, within, worker};

/// The worker's own subscription, the run's events, and every command use
/// the user that the URL names.
#[tokio::test]
async fn subscribes_with_a_username_and_password_that_the_url_has_to_encode() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let name = format!("docket-test-{}", uuid::Uuid::now_v7());
    let user = BasicAuth::new(format!("{name}@example/orders"), "p@ss/w:rd%".into());
    for node in &mut nodes(&url()).await {
        allow(node, &user).await;
    }
    let address = cluster.url.address();
    let url = format!("redis+cluster://{name}%40example%2Forders:p%40ss%2Fw%3Ard%25@{address}");
    let docket = Docket::connect(&name, url).await.unwrap();
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let execution = docket.add(Echo::new("encoded")).await.unwrap();
    let events = execution.subscribe().await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert!(within(10, completes(events)).await);
}
