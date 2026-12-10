use std::time::Duration;

use redis::{Client, ErrorKind, Value, cluster_routing::Slot};
use rstest::rstest;

use super::{Known, learn};
use crate::connection::credentials::tests::nodes;
use crate::connection::slots::cluster_url;
use crate::connection::{Backend, Settings, Topics};

mod replies;

fn text(value: &str) -> Value {
    Value::BulkString(value.as_bytes().to_vec())
}

/// A node as `CLUSTER SLOTS` lists it: host, port, ID, and metadata.
fn node(host: Value, port: i64) -> Value {
    Value::Array(vec![
        host,
        Value::Int(port),
        text("id"),
        Value::Array(vec![]),
    ])
}

/// A `CLUSTER SLOTS` reply for two ranges, each with a primary, and one
/// replica that both share.
fn slots(second_primary: Value) -> Value {
    Value::Array(vec![
        Value::Array(vec![
            Value::Int(0),
            Value::Int(8191),
            node(text("10.0.0.1"), 7000),
            node(text("10.0.0.2"), 7001),
        ]),
        Value::Array(vec![
            Value::Int(8192),
            Value::Int(16383),
            second_primary,
            node(text("10.0.0.2"), 7001),
        ]),
    ])
}

/// What `reply` says about `slot`, from a node at `url`.
fn learned(url: &str, reply: Value, slot: u16) -> redis::RedisResult<Known> {
    learn(&Client::open(url).unwrap(), Slot::new(slot).unwrap(), reply)
}

fn address(client: &Client) -> String {
    client.get_connection_info().addr().to_string()
}

#[rstest]
#[case::first_slot_of_a_range(8192, "10.0.0.3:7002")]
#[case::last_slot_of_a_range(16383, "10.0.0.3:7002")]
#[case::last_slot_of_the_range_before(8191, "10.0.0.1:7000")]
fn the_owner_is_the_primary_of_the_range_that_holds_the_slot(
    #[case] slot: u16,
    #[case] expected: &str,
) {
    let reply = slots(node(text("10.0.0.3"), 7002));
    let known = learned("redis://discovery:6379", reply, slot).unwrap();
    assert_eq!(address(&known.owner.unwrap()), expected);
}

#[test]
fn every_node_is_remembered_once() {
    let reply = slots(node(text("10.0.0.3"), 7002));
    let known = learned("redis://discovery:6379", reply, 0).unwrap();
    let nodes: Vec<String> = known.nodes.iter().map(address).collect();
    assert_eq!(nodes, ["10.0.0.1:7000", "10.0.0.2:7001", "10.0.0.3:7002"]);
}

#[rstest]
#[case::null(Value::Nil)]
#[case::empty(text(""))]
#[case::ipv4_wildcard(text("0.0.0.0"))]
#[case::ipv6_wildcard(text("::"))]
fn an_owner_with_no_host_of_its_own_has_the_host_that_answered(#[case] host: Value) {
    let known = learned("redis://discovery:6379", slots(node(host, 7002)), 9000).unwrap();
    assert_eq!(address(&known.owner.unwrap()), "discovery:7002");
}

#[test]
fn an_owner_whose_address_the_node_does_not_know_has_none() {
    let reply = slots(node(text("?"), 7002));
    let known = learned("redis://discovery:6379", reply, 9000).unwrap();
    assert!(known.owner.is_none());
    assert_eq!(known.nodes.len(), 2);
}

#[rstest]
#[case::no_slots_at_all(Value::Array(vec![]))]
#[case::only_other_slots(Value::Array(vec![Value::Array(vec![
    Value::Int(0),
    Value::Int(100),
    node(text("10.0.0.1"), 7000),
])]))]
#[case::no_primary(Value::Array(vec![Value::Array(vec![Value::Int(0), Value::Int(16383)])]))]
fn a_reply_that_names_no_primary_for_the_slot(#[case] reply: Value) {
    let error = learned("redis://discovery:6379", reply, 101).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::ClusterConnectionNotFound);
}

fn one_range(first: Value, last: Value, primary: Value) -> Value {
    Value::Array(vec![Value::Array(vec![first, last, primary])])
}

#[rstest]
#[case::not_a_list(Value::Int(1))]
#[case::no_slots(Value::Array(vec![Value::Array(vec![Value::Int(0)])]))]
#[case::first_not_a_number(one_range(text("x"), Value::Int(9), node(text("10.0.0.1"), 7000)))]
#[case::last_not_a_number(one_range(Value::Int(0), text("x"), node(text("10.0.0.1"), 7000)))]
#[case::node_not_a_list(one_range(Value::Int(0), Value::Int(9), Value::Int(1)))]
#[case::node_with_no_port(one_range(
    Value::Int(0),
    Value::Int(9),
    Value::Array(vec![text("10.0.0.1")]),
))]
#[case::host_not_text(one_range(
    Value::Int(0),
    Value::Int(9),
    node(Value::Array(vec![Value::Int(1)]), 7000),
))]
#[case::port_not_a_number(one_range(
    Value::Int(0),
    Value::Int(9),
    Value::Array(vec![text("10.0.0.1"), text("x")]),
))]
fn a_reply_of_another_shape(#[case] reply: Value) {
    assert!(learned("redis://discovery:6379", reply, 5).is_err());
}

#[test]
fn the_owner_keeps_the_urls_credentials() {
    let reply = slots(node(text("10.0.0.3"), 7002));
    let known = learned("redis://user:secret@discovery:6379", reply, 9000).unwrap();
    let owner = known.owner.unwrap();
    let settings = owner.get_connection_info().redis_settings();
    assert_eq!(settings.username(), Some("user"));
    assert_eq!(settings.password(), Some("secret"));
}

#[cfg(feature = "tls")]
#[test]
fn the_owner_keeps_the_urls_tls() {
    let reply = slots(node(text("10.0.0.3"), 7002));
    let known = learned("rediss://discovery:6379/#insecure", reply, 9000).unwrap();
    let expected = redis::ConnectionAddr::TcpTls {
        host: "10.0.0.3".to_owned(),
        port: 7002,
        insecure: true,
        tls_params: None,
    };
    assert_eq!(known.owner.unwrap().get_connection_info().addr(), &expected);
}

/// A backend on the suite's cluster for a `user` that has every command but
/// the ones that `rules` take away.
async fn restricted(user: &str, rules: &[&str]) -> Option<Backend> {
    let url = cluster_url()?;
    for mut node in nodes(&url).await {
        redis::cmd("ACL")
            .arg(&["SETUSER", user, "on", ">pw", "~*", "&*", "+@all"])
            .arg(rules)
            .query_async::<()>(&mut node)
            .await
            .unwrap();
    }
    let url = url.replacen("://", &format!("://{user}:pw@"), 1);
    Some(Backend::open(&url, None, Settings::default()).unwrap())
}

/// redis-rs's command connections need `CLUSTER SLOTS` too, so it is the
/// one `CLUSTER` command that a docket's user must have.
#[tokio::test]
async fn a_user_without_cluster_keyslot_can_subscribe() {
    let rules = ["-cluster", "+cluster|slots"];
    let Some(backend) = restricted("docket-test-slots-only", &rules).await else {
        return;
    };

    backend.subscribe(channel()).await.unwrap();
    let topology = topology(&backend);
    assert!(topology.route("channel", None).await.owner.is_some());
}

#[tokio::test]
async fn a_user_without_ping_can_connect() {
    let Some(backend) = restricted("docket-test-no-ping", &["-ping"]).await else {
        return;
    };

    backend.connect().await.unwrap();
}

fn channel() -> Topics {
    Topics::Channels(vec!["channel".to_owned()])
}

fn topology(backend: &Backend) -> &super::Topology {
    let crate::connection::Kind::Cluster { topology, .. } = &backend.kind else {
        panic!("the backend is not a cluster");
    };
    topology
}

/// The topology of the suite's cluster after two reads, and `age` later.
async fn read_twice(url: &str, age: Duration) -> super::Topology {
    let url = url.replacen("redis+cluster://", "redis://", 1);
    let topology = super::Topology::new(Client::open(url).unwrap(), Duration::from_secs(30));
    topology.route("channel", None).await;
    topology.expire(1);
    topology.route("channel", None).await;
    tokio::time::sleep(age).await;
    topology
}

/// The first of two subscriptions that broke together has read the topology
/// already, or it broke long before the second.
#[rstest]
#[case::broke_together(Duration::ZERO, 2)]
#[case::broke_later(Duration::from_millis(1100), 3)]
#[tokio::test]
async fn a_broken_subscription_shares_only_a_recent_read(
    #[case] age: Duration,
    #[case] expected: u64,
) {
    let Some(url) = cluster_url() else { return };
    let topology = read_twice(&url, age).await;

    topology.expire(1);

    assert_eq!(topology.route("channel", None).await.reads, expected);
}

/// A connection stops working when the runtime that opened it ends.
#[test]
fn a_backend_subscribes_from_a_second_runtime_after_the_first_ends() {
    let Some(url) = cluster_url() else { return };
    let backend = Backend::open(&url, None, Settings::default()).unwrap();
    let subscribe = || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(backend.subscribe(channel())).map(drop)
    };

    subscribe().unwrap();
    topology(&backend).expire(1);

    subscribe().unwrap();
}

/// A server that accepts connections and never answers takes the whole
/// timeout of a read, and the read counts as finished.
#[tokio::test]
async fn a_read_that_runs_out_of_time_finds_no_owner() {
    let silent = crate::connection::tests::silent().await;
    let client = Client::open(format!("redis://{silent}")).unwrap();
    let topology = super::Topology::new(client, Duration::from_millis(300));
    let route = topology.route("channel", None).await;
    assert!(route.owner.is_none());
    assert_eq!(route.reads, 1);
}

/// A `CLUSTER SLOTS` reply in which the node at this port has the ID `id`
/// and the slots up to `last`.
fn owned_by(id: &str, port: i64, last: i64) -> Value {
    let owner = Value::Array(vec![text("10.0.0.1"), Value::Int(port), text(id)]);
    Value::Array(vec![Value::Array(vec![
        Value::Int(0),
        Value::Int(last),
        owner,
    ])])
}

/// "06S" is in slot 0.  The URL's address answers no read, so only a reply
/// that came back with a command can name an owner.
#[rstest]
#[case::another_owner(owned_by("new", 7001, 16383), true, Some("10.0.0.1:7001"))]
#[case::another_owner_in_a_partial_reply(owned_by("new", 7001, 99), true, Some("10.0.0.1:7001"))]
#[case::the_same_owner(owned_by("old", 7001, 16383), false, None)]
#[case::an_owner_with_no_id(one_range(
    Value::Int(0),
    Value::Int(16383),
    Value::Array(vec![text("10.0.0.1"), Value::Int(7001)]),
), false, None)]
#[case::no_owner(Value::Array(vec![]), false, None)]
#[case::an_error(Value::Nil, false, None)]
#[tokio::test]
async fn the_next_subscription_opens_on_the_owner_that_the_reply_names(
    #[case] reply: Value,
    #[case] moved: bool,
    #[case] expected: Option<&str>,
) {
    let silent = crate::connection::tests::silent().await;
    let client = Client::open(format!("redis://{silent}")).unwrap();
    let topology = super::Topology::new(client, Duration::from_millis(300));

    assert_eq!(topology.moved("06S", Some("old"), reply).is_some(), moved);

    let owner = topology.route("06S", None).await.owner;
    assert_eq!(owner.as_ref().map(address).as_deref(), expected);
}

/// A topology whose "06S", in slot 0, was just confirmed to belong to "old".
fn confirmed() -> super::Topology {
    let client = Client::open("redis://discovery:6379").unwrap();
    let topology = super::Topology::new(client, Duration::from_secs(30));
    assert!(
        topology
            .moved("06S", Some("old"), owned_by("old", 7001, 16383))
            .is_none()
    );
    topology
}

#[rstest]
#[case::soon_after("06S", "old", Duration::ZERO, true)]
#[case::later("06S", "old", Duration::from_millis(1100), false)]
#[case::of_another_owner("06S", "new", Duration::ZERO, false)]
#[case::of_another_slot("channel", "old", Duration::ZERO, false)]
#[tokio::test]
async fn a_check_of_the_owner_counts_for_a_subscription(
    #[case] key: &str,
    #[case] owner_id: &str,
    #[case] age: Duration,
    #[case] expected: bool,
) {
    let topology = confirmed();
    tokio::time::sleep(age).await;
    assert_eq!(topology.confirmed(key, owner_id), expected);
}

/// The read follows a lost connection, and its reply can name an old owner.
#[test]
fn a_check_of_the_owner_does_not_outlast_the_next_read() {
    let topology = confirmed();
    topology.state().finish(None);
    assert!(!topology.confirmed("06S", "old"));
}
