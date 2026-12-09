use redis::{Client, ConnectionAddr, ErrorKind, Value};
use rstest::rstest;

use super::{client_for, primary};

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

/// A `CLUSTER SLOTS` reply for two ranges, each with a primary and a
/// replica.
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
            node(text("10.0.0.4"), 7003),
        ]),
    ])
}

#[rstest]
#[case::first_slot_of_a_range(8192)]
#[case::last_slot_of_a_range(16383)]
fn the_primary_of_the_range_that_holds_the_slot(#[case] slot: u16) {
    let owner = primary(slots(node(text("10.0.0.3"), 7002)), slot).unwrap();
    assert_eq!(owner, (Some("10.0.0.3".to_owned()), 7002));
}

#[rstest]
#[case::null(Value::Nil)]
#[case::question_mark(text("?"))]
#[case::empty(text(""))]
fn a_primary_that_announces_no_address(#[case] host: Value) {
    let owner = primary(slots(node(host, 7002)), 9000).unwrap();
    assert_eq!(owner, (None, 7002));
}

#[test]
fn a_slot_that_no_primary_owns() {
    let reply = Value::Array(vec![Value::Array(vec![
        Value::Int(0),
        Value::Int(100),
        node(text("10.0.0.1"), 7000),
    ])]);
    let error = primary(reply, 101).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ClusterConnectionNotFound);
}

#[rstest]
#[case::not_a_list(Value::Int(1))]
#[case::start_not_a_number(Value::Array(vec![Value::Array(vec![
    text("x"),
    Value::Int(16383),
    node(text("10.0.0.1"), 7000),
])]))]
#[case::end_not_a_number(Value::Array(vec![Value::Array(vec![
    Value::Int(0),
    text("x"),
    node(text("10.0.0.1"), 7000),
])]))]
#[case::primary_not_a_list(Value::Array(vec![Value::Array(vec![
    Value::Int(0),
    Value::Int(16383),
    Value::Int(1),
])]))]
#[case::host_not_text(Value::Array(vec![Value::Array(vec![
    Value::Int(0),
    Value::Int(16383),
    node(Value::Array(vec![Value::Int(1)]), 7000),
])]))]
#[case::port_not_a_number(Value::Array(vec![Value::Array(vec![
    Value::Int(0),
    Value::Int(16383),
    Value::Array(vec![text("10.0.0.1"), text("x")]),
])]))]
fn a_reply_of_another_shape(#[case] reply: Value) {
    assert!(primary(reply, 5).is_err());
}

#[rstest]
#[case::range_with_no_primary(Value::Array(vec![Value::Array(vec![Value::Int(0), Value::Int(16383)])]))]
#[case::primary_with_no_port(Value::Array(vec![Value::Array(vec![
    Value::Int(0),
    Value::Int(16383),
    Value::Array(vec![text("10.0.0.1")]),
])]))]
fn a_reply_missing_a_field(#[case] reply: Value) {
    assert_eq!(primary(reply, 5).unwrap_err().kind(), ErrorKind::Parse);
}

#[test]
fn the_owner_keeps_the_urls_credentials_and_database() {
    let url = Client::open("redis://user:secret@discovery:6379/0").unwrap();
    let owner = client_for(&url, (Some("10.0.0.3".to_owned()), 7002)).unwrap();
    let info = owner.get_connection_info();
    assert_eq!(
        info.addr(),
        &ConnectionAddr::Tcp("10.0.0.3".to_owned(), 7002)
    );
    assert_eq!(info.redis_settings().username(), Some("user"));
    assert_eq!(info.redis_settings().password(), Some("secret"));
}

#[cfg(feature = "tls")]
#[test]
fn the_owner_keeps_the_urls_tls() {
    let url = Client::open("rediss://discovery:6379/#insecure").unwrap();
    let owner = client_for(&url, (Some("10.0.0.3".to_owned()), 7002)).unwrap();
    let ConnectionAddr::TcpTls {
        host,
        port,
        insecure,
        ..
    } = owner.get_connection_info().addr()
    else {
        panic!("the owner's address is not TLS");
    };
    assert_eq!((host.as_str(), *port, *insecure), ("10.0.0.3", 7002, true));
}

#[test]
fn an_owner_with_no_address_keeps_the_urls() {
    let url = Client::open("redis://discovery:6379/0").unwrap();
    let owner = client_for(&url, (None, 7002)).unwrap();
    assert_eq!(
        owner.get_connection_info().addr(),
        &ConnectionAddr::Tcp("discovery".to_owned(), 6379)
    );
}
