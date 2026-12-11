use rstest::rstest;

/// The error a server answers with, as redis-rs reads it.
fn answered(reply: &str) -> redis::RedisError {
    let value = redis::parse_redis_value(format!("-{reply}\r\n").as_bytes()).unwrap();
    value.extract_error().unwrap_err()
}

/// A server without HELLO repeats its arguments in the error, and those of
/// `HELLO 3 AUTH` are the credentials.
#[rstest]
#[case::redis_7_and_later(
    "ERR unknown command 'HELLO', with args beginning with: '3' 'AUTH' 'bob' 'hunter2' ",
    "ResponseError: unknown command 'HELLO'"
)]
#[case::redis_6(
    "ERR unknown command `HELLO`, with args beginning with: `3`, `AUTH`, `bob`, `hunter2`, ",
    "ResponseError: unknown command `HELLO`"
)]
#[case::a_refused_password(
    "WRONGPASS invalid username-password pair or user is disabled.",
    "\"WRONGPASS\": invalid username-password pair or user is disabled."
)]
fn an_error_loses_the_arguments_redis_repeats(#[case] reply: &str, #[case] shown: &str) {
    let original = answered(reply);

    let error = super::without_repeated_arguments(original.clone());

    assert_eq!(error.to_string(), shown);
    assert_eq!(
        (error.kind(), error.code()),
        (original.kind(), original.code())
    );
}

#[test]
fn an_error_without_a_reply_stays_as_it_is() {
    let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);

    let error = super::without_repeated_arguments(refused.into());

    assert!(error.is_io_error(), "{error}");
}

/// redis-rs's cluster client wraps the error of the last node it could not
/// reach in an `Io` error, "Failed to create initial connections", with that
/// error's text as the detail.  A server without HELLO makes that text repeat
/// the credentials.
#[test]
fn a_cluster_connect_error_keeps_its_kind() {
    let refused = answered(
        "ERR unknown command 'HELLO', with args beginning with: '3' 'AUTH' 'bob' 'hunter2' ",
    );
    let original = redis::RedisError::from((
        redis::ErrorKind::Io,
        "Failed to create initial connections",
        refused.to_string(),
    ));

    let error = super::without_repeated_arguments(original.clone());

    assert!(!error.to_string().contains("hunter2"), "{error}");
    assert_eq!(
        (error.kind(), error.code(), error.is_io_error()),
        (original.kind(), original.code(), original.is_io_error()),
        "{error}"
    );
}

#[test]
fn a_wrapped_error_keeps_its_description() {
    let refused = answered(
        "ERR unknown command 'HELLO', with args beginning with: '3' 'AUTH' 'bob' 'hunter2' ",
    );
    let wrapped = redis::RedisError::from((
        redis::ErrorKind::Io,
        "Failed to create initial connections",
        refused.to_string(),
    ));

    let error = super::without_repeated_arguments(wrapped);

    assert_eq!(
        error.to_string(),
        "Failed to create initial connections - Io: ResponseError: unknown command 'HELLO'"
    );
}
