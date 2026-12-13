use rstest::rstest;

use super::Cron;
use crate::{TimeZone, Timestamp};

#[rstest]
#[case::weekday_morning("0 9 * * 1-5", "2026-10-05T09:00:00Z")]
#[case::midnight("@midnight", "2026-10-06T00:00:00Z")]
#[case::hourly("@hourly", "2026-10-05T08:00:00Z")]
fn finds_the_next_match(#[case] expression: &str, #[case] expected: &str) {
    let now = "2026-10-05T07:30:00Z".parse::<Timestamp>().unwrap();
    assert_eq!(
        Cron::new(expression).unwrap().next_after(now).unwrap(),
        expected.parse::<Timestamp>().unwrap()
    );
}

#[test]
fn reads_the_schedule_in_its_time_zone() {
    let now = "2026-10-05T07:30:00Z".parse::<Timestamp>().unwrap();
    let cron = Cron::new("0 9 * * *")
        .unwrap()
        .timezone(TimeZone::get("America/Los_Angeles").unwrap());
    // 9:00 in Los Angeles is 16:00 UTC during daylight saving time.
    assert_eq!(
        cron.next_after(now).unwrap().to_string(),
        "2026-10-05T16:00:00Z"
    );
}

#[test]
fn rejects_an_expression_that_is_not_cron() {
    let error = Cron::new("every tuesday").unwrap_err().to_string();
    assert!(
        error.starts_with("every tuesday is not a cron expression"),
        "{error}"
    );
}

#[test]
fn a_manual_cron_keeps_its_schedule() {
    let now = "2026-10-05T07:30:00Z".parse::<Timestamp>().unwrap();
    let cron = Cron::new("@hourly").unwrap().manual();
    assert_eq!(
        cron.next_after(now).unwrap().to_string(),
        "2026-10-05T08:00:00Z"
    );
}

/// The expressions pydocket's `Cron` accepts and refuses, each with the first
/// match after one instant.  pydocket's tests read the same table.
#[test]
fn reads_every_expression_the_way_pydocket_does() {
    let table: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../conformance/cron-expressions.json"
    ))
    .unwrap();
    let after: Timestamp = table["after"].as_str().unwrap().parse().unwrap();
    let mut differences = Vec::new();
    for row in table["expressions"].as_array().unwrap() {
        let expression = row["expression"].as_str().unwrap();
        // An expression pydocket refuses has no next match: Cron::new fails.
        let expected = row["next"]
            .as_str()
            .map(|next| Some(next.parse::<Timestamp>().unwrap()));
        let next = Cron::new(expression)
            .ok()
            .map(|cron| cron.next_after(after));
        if next != expected {
            differences.push(format!("{expression}: expected {expected:?}, got {next:?}"));
        }
    }
    assert!(differences.is_empty(), "{differences:#?}");
}

/// pydocket's tests read the same table of matches around the hours that a
/// clock change skips or repeats.
#[test]
fn follows_clock_changes_the_way_pydocket_does() {
    let table: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../conformance/cron-expressions.json"
    ))
    .unwrap();
    let mut differences = Vec::new();
    for row in table["clock_changes"].as_array().unwrap() {
        let expression = row["expression"].as_str().unwrap();
        let timezone = TimeZone::get(row["timezone"].as_str().unwrap()).unwrap();
        let after: Timestamp = row["after"].as_str().unwrap().parse().unwrap();
        let expected: Vec<&str> = row["matches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|time| time.as_str().unwrap())
            .collect();
        let cron = Cron::new(expression).unwrap().timezone(timezone);
        let matches: Vec<String> =
            std::iter::successors(cron.next_after(after), |time| cron.next_after(*time))
                .take(expected.len())
                .map(|time| time.to_string())
                .collect();
        if matches != expected {
            differences.push(format!(
                "{expression} after {after}: expected {expected:?}, got {matches:?}"
            ));
        }
    }
    assert!(differences.is_empty(), "{differences:#?}");
}

#[test]
fn stops_searching_when_every_match_is_skipped() {
    // New York skips 02:30 every second Sunday in March.
    let cron = Cron::new("0 30 2 * MAR SUN#2")
        .unwrap()
        .timezone(TimeZone::get("America/New_York").unwrap());
    let now = "2026-01-01T00:00:00Z".parse().unwrap();
    assert_eq!(cron.next_after(now), None);
}
