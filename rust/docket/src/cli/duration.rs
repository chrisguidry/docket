use std::time::Duration;

/// Reads a duration the way pydocket's CLI does: a number of seconds, or a
/// number with `ms`, `s`, `m`, or `h`, or `mm:ss`, or `hh:mm:ss`.
pub fn parse_duration(text: &str) -> std::result::Result<Duration, String> {
    let invalid = || format!("{text} is not a duration, such as 30, 250ms, 5s, 2m, 1h, or 01:30");
    let number = |digits: &str| digits.parse::<u64>().map_err(|_| invalid());
    if text.contains(':') {
        let parts = text
            .split(':')
            .map(number)
            .collect::<std::result::Result<Vec<u64>, _>>()?;
        return match parts[..] {
            [minutes, seconds] => Ok(Duration::from_secs(minutes * 60 + seconds)),
            [hours, minutes, seconds] => {
                Ok(Duration::from_secs(hours * 3600 + minutes * 60 + seconds))
            }
            _ => Err(invalid()),
        };
    }
    if let Some(millis) = text.strip_suffix("ms") {
        return Ok(Duration::from_millis(number(millis)?));
    }
    let (digits, unit) = match text.char_indices().last() {
        Some((index, unit @ ('s' | 'm' | 'h'))) => (&text[..index], unit),
        _ => (text, 's'),
    };
    let amount = number(digits)?;
    Ok(match unit {
        'm' => Duration::from_secs(amount * 60),
        'h' => Duration::from_secs(amount * 3600),
        _ => Duration::from_secs(amount),
    })
}
