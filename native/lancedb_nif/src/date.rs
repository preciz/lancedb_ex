//! Calendar dates use Arrow's epoch units, restricted to ISO years 0001–9999.
use crate::error::Failure;
use arrow_schema::{DataType, TimeUnit};
use serde_json::Value;

pub(crate) fn from_str(text: &str, data_type: &DataType) -> Result<i64, Failure> {
    let scale = date_scale(data_type);
    if text.len() != 10 || text.as_bytes()[4] != b'-' || text.as_bytes()[7] != b'-' {
        return Err("Dates must be YYYY-MM-DD strings or epoch integers".into());
    }
    let seconds = crate::timestamp::from_str(&format!("{text}T00:00:00"), &TimeUnit::Second, None)?;
    let ticks = seconds / 86_400 * scale;
    validate(ticks, scale)?;
    Ok(ticks)
}

pub(crate) fn from_i64(ticks: i64, data_type: &DataType) -> Result<i64, Failure> {
    let scale = date_scale(data_type);
    validate(ticks, scale)?;
    Ok(ticks)
}

pub(crate) fn value(value: &Value, data_type: &DataType) -> Result<i64, Failure> {
    if let Some(text) = value.as_str() {
        from_str(text, data_type)
    } else if let Some(ticks) = value.as_i64() {
        from_i64(ticks, data_type)
    } else {
        Err("Dates must be YYYY-MM-DD strings or epoch integers".into())
    }
}

fn date_scale(data_type: &DataType) -> i64 {
    if data_type == &DataType::Date64 {
        86_400_000
    } else {
        1
    }
}

pub(crate) fn validate(ticks: i64, scale: i64) -> Result<(), Failure> {
    if ticks % scale != 0 || !(-719_162 * scale..=2_932_896 * scale).contains(&ticks) {
        return Err(
            "Dates must be whole days in years 0001–9999; date64 uses midnight epoch milliseconds"
                .into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_validate_calendar_range_and_midnight() {
        for (text, days) in [
            ("0001-01-01", -719_162),
            ("1969-12-31", -1),
            ("9999-12-31", 2_932_896),
        ] {
            assert_eq!(from_str(text, &DataType::Date32).unwrap(), days);
            assert_eq!(
                from_str(text, &DataType::Date64).unwrap(),
                days * 86_400_000
            );
            assert_eq!(from_i64(days, &DataType::Date32).unwrap(), days);
            assert_eq!(
                from_i64(days * 86_400_000, &DataType::Date64).unwrap(),
                days * 86_400_000
            );
        }
        for bad in ["2023-02-29", "2024-01-01T00:00:00"] {
            assert!(from_str(bad, &DataType::Date32).is_err(), "{bad}");
        }
        for bad in [-719_163, 2_932_897] {
            assert!(from_i64(bad, &DataType::Date32).is_err(), "{bad}");
        }
        assert!(from_i64(1, &DataType::Date64).is_err());
        assert!(from_i64(-1, &DataType::Date64).is_err());
    }
}
