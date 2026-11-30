//! Date, time, duration, and timestamp Arrow array builders from BEAM terms.
use super::beam::{
    check_iso_calendar, decode_microsecond_tuple, is_active, is_elixir_struct, is_nil,
    map_get_required, require_nullable,
};
use super::primitive::build_signed;
use crate::error::Failure;
use crate::term_codec as atoms;
use arrow_array::{builder::PrimitiveBuilder, types::*, ArrayRef};
use arrow_schema::{DataType, TimeUnit};
use rustler::{Binary, Term};
use std::sync::Arc;

fn decode_date_ticks(term: Term<'_>, data_type: &DataType) -> Result<i64, Failure> {
    if term.is_integer() {
        let ticks: i64 = term.decode().map_err(|_| "Date integer out of range")?;
        return crate::date::from_i64(ticks, data_type);
    }
    if term.is_binary() {
        let bin: Binary<'_> = term.decode().map_err(|_| "Expected date string")?;
        let text =
            std::str::from_utf8(bin.as_slice()).map_err(|_| "Date string must be valid UTF-8")?;
        return crate::date::from_str(text, data_type);
    }
    if is_elixir_struct(term, atoms::elixir_date()) {
        check_iso_calendar(term)?;
        let y: i64 = map_get_required(term, atoms::year())?
            .decode()
            .map_err(|_| "Invalid Date year")?;
        let m: i64 = map_get_required(term, atoms::month())?
            .decode()
            .map_err(|_| "Invalid Date month")?;
        let d: i64 = map_get_required(term, atoms::day())?
            .decode()
            .map_err(|_| "Invalid Date day")?;
        if !(1..=9999).contains(&y) || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
            return Err("Dates must be whole days in years 0001–9999".into());
        }
        let text = format!("{y:04}-{m:02}-{d:02}");
        return crate::date::from_str(&text, data_type);
    }
    Err("Dates must be Date structs, YYYY-MM-DD strings, or epoch integers".into())
}

pub(super) fn build_date32(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(0);
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else {
            let ticks = decode_date_ticks(term, &DataType::Date32)?;
            builder.append_value(i32::try_from(ticks).map_err(|_| "Date32 overflow")?);
        }
    }
    Ok(Arc::new(builder.finish()))
}

pub(super) fn build_date64(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = PrimitiveBuilder::<Date64Type>::with_capacity(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(0);
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else {
            builder.append_value(decode_date_ticks(term, &DataType::Date64)?);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn decode_time_ticks(term: Term<'_>, unit: &TimeUnit) -> Result<i64, Failure> {
    if term.is_integer() {
        let ticks: i64 = term.decode().map_err(|_| "Time integer out of range")?;
        return crate::extended_value::time_i64(ticks, unit);
    }
    if term.is_binary() {
        let bin: Binary<'_> = term.decode().map_err(|_| "Expected time string")?;
        let text =
            std::str::from_utf8(bin.as_slice()).map_err(|_| "Time string must be valid UTF-8")?;
        return crate::extended_value::time_str(text, unit);
    }
    if is_elixir_struct(term, atoms::elixir_time()) {
        check_iso_calendar(term)?;
        let h: i64 = map_get_required(term, atoms::hour())?
            .decode()
            .map_err(|_| "Invalid Time hour")?;
        let m: i64 = map_get_required(term, atoms::minute())?
            .decode()
            .map_err(|_| "Invalid Time minute")?;
        let s: i64 = map_get_required(term, atoms::second())?
            .decode()
            .map_err(|_| "Invalid Time second")?;
        let us = decode_microsecond_tuple(map_get_required(term, atoms::microsecond())?)?;
        if !(0..24).contains(&h) || !(0..60).contains(&m) || !(0..60).contains(&s) {
            return Err("Time must be within a day; leap seconds are unsupported".into());
        }
        let factor = crate::extended_value::unit_factor(unit);
        let nanos = us * 1_000;
        let step = 1_000_000_000 / factor;
        if nanos % step != 0 {
            return Err("Time would lose precision at the column unit".into());
        }
        let ticks = (h * 3600 + m * 60 + s) * factor + nanos / step;
        crate::extended_value::validate_time(ticks, factor)?;
        return Ok(ticks);
    }
    Err("Times require Time structs, ISO time strings, or integer ticks since midnight".into())
}

pub(super) fn build_time32(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    unit: &TimeUnit,
) -> Result<ArrayRef, Failure> {
    macro_rules! build {
        ($ty:ty) => {{
            let mut builder = PrimitiveBuilder::<$ty>::with_capacity(terms.len());
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    builder.append_value(0);
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    builder.append_null();
                } else {
                    let ticks = decode_time_ticks(term, unit)?;
                    builder.append_value(i32::try_from(ticks).map_err(|_| "Time32 overflow")?);
                }
            }
            Ok(Arc::new(builder.finish()))
        }};
    }
    match unit {
        TimeUnit::Second => build!(Time32SecondType),
        TimeUnit::Millisecond => build!(Time32MillisecondType),
        _ => Err("Invalid Time32 unit".into()),
    }
}

pub(super) fn build_time64(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    unit: &TimeUnit,
) -> Result<ArrayRef, Failure> {
    macro_rules! build {
        ($ty:ty) => {{
            let mut builder = PrimitiveBuilder::<$ty>::with_capacity(terms.len());
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    builder.append_value(0);
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    builder.append_null();
                } else {
                    builder.append_value(decode_time_ticks(term, unit)?);
                }
            }
            Ok(Arc::new(builder.finish()))
        }};
    }
    match unit {
        TimeUnit::Microsecond => build!(Time64MicrosecondType),
        TimeUnit::Nanosecond => build!(Time64NanosecondType),
        _ => Err("Invalid Time64 unit".into()),
    }
}

pub(super) fn build_duration(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    unit: &TimeUnit,
) -> Result<ArrayRef, Failure> {
    match unit {
        TimeUnit::Second => build_signed::<DurationSecondType>(terms, active, nullable, Ok),
        TimeUnit::Millisecond => {
            build_signed::<DurationMillisecondType>(terms, active, nullable, Ok)
        }
        TimeUnit::Microsecond => {
            build_signed::<DurationMicrosecondType>(terms, active, nullable, Ok)
        }
        TimeUnit::Nanosecond => build_signed::<DurationNanosecondType>(terms, active, nullable, Ok),
    }
}

fn decode_timestamp_ticks(
    term: Term<'_>,
    unit: &TimeUnit,
    timezone: Option<&str>,
) -> Result<i64, Failure> {
    if term.is_integer() {
        let ticks: i64 = term
            .decode()
            .map_err(|_| "Timestamp integer out of range")?;
        return crate::timestamp::from_i64(ticks, unit, timezone);
    }
    if term.is_binary() {
        let bin: Binary<'_> = term.decode().map_err(|_| "Expected timestamp string")?;
        let text = std::str::from_utf8(bin.as_slice())
            .map_err(|_| "Timestamp string must be valid UTF-8")?;
        return crate::timestamp::from_str(text, unit, timezone);
    }
    if is_elixir_struct(term, atoms::elixir_naive_datetime()) {
        if timezone.is_some() {
            return Err(
                "Timezone-bearing timestamp columns require DateTime or offset ISO strings".into(),
            );
        }
        check_iso_calendar(term)?;
        return decode_calendar_timestamp(term, unit, 0);
    }
    if is_elixir_struct(term, atoms::elixir_datetime()) {
        if timezone.is_none() {
            return Err("Timezone-free timestamp columns forbid DateTime offsets".into());
        }
        check_iso_calendar(term)?;
        let utc_off: i64 = map_get_required(term, atoms::utc_offset())?
            .decode()
            .map_err(|_| "Invalid DateTime utc_offset")?;
        let std_off: i64 = map_get_required(term, atoms::std_offset())?
            .decode()
            .map_err(|_| "Invalid DateTime std_offset")?;
        let offset = i128::from(utc_off) + i128::from(std_off);
        return decode_calendar_timestamp(term, unit, offset);
    }
    Err("Timestamp values must be DateTime/NaiveDateTime structs, ISO 8601 strings, or signed 64-bit epoch integers".into())
}

fn decode_calendar_timestamp(
    term: Term<'_>,
    unit: &TimeUnit,
    offset_seconds: i128,
) -> Result<i64, Failure> {
    let y: i64 = map_get_required(term, atoms::year())?
        .decode()
        .map_err(|_| "Invalid timestamp year")?;
    let mo: i64 = map_get_required(term, atoms::month())?
        .decode()
        .map_err(|_| "Invalid timestamp month")?;
    let d: i64 = map_get_required(term, atoms::day())?
        .decode()
        .map_err(|_| "Invalid timestamp day")?;
    let h: i64 = map_get_required(term, atoms::hour())?
        .decode()
        .map_err(|_| "Invalid timestamp hour")?;
    let mi: i64 = map_get_required(term, atoms::minute())?
        .decode()
        .map_err(|_| "Invalid timestamp minute")?;
    let s: i64 = map_get_required(term, atoms::second())?
        .decode()
        .map_err(|_| "Invalid timestamp second")?;
    let us = decode_microsecond_tuple(map_get_required(term, atoms::microsecond())?)?;
    if !(1..=9999).contains(&y)
        || !(1..=12).contains(&mo)
        || !(1..=31).contains(&d)
        || !(0..24).contains(&h)
        || !(0..60).contains(&mi)
        || !(0..60).contains(&s)
    {
        return Err("Invalid timestamp date or time".into());
    }
    let days = crate::date::from_str(&format!("{y:04}-{mo:02}-{d:02}"), &DataType::Date32)?;
    let factor = crate::extended_value::unit_factor(unit);
    let nanos = us * 1_000;
    let step = 1_000_000_000 / factor;
    if nanos % step != 0 {
        return Err("Timestamp would lose precision at the column's unit".into());
    }
    let utc_secs =
        i128::from(days) * 86_400 + i128::from(h) * 3600 + i128::from(mi) * 60 + i128::from(s)
            - offset_seconds;
    let ticks = i64::try_from(utc_secs * i128::from(factor) + i128::from(nanos / step))
        .map_err(|_| "Timestamp overflows signed 64-bit storage")?;
    crate::timestamp::validate(ticks, factor)?;
    Ok(ticks)
}

pub(super) fn build_timestamp(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    unit: &TimeUnit,
    timezone: Option<&str>,
) -> Result<ArrayRef, Failure> {
    let tz: Option<Arc<str>> = timezone.map(Into::into);
    macro_rules! build {
        ($ty:ty) => {{
            let mut builder = PrimitiveBuilder::<$ty>::with_capacity(terms.len());
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    builder.append_value(0);
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    builder.append_null();
                } else {
                    builder.append_value(decode_timestamp_ticks(term, unit, timezone)?);
                }
            }
            let array = builder.finish();
            Ok(Arc::new(match tz {
                Some(tz) => array.with_timezone(tz),
                None => array,
            }))
        }};
    }
    match unit {
        TimeUnit::Second => build!(TimestampSecondType),
        TimeUnit::Millisecond => build!(TimestampMillisecondType),
        TimeUnit::Microsecond => build!(TimestampMicrosecondType),
        TimeUnit::Nanosecond => build!(TimestampNanosecondType),
    }
}
