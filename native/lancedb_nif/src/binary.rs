//! Hex-encoded binary helpers for SQL literal updates and query vector decoding.
use crate::error::Failure;
use arrow_schema::DataType;
use serde_json::Value;

pub(crate) fn decode(hex: &str) -> Result<Vec<u8>, Failure> {
    if !hex.len().is_multiple_of(2) {
        return Err("Invalid binary hex encoding".into());
    }
    hex.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let high = (pair[0] as char).to_digit(16);
            let low = (pair[1] as char).to_digit(16);
            high.zip(low)
                .map(|(h, l)| (h * 16 + l) as u8)
                .ok_or_else(|| "Invalid binary hex encoding".into())
        })
        .collect()
}

pub(crate) fn normalize(value: &mut Value, data_type: &DataType) -> Result<(), Failure> {
    let Some(object) = value.as_object().filter(|object| object.len() == 1) else {
        return Ok(());
    };
    let Some(hex) = object.get("__lancedb_binary__").and_then(Value::as_str) else {
        return Ok(());
    };
    let bytes = decode(hex)?;
    *value = if matches!(
        data_type,
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_)
    ) {
        Value::String(hex.to_owned())
    } else {
        Value::String(String::from_utf8(bytes).map_err(|_| "String values must be valid UTF-8")?)
    };
    Ok(())
}
