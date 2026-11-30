//! Schema inference from Elixir row maps.
use super::beam::{is_nil, plain_map_entries, proper_list};
use super::decode_row_slice;
use crate::error::Failure;
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use rustler::{Binary, Term};
use std::sync::Arc;

/// Infers a flat scalar/vector schema from the first row and decodes all rows directly.
pub(crate) fn infer_rows(rows: Term<'_>) -> Result<RecordBatch, Failure> {
    let list = proper_list(rows, "Rows must be a list")?;
    let first = *list.first().ok_or("Cannot create batch from empty array")?;
    let first_entries = plain_map_entries(first, "Each item in records must be a map")?;
    if first_entries.is_empty() {
        return Err("Schema must contain fields".into());
    }
    let mut fields = Vec::with_capacity(first_entries.len());
    for (name, value) in &first_entries {
        let data_type = infer_field_type(name, *value)?;
        fields.push(Field::new(name, data_type, true));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = decode_row_slice(&list, schema.clone())?;
    // Inferred creation has always required a non-null vector on every row.
    for (col_idx, field) in schema.fields().iter().enumerate() {
        if matches!(field.data_type(), DataType::FixedSizeList(_, _))
            && batch.column(col_idx).null_count() > 0
        {
            return Err(format!("Missing or invalid array for key '{}'", field.name()).into());
        }
    }
    Ok(batch)
}

fn infer_field_type(name: &str, value: Term<'_>) -> Result<DataType, Failure> {
    if is_nil(value) {
        return Err(format!("Cannot infer supported type for column '{name}'").into());
    }
    if value.is_binary() {
        let bin: Binary<'_> = value.decode().map_err(|_| "Expected binary")?;
        std::str::from_utf8(bin.as_slice())
            .map_err(|_| format!("Cannot infer supported type for column '{name}'"))?;
        return Ok(DataType::Utf8);
    }
    if value.is_atom() {
        if value.decode::<bool>().is_ok() {
            return Ok(DataType::Boolean);
        }
        return Err(format!("Cannot infer supported type for column '{name}'").into());
    }
    if value.is_integer() {
        if value.decode::<i64>().is_ok() {
            return Ok(DataType::Int64);
        }
        return Err(format!("Cannot infer supported type for column '{name}'").into());
    }
    if value.is_float() {
        let f: f64 = value.decode().map_err(|_| "Invalid float")?;
        if f.is_finite() {
            return Ok(DataType::Float64);
        }
        return Err(format!("Cannot infer supported type for column '{name}'").into());
    }
    if value.is_list() {
        let items = proper_list(value, "Expected a proper list")?;
        if !items.is_empty() {
            let dim = i32::try_from(items.len()).map_err(|_| "Vector dimension is too large")?;
            return Ok(DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dim,
            ));
        }
    }
    Err(format!("Cannot infer supported type for column '{name}'").into())
}
