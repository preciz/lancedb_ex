//! Direct BEAM term -> Arrow RecordBatch decoding (typed and inferred).
mod beam;
mod extension;
mod infer;
mod nested;
mod primitive;
mod temporal;
mod vector;

use crate::error::Failure;
use arrow_array::{types::*, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, SchemaRef};
use rustler::{types::map::MapIterator, Term};
use std::collections::HashMap;

pub(crate) use infer::infer_rows;
pub(crate) use vector::decode_packed_elements;

// Bound recursion on dirty CPU scheduler stacks, including schema-invalid inputs.
const MAX_TERM_DEPTH: usize = 64;

/// Decodes a BEAM list of row maps directly into an Arrow RecordBatch matching `schema`.
pub(crate) fn decode_rows(rows: Term<'_>, schema: SchemaRef) -> Result<RecordBatch, Failure> {
    let list = beam::proper_list(rows, "Rows must be a list")?;
    decode_row_slice(&list, schema)
}

/// Decodes a single BEAM term directly into a 1-element Arrow array matching `field`.
pub(crate) fn decode_single_value(term: Term<'_>, field: &Field) -> Result<ArrayRef, Failure> {
    build_array(field, &[term], None, 1)
}

/// Decodes a columnar BEAM map (`%{column => [values]}`) directly into an Arrow RecordBatch.
/// Vector columns accept either a list of vectors (lists or `{:binary, bytes}`) or a single
/// flat `{:binary, contiguous_bytes}` tuple containing `num_rows * dim` packed elements.
pub(crate) fn decode_columns(columns: Term<'_>, schema: SchemaRef) -> Result<RecordBatch, Failure> {
    if !columns.is_map() {
        return Err("Columns must be a plain map".into());
    }
    let iter = MapIterator::new(columns).ok_or("Columns must be a plain map")?;
    let num_cols = schema.fields().len();
    let col_index: HashMap<&str, usize> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().as_str(), i))
        .collect();
    let mut raw_cols: Vec<Option<Term<'_>>> = vec![None; num_cols];
    let mut count = 0usize;
    for (key, val) in iter {
        if beam::is_struct_key(key) {
            return Err("Columns must be a plain map, not a struct".into());
        }
        count += 1;
        let key_str = beam::map_key_string(key)?;
        let Some(&idx) = col_index.get(key_str.as_str()) else {
            return Err("Columns map must contain every table column and no extra fields".into());
        };
        if raw_cols[idx].replace(val).is_some() {
            return Err("Duplicate column keys".into());
        }
    }
    if count != num_cols {
        return Err("Columns map must contain every table column and no extra fields".into());
    }

    enum ColumnInput<'a> {
        List(Vec<Term<'a>>),
        FlatVector { bytes: &'a [u8], num_rows: usize },
    }

    let mut inputs = Vec::with_capacity(num_cols);
    let mut expected_rows: Option<usize> = None;

    for (col_idx, term_opt) in raw_cols.into_iter().enumerate() {
        let field = schema.field(col_idx);
        let term = term_opt.ok_or_else(|| format!("Missing column '{}'", field.name()))?;
        let input = if let Some(bytes) = vector::try_flat_packed_vector(field, term)? {
            let stride = vector::vector_row_bytes(field.data_type())
                .ok_or("Flat packed binaries are only supported for primitive vector columns")?;
            if !bytes.len().is_multiple_of(stride) {
                return Err(format!(
                    "Column '{}': flat packed vector byte length {} is not a multiple of row stride {stride}",
                    field.name(),
                    bytes.len()
                )
                .into());
            }
            ColumnInput::FlatVector {
                bytes,
                num_rows: bytes.len() / stride,
            }
        } else {
            let list = beam::proper_list(term, "Column values must be a proper list")?;
            ColumnInput::List(list)
        };
        let len = match &input {
            ColumnInput::List(list) => list.len(),
            ColumnInput::FlatVector { num_rows, .. } => *num_rows,
        };
        if let Some(prev) = expected_rows {
            if len != prev {
                return Err(
                    format!("Column '{}' has {len} rows, expected {prev}", field.name()).into(),
                );
            }
        } else {
            expected_rows = Some(len);
        }
        inputs.push(input);
    }

    if expected_rows.unwrap_or(0) == 0 {
        return Ok(RecordBatch::new_empty(schema));
    }

    let arrays = schema
        .fields()
        .iter()
        .zip(inputs)
        .map(|(field, input)| {
            match input {
                ColumnInput::List(terms) => build_array(field, &terms, None, 2),
                ColumnInput::FlatVector { bytes, .. } => {
                    vector::build_flat_packed_vector(field, bytes)
                }
            }
            .map_err(|e| {
                let message = format!("Column '{}': {e}", field.name());
                Failure::from_error(e).context(message)
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    RecordBatch::try_new(schema, arrays).map_err(Failure::from_error)
}

fn decode_row_slice(rows: &[Term<'_>], schema: SchemaRef) -> Result<RecordBatch, Failure> {
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    let num_rows = rows.len();
    let num_cols = schema.fields().len();
    let col_index: HashMap<&str, usize> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().as_str(), i))
        .collect();

    let mut columns: Vec<Vec<Term<'_>>> = (0..num_cols)
        .map(|_| Vec::with_capacity(num_rows))
        .collect();
    let mut scratch: Vec<Option<Term<'_>>> = vec![None; num_cols];

    for (row_idx, &row) in rows.iter().enumerate() {
        if !row.is_map() {
            return Err("Records must be maps".into());
        }
        let iter = MapIterator::new(row).ok_or("Records must be maps")?;
        let mut count = 0usize;
        scratch.fill(None);
        for (key, val) in iter {
            if beam::is_struct_key(key) {
                return Err("Records must be plain maps, not structs".into());
            }
            count += 1;
            let key_str = beam::map_key_string(key)?;
            let Some(&idx) = col_index.get(key_str.as_str()) else {
                return Err(format!(
                    "Row {row_idx} must contain every table column and no extra fields"
                )
                .into());
            };
            if scratch[idx].replace(val).is_some() {
                return Err("Duplicate row keys".into());
            }
        }
        if count != num_cols {
            return Err(format!(
                "Row {row_idx} must contain every table column and no extra fields"
            )
            .into());
        }
        for (col_idx, cell) in scratch.iter_mut().enumerate() {
            let val = cell
                .take()
                .ok_or_else(|| format!("Missing column '{}'", schema.field(col_idx).name()))?;
            columns[col_idx].push(val);
        }
    }

    let arrays = schema
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, terms)| {
            build_array(field, &terms, None, 2).map_err(|e| {
                let message = format!("Column '{}': {e}", field.name());
                Failure::from_error(e).context(message)
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    RecordBatch::try_new(schema, arrays).map_err(Failure::from_error)
}

fn build_array(
    field: &Field,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    depth: usize,
) -> Result<ArrayRef, Failure> {
    if depth > MAX_TERM_DEPTH {
        return Err("Record nesting exceeds the maximum depth of 64".into());
    }
    let nullable = field.is_nullable();
    if crate::json_value::is_json(field) {
        return extension::build_json(field, terms, active, depth);
    }
    if crate::blob::schema::is_input(field) {
        return extension::build_blob(field, terms, active, depth);
    }
    match field.data_type() {
        DataType::Dictionary(_, value_type) => {
            // A required dictionary rejects keys referring to null values.
            let inner_field = Field::new("value", value_type.as_ref().clone(), nullable);
            let inner = build_array(&inner_field, terms, active, depth)?;
            arrow_cast::cast_with_options(
                &inner,
                field.data_type(),
                &arrow_cast::CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )
            .map_err(Failure::from_error)
        }
        DataType::Boolean => primitive::build_bool(terms, active, nullable),
        DataType::Int8 => primitive::build_signed::<Int8Type>(terms, active, nullable, |v| {
            i8::try_from(v).map_err(|_| "Integer out of int8 range".into())
        }),
        DataType::Int16 => primitive::build_signed::<Int16Type>(terms, active, nullable, |v| {
            i16::try_from(v).map_err(|_| "Integer out of int16 range".into())
        }),
        DataType::Int32 => primitive::build_signed::<Int32Type>(terms, active, nullable, |v| {
            i32::try_from(v).map_err(|_| "Integer out of int32 range".into())
        }),
        DataType::Int64 => primitive::build_signed::<Int64Type>(terms, active, nullable, Ok),
        DataType::UInt8 => primitive::build_unsigned::<UInt8Type>(terms, active, nullable, |v| {
            u8::try_from(v).map_err(|_| "Integer out of uint8 range".into())
        }),
        DataType::UInt16 => primitive::build_unsigned::<UInt16Type>(terms, active, nullable, |v| {
            u16::try_from(v).map_err(|_| "Integer out of uint16 range".into())
        }),
        DataType::UInt32 => primitive::build_unsigned::<UInt32Type>(terms, active, nullable, |v| {
            u32::try_from(v).map_err(|_| "Integer out of uint32 range".into())
        }),
        DataType::UInt64 => primitive::build_unsigned::<UInt64Type>(terms, active, nullable, Ok),
        DataType::Float16 => primitive::build_float16(terms, active, nullable),
        DataType::Float32 => primitive::build_float32(terms, active, nullable),
        DataType::Float64 => primitive::build_float64(terms, active, nullable),
        DataType::Utf8 => primitive::build_utf8(terms, active, nullable),
        DataType::LargeUtf8 => primitive::build_large_utf8(terms, active, nullable),
        DataType::Binary => primitive::build_binary(terms, active, nullable),
        DataType::LargeBinary => primitive::build_large_binary(terms, active, nullable),
        DataType::FixedSizeBinary(width) => {
            primitive::build_fixed_size_binary(terms, active, nullable, *width)
        }
        DataType::Date32 => temporal::build_date32(terms, active, nullable),
        DataType::Date64 => temporal::build_date64(terms, active, nullable),
        DataType::Time32(unit) => temporal::build_time32(terms, active, nullable, unit),
        DataType::Time64(unit) => temporal::build_time64(terms, active, nullable, unit),
        DataType::Duration(unit) => temporal::build_duration(terms, active, nullable, unit),
        DataType::Timestamp(unit, tz) => {
            temporal::build_timestamp(terms, active, nullable, unit, tz.as_deref())
        }
        DataType::Decimal128(p, s) => primitive::build_decimal128(terms, active, nullable, *p, *s),
        DataType::Decimal256(p, s) => primitive::build_decimal256(terms, active, nullable, *p, *s),
        DataType::FixedSizeList(item, dim) => {
            vector::build_fixed_size_list(item, *dim, terms, active, nullable, depth)
        }
        DataType::List(item) => nested::build_list(item, terms, active, nullable, depth),
        DataType::LargeList(item) => nested::build_large_list(item, terms, active, nullable, depth),
        DataType::Struct(fields) => nested::build_struct(fields, terms, active, nullable, depth),
        DataType::Map(entries, keys_sorted) => {
            nested::build_map(entries, *keys_sorted, terms, active, nullable, depth)
        }
        other => Err(Failure::new(
            "unsupported",
            format!("Unsupported storage type: {other:?}"),
        )),
    }
}
