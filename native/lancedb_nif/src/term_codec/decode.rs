//! Direct BEAM term -> Arrow RecordBatch decoding (typed and inferred).
use crate::batch::validation::map_keys::{canonical_keys, key_type};
use crate::error::Failure;
use arrow::buffer::OffsetBuffer;
use arrow::row::{RowConverter, SortField};
use arrow_array::{
    builder::{
        BinaryBuilder, BooleanBuilder, Decimal128Builder, Decimal256Builder,
        FixedSizeBinaryBuilder, LargeBinaryBuilder, LargeStringBuilder, NullBufferBuilder,
        PrimitiveBuilder, StringBuilder,
    },
    types::*,
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, RecordBatch,
    StructArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use rustler::{
    types::{atom::nil, list::ListIterator, map::MapIterator, tuple::get_tuple},
    Binary, Term,
};
use serde_json::Value as JsonValue;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

// Bound recursion on dirty CPU scheduler stacks, including schema-invalid inputs.
const MAX_TERM_DEPTH: usize = 64;

/// Decodes a BEAM list of row maps directly into an Arrow RecordBatch matching `schema`.
pub(crate) fn decode_rows(rows: Term<'_>, schema: SchemaRef) -> Result<RecordBatch, Failure> {
    let list = proper_list(rows, "Rows must be a list")?;
    decode_row_slice(&list, schema)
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
        if is_struct_key(key) {
            return Err("Columns must be a plain map, not a struct".into());
        }
        count += 1;
        let key_str = map_key_string(key)?;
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
        let input = if let Some(bytes) = try_flat_packed_vector(field, term)? {
            let stride = vector_row_bytes(field.data_type())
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
            let list = proper_list(term, "Column values must be a proper list")?;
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
                ColumnInput::FlatVector { bytes, num_rows } => {
                    build_flat_packed_vector(field, bytes, num_rows)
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

fn vector_row_bytes(data_type: &DataType) -> Option<usize> {
    let DataType::FixedSizeList(item, dim) = data_type else {
        return None;
    };
    let elem = match item.data_type() {
        DataType::UInt8 => 1,
        DataType::Float16 => 2,
        DataType::Float32 => 4,
        DataType::Float64 => 8,
        _ => return None,
    };
    (*dim > 0)
        .then(|| usize::try_from(*dim).ok()?.checked_mul(elem))
        .flatten()
}

fn try_flat_packed_vector<'a>(field: &Field, term: Term<'a>) -> Result<Option<&'a [u8]>, Failure> {
    if !term.is_tuple() {
        return Ok(None);
    }
    if vector_row_bytes(field.data_type()).is_none() {
        return Err("Column values must be a proper list".into());
    }
    decode_packed_vector(term)
}

fn build_flat_packed_vector(
    field: &Field,
    bytes: &[u8],
    num_rows: usize,
) -> Result<ArrayRef, Failure> {
    let DataType::FixedSizeList(item, dim) = field.data_type() else {
        return Err("Expected vector column".into());
    };
    let total = num_rows * (*dim as usize);
    let values: ArrayRef = match item.data_type() {
        DataType::Float32 => {
            let mut vals = PrimitiveBuilder::<Float32Type>::with_capacity(total);
            for &chunk in bytes.as_chunks::<4>().0 {
                let v = f32::from_ne_bytes(chunk);
                if !v.is_finite() {
                    return Err("Vector elements must be finite floats".into());
                }
                vals.append_value(v);
            }
            Arc::new(vals.finish())
        }
        DataType::Float64 => {
            let mut vals = PrimitiveBuilder::<Float64Type>::with_capacity(total);
            for &chunk in bytes.as_chunks::<8>().0 {
                let v = f64::from_ne_bytes(chunk);
                if !v.is_finite() {
                    return Err("Vector elements must be finite floats".into());
                }
                vals.append_value(v);
            }
            Arc::new(vals.finish())
        }
        DataType::Float16 => {
            let mut vals = PrimitiveBuilder::<Float16Type>::with_capacity(total);
            for &chunk in bytes.as_chunks::<2>().0 {
                let v = <Float16Type as ArrowPrimitiveType>::Native::from_ne_bytes(chunk);
                if !v.is_finite() {
                    return Err("Vector elements must be finite floats".into());
                }
                vals.append_value(v);
            }
            Arc::new(vals.finish())
        }
        DataType::UInt8 => {
            let mut vals = PrimitiveBuilder::<UInt8Type>::with_capacity(total);
            vals.append_slice(bytes);
            Arc::new(vals.finish())
        }
        _ => return Err("Unsupported flat packed vector element type".into()),
    };
    Ok(Arc::new(FixedSizeListArray::new(
        item.clone(),
        *dim,
        values,
        None,
    )))
}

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
            if is_struct_key(key) {
                return Err("Records must be plain maps, not structs".into());
            }
            count += 1;
            let key_str = map_key_string(key)?;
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
        return build_json(field, terms, active, depth);
    }
    if crate::blob::schema::is_input(field) {
        return build_blob(field, terms, active, depth);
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
        DataType::Boolean => build_bool(terms, active, nullable),
        DataType::Int8 => build_signed::<Int8Type>(terms, active, nullable, |v| {
            i8::try_from(v).map_err(|_| "Integer out of int8 range".into())
        }),
        DataType::Int16 => build_signed::<Int16Type>(terms, active, nullable, |v| {
            i16::try_from(v).map_err(|_| "Integer out of int16 range".into())
        }),
        DataType::Int32 => build_signed::<Int32Type>(terms, active, nullable, |v| {
            i32::try_from(v).map_err(|_| "Integer out of int32 range".into())
        }),
        DataType::Int64 => build_signed::<Int64Type>(terms, active, nullable, Ok),
        DataType::UInt8 => build_unsigned::<UInt8Type>(terms, active, nullable, |v| {
            u8::try_from(v).map_err(|_| "Integer out of uint8 range".into())
        }),
        DataType::UInt16 => build_unsigned::<UInt16Type>(terms, active, nullable, |v| {
            u16::try_from(v).map_err(|_| "Integer out of uint16 range".into())
        }),
        DataType::UInt32 => build_unsigned::<UInt32Type>(terms, active, nullable, |v| {
            u32::try_from(v).map_err(|_| "Integer out of uint32 range".into())
        }),
        DataType::UInt64 => build_unsigned::<UInt64Type>(terms, active, nullable, Ok),
        DataType::Float16 => build_float16(terms, active, nullable),
        DataType::Float32 => build_float32(terms, active, nullable),
        DataType::Float64 => build_float64(terms, active, nullable),
        DataType::Utf8 => build_utf8(terms, active, nullable),
        DataType::LargeUtf8 => build_large_utf8(terms, active, nullable),
        DataType::Binary => build_binary(terms, active, nullable),
        DataType::LargeBinary => build_large_binary(terms, active, nullable),
        DataType::FixedSizeBinary(width) => {
            build_fixed_size_binary(terms, active, nullable, *width)
        }
        DataType::Date32 => build_date32(terms, active, nullable),
        DataType::Date64 => build_date64(terms, active, nullable),
        DataType::Time32(unit) => build_time32(terms, active, nullable, unit),
        DataType::Time64(unit) => build_time64(terms, active, nullable, unit),
        DataType::Duration(unit) => build_duration(terms, active, nullable, unit),
        DataType::Timestamp(unit, tz) => {
            build_timestamp(terms, active, nullable, unit, tz.as_deref())
        }
        DataType::Decimal128(p, s) => build_decimal128(terms, active, nullable, *p, *s),
        DataType::Decimal256(p, s) => build_decimal256(terms, active, nullable, *p, *s),
        DataType::FixedSizeList(item, dim) => {
            build_fixed_size_list(item, *dim, terms, active, nullable, depth)
        }
        DataType::List(item) => build_list(item, terms, active, nullable, depth),
        DataType::LargeList(item) => build_large_list(item, terms, active, nullable, depth),
        DataType::Struct(fields) => build_struct(fields, terms, active, nullable, depth),
        DataType::Map(entries, keys_sorted) => {
            build_map(entries, *keys_sorted, terms, active, nullable, depth)
        }
        other => Err(Failure::new(
            "unsupported",
            format!("Unsupported storage type: {other:?}"),
        )),
    }
}

#[inline]
fn is_active(active: Option<&[bool]>, row: usize) -> bool {
    active.is_none_or(|mask| mask[row])
}

#[inline]
fn is_nil(term: Term<'_>) -> bool {
    term.is_atom() && nil() == term
}

fn require_nullable(nullable: bool, row: usize) -> Result<(), Failure> {
    if nullable {
        Ok(())
    } else {
        Err(format!("Row {row}: Required values cannot be null").into())
    }
}

fn build_bool(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = BooleanBuilder::with_capacity(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(false);
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_atom() {
            let v: bool = term.decode().map_err(|_| "Expected boolean")?;
            builder.append_value(v);
        } else {
            return Err("Expected boolean".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_signed<T: ArrowPrimitiveType>(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    convert: impl Fn(i64) -> Result<T::Native, Failure>,
) -> Result<ArrayRef, Failure>
where
    T::Native: Default,
{
    let mut builder = PrimitiveBuilder::<T>::with_capacity(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(T::Native::default());
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_integer() {
            let v: i64 = term
                .decode()
                .map_err(|_| "Integer out of signed 64-bit range")?;
            builder.append_value(convert(v)?);
        } else {
            return Err("Expected integer".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_unsigned<T: ArrowPrimitiveType>(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    convert: impl Fn(u64) -> Result<T::Native, Failure>,
) -> Result<ArrayRef, Failure>
where
    T::Native: Default,
{
    let mut builder = PrimitiveBuilder::<T>::with_capacity(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(T::Native::default());
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_integer() {
            let v: u64 = term
                .decode()
                .map_err(|_| "Integer out of unsigned 64-bit range")?;
            builder.append_value(convert(v)?);
        } else {
            return Err("Expected non-negative integer".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn decode_number_f64(term: Term<'_>) -> Result<f64, Failure> {
    if term.is_float() {
        let v: f64 = term.decode().map_err(|_| "Expected finite float")?;
        if !v.is_finite() {
            return Err("Floating values must be finite".into());
        }
        Ok(v)
    } else if term.is_integer() {
        if let Ok(v) = term.decode::<i64>() {
            Ok(v as f64)
        } else if let Ok(v) = term.decode::<u64>() {
            Ok(v as f64)
        } else {
            Err("Numeric value out of range".into())
        }
    } else {
        Err("Expected number".into())
    }
}

fn build_float16(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = PrimitiveBuilder::<Float16Type>::with_capacity(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(<Float16Type as ArrowPrimitiveType>::Native::ZERO);
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else {
            let v = decode_number_f64(term)?;
            if v.abs() > 65504.0 {
                return Err("Float16 value out of finite range".into());
            }
            builder.append_value(<Float16Type as ArrowPrimitiveType>::Native::from_f64(v));
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_float32(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = PrimitiveBuilder::<Float32Type>::with_capacity(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(0.0);
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else {
            let v = decode_number_f64(term)?;
            if v.abs() > f32::MAX as f64 {
                return Err("Float32 value out of finite range".into());
            }
            builder.append_value(v as f32);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_float64(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = PrimitiveBuilder::<Float64Type>::with_capacity(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(0.0);
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else {
            builder.append_value(decode_number_f64(term)?);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_utf8(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = StringBuilder::with_capacity(terms.len(), terms.len() * 16);
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value("");
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_binary() {
            let bin: Binary<'_> = term.decode().map_err(|_| "Expected string")?;
            let text = std::str::from_utf8(bin.as_slice())
                .map_err(|_| "String values must be valid UTF-8")?;
            builder.append_value(text);
        } else {
            return Err("Expected UTF-8 string".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_large_utf8(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = LargeStringBuilder::with_capacity(terms.len(), terms.len() * 16);
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value("");
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_binary() {
            let bin: Binary<'_> = term.decode().map_err(|_| "Expected string")?;
            let text = std::str::from_utf8(bin.as_slice())
                .map_err(|_| "String values must be valid UTF-8")?;
            builder.append_value(text);
        } else {
            return Err("Expected UTF-8 string".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_binary(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = BinaryBuilder::with_capacity(terms.len(), terms.len() * 16);
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(b"");
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_binary() {
            let bin: Binary<'_> = term.decode().map_err(|_| "Expected binary")?;
            builder.append_value(bin.as_slice());
        } else {
            return Err("Expected binary".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_large_binary(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
) -> Result<ArrayRef, Failure> {
    let mut builder = LargeBinaryBuilder::with_capacity(terms.len(), terms.len() * 16);
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(b"");
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_binary() {
            let bin: Binary<'_> = term.decode().map_err(|_| "Expected binary")?;
            builder.append_value(bin.as_slice());
        } else {
            return Err("Expected binary".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_fixed_size_binary(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    width: i32,
) -> Result<ArrayRef, Failure> {
    let expected = usize::try_from(width)
        .ok()
        .filter(|&w| w > 0)
        .ok_or("Fixed-size binary width must be positive")?;
    let mut builder = FixedSizeBinaryBuilder::with_capacity(terms.len(), width);
    let zeros = vec![0u8; expected];
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(&zeros).map_err(Failure::from_error)?;
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_binary() {
            let bin: Binary<'_> = term.decode().map_err(|_| "Expected binary")?;
            if bin.as_slice().len() != expected {
                return Err(format!("Expected fixed-size binary of {expected} bytes").into());
            }
            builder
                .append_value(bin.as_slice())
                .map_err(Failure::from_error)?;
        } else {
            return Err("Expected binary".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn decode_date_ticks(term: Term<'_>, data_type: &DataType) -> Result<i64, Failure> {
    if term.is_integer() {
        let ticks: i64 = term.decode().map_err(|_| "Date integer out of range")?;
        return crate::date::value(&JsonValue::from(ticks), data_type);
    }
    if term.is_binary() {
        let bin: Binary<'_> = term.decode().map_err(|_| "Expected date string")?;
        let text =
            std::str::from_utf8(bin.as_slice()).map_err(|_| "Date string must be valid UTF-8")?;
        return crate::date::value(&JsonValue::String(text.to_owned()), data_type);
    }
    if is_elixir_struct(term, super::elixir_date()) {
        check_iso_calendar(term)?;
        let y: i64 = map_get_required(term, super::year())?
            .decode()
            .map_err(|_| "Invalid Date year")?;
        let m: i64 = map_get_required(term, super::month())?
            .decode()
            .map_err(|_| "Invalid Date month")?;
        let d: i64 = map_get_required(term, super::day())?
            .decode()
            .map_err(|_| "Invalid Date day")?;
        if !(1..=9999).contains(&y) || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
            return Err("Dates must be whole days in years 0001–9999".into());
        }
        let text = format!("{y:04}-{m:02}-{d:02}");
        return crate::date::value(&JsonValue::String(text), data_type);
    }
    Err("Dates must be Date structs, YYYY-MM-DD strings, or epoch integers".into())
}

fn build_date32(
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

fn build_date64(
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
        return crate::extended_value::time(&JsonValue::from(ticks), unit);
    }
    if term.is_binary() {
        let bin: Binary<'_> = term.decode().map_err(|_| "Expected time string")?;
        let text =
            std::str::from_utf8(bin.as_slice()).map_err(|_| "Time string must be valid UTF-8")?;
        return crate::extended_value::time(&JsonValue::String(text.to_owned()), unit);
    }
    if is_elixir_struct(term, super::elixir_time()) {
        check_iso_calendar(term)?;
        let h: i64 = map_get_required(term, super::hour())?
            .decode()
            .map_err(|_| "Invalid Time hour")?;
        let m: i64 = map_get_required(term, super::minute())?
            .decode()
            .map_err(|_| "Invalid Time minute")?;
        let s: i64 = map_get_required(term, super::second())?
            .decode()
            .map_err(|_| "Invalid Time second")?;
        let us = decode_microsecond_tuple(map_get_required(term, super::microsecond())?)?;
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

fn build_time32(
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

fn build_time64(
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

fn build_duration(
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
        return crate::timestamp::value(&JsonValue::from(ticks), unit, timezone);
    }
    if term.is_binary() {
        let bin: Binary<'_> = term.decode().map_err(|_| "Expected timestamp string")?;
        let text = std::str::from_utf8(bin.as_slice())
            .map_err(|_| "Timestamp string must be valid UTF-8")?;
        return crate::timestamp::value(&JsonValue::String(text.to_owned()), unit, timezone);
    }
    if is_elixir_struct(term, super::elixir_naive_datetime()) {
        if timezone.is_some() {
            return Err(
                "Timezone-bearing timestamp columns require DateTime or offset ISO strings".into(),
            );
        }
        check_iso_calendar(term)?;
        return decode_calendar_timestamp(term, unit, 0);
    }
    if is_elixir_struct(term, super::elixir_datetime()) {
        if timezone.is_none() {
            return Err("Timezone-free timestamp columns forbid DateTime offsets".into());
        }
        check_iso_calendar(term)?;
        let utc_off: i64 = map_get_required(term, super::utc_offset())?
            .decode()
            .map_err(|_| "Invalid DateTime utc_offset")?;
        let std_off: i64 = map_get_required(term, super::std_offset())?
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
    let y: i64 = map_get_required(term, super::year())?
        .decode()
        .map_err(|_| "Invalid timestamp year")?;
    let mo: i64 = map_get_required(term, super::month())?
        .decode()
        .map_err(|_| "Invalid timestamp month")?;
    let d: i64 = map_get_required(term, super::day())?
        .decode()
        .map_err(|_| "Invalid timestamp day")?;
    let h: i64 = map_get_required(term, super::hour())?
        .decode()
        .map_err(|_| "Invalid timestamp hour")?;
    let mi: i64 = map_get_required(term, super::minute())?
        .decode()
        .map_err(|_| "Invalid timestamp minute")?;
    let s: i64 = map_get_required(term, super::second())?
        .decode()
        .map_err(|_| "Invalid timestamp second")?;
    let us = decode_microsecond_tuple(map_get_required(term, super::microsecond())?)?;
    if !(1..=9999).contains(&y)
        || !(1..=12).contains(&mo)
        || !(1..=31).contains(&d)
        || !(0..24).contains(&h)
        || !(0..60).contains(&mi)
        || !(0..60).contains(&s)
    {
        return Err("Invalid timestamp date or time".into());
    }
    let days = crate::date::value(
        &JsonValue::String(format!("{y:04}-{mo:02}-{d:02}")),
        &DataType::Date32,
    )?;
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

fn build_timestamp(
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

fn build_decimal128(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    precision: u8,
    scale: i8,
) -> Result<ArrayRef, Failure> {
    let mut builder = Decimal128Builder::with_capacity(terms.len())
        .with_precision_and_scale(precision, scale)
        .map_err(Failure::from_error)?;
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(0);
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_binary() {
            let bin: Binary<'_> = term.decode().map_err(|_| "Expected decimal string")?;
            let text = std::str::from_utf8(bin.as_slice())
                .map_err(|_| "Decimals require plain decimal strings")?;
            let canonical = crate::extended_value::decimal(
                &JsonValue::String(text.to_owned()),
                precision,
                scale,
            )?;
            let parsed =
                arrow_cast::parse::parse_decimal::<Decimal128Type>(&canonical, precision, scale)
                    .map_err(Failure::from_error)?;
            builder.append_value(parsed);
        } else {
            return Err("Decimals require plain decimal strings".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_decimal256(
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    precision: u8,
    scale: i8,
) -> Result<ArrayRef, Failure> {
    let mut builder = Decimal256Builder::with_capacity(terms.len())
        .with_precision_and_scale(precision, scale)
        .map_err(Failure::from_error)?;
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            builder.append_value(<Decimal256Type as ArrowPrimitiveType>::Native::ZERO);
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            builder.append_null();
        } else if term.is_binary() {
            let bin: Binary<'_> = term.decode().map_err(|_| "Expected decimal string")?;
            let text = std::str::from_utf8(bin.as_slice())
                .map_err(|_| "Decimals require plain decimal strings")?;
            let canonical = crate::extended_value::decimal(
                &JsonValue::String(text.to_owned()),
                precision,
                scale,
            )?;
            let parsed =
                arrow_cast::parse::parse_decimal::<Decimal256Type>(&canonical, precision, scale)
                    .map_err(Failure::from_error)?;
            builder.append_value(parsed);
        } else {
            return Err("Decimals require plain decimal strings".into());
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_fixed_size_list(
    item: &Arc<Field>,
    dim: i32,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    depth: usize,
) -> Result<ArrayRef, Failure> {
    if depth + 1 > MAX_TERM_DEPTH {
        return Err("Record nesting exceeds the maximum depth of 64".into());
    }
    let size = usize::try_from(dim)
        .ok()
        .filter(|&s| s > 0)
        .ok_or("Fixed-size list dimension must be positive")?;
    let total = terms
        .len()
        .checked_mul(size)
        .ok_or("Fixed-size list total elements overflow")?;
    let mut nulls = NullBufferBuilder::new(terms.len());

    // Fast path for primitive numeric vectors (accepts both Elixir lists and packed binaries!).
    match item.data_type() {
        DataType::Float32 => {
            let mut vals = PrimitiveBuilder::<Float32Type>::with_capacity(total);
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    nulls.append_non_null();
                    for _ in 0..size {
                        vals.append_value(0.0);
                    }
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    nulls.append_null();
                    for _ in 0..size {
                        vals.append_value(0.0);
                    }
                } else if let Some(bytes) = decode_packed_vector(term)? {
                    if bytes.len() != size * 4 {
                        return Err(format!(
                            "Packed float32 vector expects {} bytes, got {}",
                            size * 4,
                            bytes.len()
                        )
                        .into());
                    }
                    nulls.append_non_null();
                    for &chunk in bytes.as_chunks::<4>().0 {
                        let v = f32::from_ne_bytes(chunk);
                        if !v.is_finite() {
                            return Err("Vector elements must be finite floats".into());
                        }
                        vals.append_value(v);
                    }
                } else {
                    let elems = proper_list(term, "Expected vector list or {:binary, bytes}")?;
                    if elems.len() != size {
                        return Err(format!(
                            "Vector expects dimension {size}, got {}",
                            elems.len()
                        )
                        .into());
                    }
                    nulls.append_non_null();
                    for elem in elems {
                        let v = decode_number_f64(elem)?;
                        if v.abs() > f32::MAX as f64 {
                            return Err("Float32 vector element out of finite range".into());
                        }
                        vals.append_value(v as f32);
                    }
                }
            }
            return Ok(Arc::new(FixedSizeListArray::new(
                item.clone(),
                dim,
                Arc::new(vals.finish()),
                nulls.finish(),
            )));
        }
        DataType::Float64 => {
            let mut vals = PrimitiveBuilder::<Float64Type>::with_capacity(total);
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    nulls.append_non_null();
                    for _ in 0..size {
                        vals.append_value(0.0);
                    }
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    nulls.append_null();
                    for _ in 0..size {
                        vals.append_value(0.0);
                    }
                } else if let Some(bytes) = decode_packed_vector(term)? {
                    if bytes.len() != size * 8 {
                        return Err(format!(
                            "Packed float64 vector expects {} bytes, got {}",
                            size * 8,
                            bytes.len()
                        )
                        .into());
                    }
                    nulls.append_non_null();
                    for &chunk in bytes.as_chunks::<8>().0 {
                        let v = f64::from_ne_bytes(chunk);
                        if !v.is_finite() {
                            return Err("Vector elements must be finite floats".into());
                        }
                        vals.append_value(v);
                    }
                } else {
                    let elems = proper_list(term, "Expected vector list or {:binary, bytes}")?;
                    if elems.len() != size {
                        return Err(format!(
                            "Vector expects dimension {size}, got {}",
                            elems.len()
                        )
                        .into());
                    }
                    nulls.append_non_null();
                    for elem in elems {
                        vals.append_value(decode_number_f64(elem)?);
                    }
                }
            }
            return Ok(Arc::new(FixedSizeListArray::new(
                item.clone(),
                dim,
                Arc::new(vals.finish()),
                nulls.finish(),
            )));
        }
        DataType::Float16 => {
            let mut vals = PrimitiveBuilder::<Float16Type>::with_capacity(total);
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    nulls.append_non_null();
                    for _ in 0..size {
                        vals.append_value(<Float16Type as ArrowPrimitiveType>::Native::ZERO);
                    }
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    nulls.append_null();
                    for _ in 0..size {
                        vals.append_value(<Float16Type as ArrowPrimitiveType>::Native::ZERO);
                    }
                } else if let Some(bytes) = decode_packed_vector(term)? {
                    if bytes.len() != size * 2 {
                        return Err(format!(
                            "Packed float16 vector expects {} bytes, got {}",
                            size * 2,
                            bytes.len()
                        )
                        .into());
                    }
                    nulls.append_non_null();
                    for &chunk in bytes.as_chunks::<2>().0 {
                        let v = <Float16Type as ArrowPrimitiveType>::Native::from_ne_bytes(chunk);
                        if !v.is_finite() {
                            return Err("Vector elements must be finite floats".into());
                        }
                        vals.append_value(v);
                    }
                } else {
                    let elems = proper_list(term, "Expected vector list or {:binary, bytes}")?;
                    if elems.len() != size {
                        return Err(format!(
                            "Vector expects dimension {size}, got {}",
                            elems.len()
                        )
                        .into());
                    }
                    nulls.append_non_null();
                    for elem in elems {
                        let v = decode_number_f64(elem)?;
                        if v.abs() > 65504.0 {
                            return Err("Float16 vector element out of finite range".into());
                        }
                        vals.append_value(<Float16Type as ArrowPrimitiveType>::Native::from_f64(v));
                    }
                }
            }
            return Ok(Arc::new(FixedSizeListArray::new(
                item.clone(),
                dim,
                Arc::new(vals.finish()),
                nulls.finish(),
            )));
        }
        DataType::UInt8 => {
            let mut vals = PrimitiveBuilder::<UInt8Type>::with_capacity(total);
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    nulls.append_non_null();
                    for _ in 0..size {
                        vals.append_value(0);
                    }
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    nulls.append_null();
                    for _ in 0..size {
                        vals.append_value(0);
                    }
                } else if let Some(bytes) = decode_packed_vector(term)? {
                    if bytes.len() != size {
                        return Err(format!(
                            "Packed uint8 vector expects {size} bytes, got {}",
                            bytes.len()
                        )
                        .into());
                    }
                    nulls.append_non_null();
                    vals.append_slice(bytes);
                } else {
                    let elems =
                        proper_list(term, "Expected uint8 vector list or {:binary, bytes}")?;
                    if elems.len() != size {
                        return Err(format!(
                            "Vector expects dimension {size}, got {}",
                            elems.len()
                        )
                        .into());
                    }
                    nulls.append_non_null();
                    for elem in elems {
                        if !elem.is_integer() {
                            return Err("Binary vectors require integers from 0 through 255".into());
                        }
                        let v: u64 = elem
                            .decode()
                            .map_err(|_| "Binary vectors require integers from 0 through 255")?;
                        let v = u8::try_from(v)
                            .map_err(|_| "Binary vectors require integers from 0 through 255")?;
                        vals.append_value(v);
                    }
                }
            }
            return Ok(Arc::new(FixedSizeListArray::new(
                item.clone(),
                dim,
                Arc::new(vals.finish()),
                nulls.finish(),
            )));
        }
        _ => {}
    }

    // Generic FixedSizeList fallback (elements remain non-null).
    let mut flat = Vec::with_capacity(total);
    let mut child_active = Vec::with_capacity(total);
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            nulls.append_non_null();
            for _ in 0..size {
                flat.push(term);
                child_active.push(false);
            }
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            nulls.append_null();
            for _ in 0..size {
                flat.push(term);
                child_active.push(false);
            }
        } else {
            let elems = proper_list(term, "Expected fixed-size list")?;
            if elems.len() != size {
                return Err(format!("Expected list of length {size}, got {}", elems.len()).into());
            }
            nulls.append_non_null();
            for elem in elems {
                flat.push(elem);
                child_active.push(true);
            }
        }
    }
    let non_null_item = item.as_ref().clone().with_nullable(false);
    let values = build_array(&non_null_item, &flat, Some(&child_active), depth + 1)?;
    Ok(Arc::new(FixedSizeListArray::new(
        item.clone(),
        dim,
        values,
        nulls.finish(),
    )))
}

fn build_list(
    item: &Arc<Field>,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    depth: usize,
) -> Result<ArrayRef, Failure> {
    let mut offsets = Vec::with_capacity(terms.len() + 1);
    offsets.push(0_i32);
    let mut flat = Vec::new();
    let mut nulls = NullBufferBuilder::new(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            nulls.append_non_null();
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            nulls.append_null();
        } else {
            let elems = proper_list(term, "Expected list")?;
            nulls.append_non_null();
            flat.extend(elems);
        }
        let next = i32::try_from(flat.len()).map_err(|_| "List offsets overflow i32")?;
        offsets.push(next);
    }
    let values = build_array(item, &flat, None, depth + 1)?;
    Ok(Arc::new(ListArray::new(
        item.clone(),
        OffsetBuffer::new(offsets.into()),
        values,
        nulls.finish(),
    )))
}

fn build_large_list(
    item: &Arc<Field>,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    depth: usize,
) -> Result<ArrayRef, Failure> {
    let mut offsets = Vec::with_capacity(terms.len() + 1);
    offsets.push(0_i64);
    let mut flat = Vec::new();
    let mut nulls = NullBufferBuilder::new(terms.len());
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            nulls.append_non_null();
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            nulls.append_null();
        } else {
            let elems = proper_list(term, "Expected list")?;
            nulls.append_non_null();
            flat.extend(elems);
        }
        let next = i64::try_from(flat.len()).map_err(|_| "LargeList offsets overflow i64")?;
        offsets.push(next);
    }
    let values = build_array(item, &flat, None, depth + 1)?;
    Ok(Arc::new(LargeListArray::new(
        item.clone(),
        OffsetBuffer::new(offsets.into()),
        values,
        nulls.finish(),
    )))
}

fn build_struct(
    fields: &arrow_schema::Fields,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    depth: usize,
) -> Result<ArrayRef, Failure> {
    let num_rows = terms.len();
    let num_cols = fields.len();
    let col_index: HashMap<&str, usize> = fields
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().as_str(), i))
        .collect();
    let mut columns: Vec<Vec<Term<'_>>> = (0..num_cols)
        .map(|_| Vec::with_capacity(num_rows))
        .collect();
    let mut child_active = Vec::with_capacity(num_rows);
    let mut nulls = NullBufferBuilder::new(num_rows);
    let mut scratch: Vec<Option<Term<'_>>> = vec![None; num_cols];

    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            nulls.append_non_null();
            child_active.push(false);
            for col in &mut columns {
                col.push(term);
            }
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            nulls.append_null();
            child_active.push(false);
            for col in &mut columns {
                col.push(term);
            }
        } else {
            if !term.is_map() {
                return Err("Expected map for struct column".into());
            }
            let iter = MapIterator::new(term).ok_or("Expected map for struct column")?;
            let mut count = 0usize;
            scratch.fill(None);
            for (k, v) in iter {
                if is_struct_key(k) {
                    return Err("Expected plain map for struct column, not a struct".into());
                }
                count += 1;
                let key_str = map_key_string(k)?;
                let Some(&idx) = col_index.get(key_str.as_str()) else {
                    return Err("Struct must contain every child field and no extra fields".into());
                };
                if scratch[idx].replace(v).is_some() {
                    return Err("Duplicate struct keys".into());
                }
            }
            if count != num_cols {
                return Err("Struct must contain every child field and no extra fields".into());
            }
            nulls.append_non_null();
            child_active.push(true);
            for (col_idx, cell) in scratch.iter_mut().enumerate() {
                columns[col_idx].push(cell.take().unwrap());
            }
        }
    }

    let child_mask = if child_active.iter().all(|&b| b) {
        None
    } else {
        Some(child_active.as_slice())
    };
    let arrays = fields
        .iter()
        .zip(columns)
        .map(|(child, col_terms)| {
            build_array(child, &col_terms, child_mask, depth + 1).map_err(|e| {
                let message = format!("field '{}': {e}", child.name());
                Failure::from_error(e).context(message)
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(Arc::new(
        StructArray::try_new_with_length(fields.clone(), arrays, nulls.finish(), num_rows)
            .map_err(Failure::from_error)?,
    ))
}

fn build_map(
    entries: &Arc<Field>,
    keys_sorted: bool,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    depth: usize,
) -> Result<ArrayRef, Failure> {
    if keys_sorted {
        return Err(Failure::new(
            "unsupported",
            "Sorted Arrow map columns are unsupported",
        ));
    }
    let fields = crate::extended_value::map_fields(entries)?;
    let key_field = &fields[0];
    let val_field = &fields[1];

    let mut offsets = Vec::with_capacity(terms.len() + 1);
    offsets.push(0_i32);
    let mut flat_keys = Vec::new();
    let mut flat_vals = Vec::new();
    let mut nulls = NullBufferBuilder::new(terms.len());

    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            nulls.append_non_null();
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            nulls.append_null();
        } else if term.is_map() {
            let iter = MapIterator::new(term).ok_or("Expected map")?;
            let string_keys = !crate::json_value::is_json(key_field)
                && matches!(key_field.data_type(), DataType::Utf8 | DataType::LargeUtf8);
            let mut seen_string_keys = HashSet::new();
            for (k, v) in iter {
                if is_struct_key(k) {
                    return Err("Maps require a plain map or list of key/value pairs".into());
                }
                if is_nil(k) {
                    return Err("Map keys cannot be null".into());
                }
                // Check atom/string key collisions immediately for string-keyed maps.
                if string_keys && (k.is_atom() || k.is_binary()) {
                    let s = map_key_string(k)?;
                    if !seen_string_keys.insert(s) {
                        return Err("Duplicate map keys".into());
                    }
                }
                flat_keys.push(k);
                flat_vals.push(v);
            }
            nulls.append_non_null();
        } else if term.is_list() || term.is_empty_list() {
            let pairs = proper_list(term, "Maps require a map or list of key/value pairs")?;
            for pair in pairs {
                if pair.is_tuple() {
                    let elems =
                        get_tuple(pair).map_err(|_| "Map entries must be {key, value} 2-tuples")?;
                    if elems.len() != 2 {
                        return Err("Map values must be key/value pairs".into());
                    }
                    flat_keys.push(elems[0]);
                    flat_vals.push(elems[1]);
                } else {
                    let elems = proper_list(pair, "Map values must be key/value pairs")?;
                    if elems.len() != 2 {
                        return Err("Map values must be key/value pairs".into());
                    }
                    flat_keys.push(elems[0]);
                    flat_vals.push(elems[1]);
                }
            }
            nulls.append_non_null();
        } else {
            return Err("Maps require a map or list of key/value pairs".into());
        }
        let next = i32::try_from(flat_keys.len()).map_err(|_| "Map offsets overflow i32")?;
        offsets.push(next);
    }

    // Map keys passed from Elixir maps may be atoms if key_field is Utf8/LargeUtf8;
    // build_map_keys handles atom-to-string when key_field is string.
    let key_array = build_map_keys(key_field, &flat_keys, depth + 1)?;
    let val_array = build_array(val_field, &flat_vals, None, depth + 1)?;

    // Enforce unique non-null canonical map keys per row (matching Arrow validation).
    let null_buf = nulls.finish();
    if !flat_keys.is_empty() {
        let row_converter =
            RowConverter::new(vec![SortField::new(key_type(key_field.data_type()))])
                .map_err(Failure::from_error)?;
        for row in 0..terms.len() {
            if !is_active(active, row) || null_buf.as_ref().is_some_and(|n| n.is_null(row)) {
                continue;
            }
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            if end > start {
                let slice = canonical_keys(key_array.slice(start, end - start))?;
                if slice.logical_null_count() != 0 {
                    return Err("Map keys cannot be null".into());
                }
                let converted = row_converter
                    .convert_columns(&[slice])
                    .map_err(Failure::from_error)?;
                let mut seen = HashSet::with_capacity(end - start);
                for key in converted.iter() {
                    if !seen.insert(key) {
                        return Err("Map keys must be unique after Arrow conversion".into());
                    }
                }
            }
        }
    }

    let entries_struct = StructArray::try_new_with_length(
        fields.clone(),
        vec![key_array, val_array],
        None,
        flat_keys.len(),
    )
    .map_err(Failure::from_error)?;

    Ok(Arc::new(
        MapArray::try_new(
            entries.clone(),
            OffsetBuffer::new(offsets.into()),
            entries_struct,
            null_buf,
            keys_sorted,
        )
        .map_err(Failure::from_error)?,
    ))
}

fn build_map_keys(
    key_field: &Field,
    terms: &[Term<'_>],
    depth: usize,
) -> Result<ArrayRef, Failure> {
    // Allow Elixir map atom keys for string-keyed Arrow Maps.
    match key_field.data_type() {
        DataType::Utf8 if !crate::json_value::is_json(key_field) => {
            let mut builder = StringBuilder::with_capacity(terms.len(), terms.len() * 12);
            for &term in terms {
                if is_nil(term) {
                    return Err("Map keys cannot be null".into());
                }
                let s = map_key_string(term)?;
                builder.append_value(&s);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::LargeUtf8 if !crate::json_value::is_json(key_field) => {
            let mut builder = LargeStringBuilder::with_capacity(terms.len(), terms.len() * 12);
            for &term in terms {
                if is_nil(term) {
                    return Err("Map keys cannot be null".into());
                }
                let s = map_key_string(term)?;
                builder.append_value(&s);
            }
            Ok(Arc::new(builder.finish()))
        }
        _ => build_array(key_field, terms, None, depth),
    }
}

fn build_blob(
    field: &Field,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    _depth: usize,
) -> Result<ArrayRef, Failure> {
    let DataType::Struct(children) = field.data_type() else {
        return Err("Blob field must be a struct".into());
    };
    let has_range = children.len() == 4;
    let nullable = field.is_nullable();
    let num_rows = terms.len();

    let mut nulls = NullBufferBuilder::new(num_rows);
    let mut data_builder = LargeBinaryBuilder::with_capacity(num_rows, num_rows * 32);
    let mut uri_builder = StringBuilder::with_capacity(num_rows, 0);
    let mut pos_builder =
        has_range.then(|| PrimitiveBuilder::<UInt64Type>::with_capacity(num_rows));
    let mut size_builder =
        has_range.then(|| PrimitiveBuilder::<UInt64Type>::with_capacity(num_rows));

    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            nulls.append_non_null();
            data_builder.append_null();
            uri_builder.append_null();
            if let Some(b) = &mut pos_builder {
                b.append_null();
            }
            if let Some(b) = &mut size_builder {
                b.append_null();
            }
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            nulls.append_null();
            data_builder.append_null();
            uri_builder.append_null();
            if let Some(b) = &mut pos_builder {
                b.append_null();
            }
            if let Some(b) = &mut size_builder {
                b.append_null();
            }
        } else if term.is_binary() {
            let bin: Binary<'_> = term.decode().map_err(|_| "Expected blob binary")?;
            nulls.append_non_null();
            data_builder.append_value(bin.as_slice());
            uri_builder.append_null();
            if let Some(b) = &mut pos_builder {
                b.append_null();
            }
            if let Some(b) = &mut size_builder {
                b.append_null();
            }
        } else if is_elixir_struct(term, super::elixir_blob_ref()) {
            let uri_term = map_get_required(term, super::uri())?;
            if !uri_term.is_binary() {
                return Err("Blob URI must be a non-empty UTF-8 string".into());
            }
            let bin: Binary<'_> = uri_term.decode().map_err(|_| "Invalid blob URI")?;
            let uri = std::str::from_utf8(bin.as_slice())
                .map_err(|_| "Blob URI must be a non-empty UTF-8 string")?;
            if uri.trim().is_empty() {
                return Err("Blob URI must be a non-empty UTF-8 string".into());
            }
            nulls.append_non_null();
            data_builder.append_null();
            uri_builder.append_value(uri);
            if let Some(b) = &mut pos_builder {
                b.append_null();
            }
            if let Some(b) = &mut size_builder {
                b.append_null();
            }
        } else if term.is_map() {
            let entries = plain_map_entries(
                term,
                "Blob values must be binaries, nil, or Blob.reference(uri)",
            )?;
            let map: HashMap<&str, Term<'_>> =
                entries.iter().map(|(k, v)| (k.as_str(), *v)).collect();
            let valid_len = if has_range {
                (map.len() == 2 && map.contains_key("data") && map.contains_key("uri"))
                    || (map.len() == 4
                        && map.contains_key("data")
                        && map.contains_key("uri")
                        && map.contains_key("position")
                        && map.contains_key("size"))
            } else {
                map.len() == 2 && map.contains_key("data") && map.contains_key("uri")
            };
            if !valid_len {
                return Err("Blob structs must contain data and uri".into());
            }
            let data_term = map["data"];
            let uri_term = map["uri"];
            if is_nil(data_term) == is_nil(uri_term) {
                return Err(
                    "Blob values must supply exactly one of data or uri; use nil for a null blob"
                        .into(),
                );
            }
            let pos_val = if let Some(&t) = map.get("position") {
                if is_nil(t) {
                    None
                } else if t.is_integer() {
                    Some(t.decode::<u64>().map_err(|_| "Invalid blob position")?)
                } else {
                    return Err("Blob position must be a non-negative integer".into());
                }
            } else {
                None
            };
            let size_val = if let Some(&t) = map.get("size") {
                if is_nil(t) {
                    None
                } else if t.is_integer() {
                    Some(t.decode::<u64>().map_err(|_| "Invalid blob size")?)
                } else {
                    return Err("Blob size must be a positive integer".into());
                }
            } else {
                None
            };
            if pos_val.is_some() != size_val.is_some() {
                return Err("Blob range must set both position and size".into());
            }
            if let Some(size) = size_val {
                if is_nil(uri_term) {
                    return Err("Blob range requires a URI".into());
                }
                if size == 0 {
                    return Err("Blob range size must be positive".into());
                }
            }
            nulls.append_non_null();
            if is_nil(data_term) {
                data_builder.append_null();
            } else if data_term.is_binary() {
                let bin: Binary<'_> = data_term.decode().map_err(|_| "Invalid blob data")?;
                data_builder.append_value(bin.as_slice());
            } else {
                return Err("Blob data must be a binary".into());
            }
            if is_nil(uri_term) {
                uri_builder.append_null();
            } else if uri_term.is_binary() {
                let bin: Binary<'_> = uri_term.decode().map_err(|_| "Invalid blob URI")?;
                let uri = std::str::from_utf8(bin.as_slice())
                    .map_err(|_| "Blob URI must be a non-empty UTF-8 string")?;
                if uri.trim().is_empty() {
                    return Err("Blob URI must be a non-empty UTF-8 string".into());
                }
                uri_builder.append_value(uri);
            } else {
                return Err("Blob URI must be a non-empty UTF-8 string".into());
            }
            if let Some(b) = &mut pos_builder {
                b.append_option(pos_val);
            }
            if let Some(b) = &mut size_builder {
                b.append_option(size_val);
            }
        } else {
            return Err("Blob values must be binaries, nil, or Blob.reference(uri)".into());
        }
    }

    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(data_builder.finish()),
        Arc::new(uri_builder.finish()),
    ];
    if let (Some(mut p), Some(mut s)) = (pos_builder, size_builder) {
        cols.push(Arc::new(p.finish()));
        cols.push(Arc::new(s.finish()));
    }
    Ok(Arc::new(
        StructArray::try_new_with_length(children.clone(), cols, nulls.finish(), num_rows)
            .map_err(Failure::from_error)?,
    ))
}

fn build_json(
    field: &Field,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    depth: usize,
) -> Result<ArrayRef, Failure> {
    let nullable = field.is_nullable();
    let is_jsonb = lance_arrow::json::is_json_field(field);
    if is_jsonb {
        let mut builder = LargeBinaryBuilder::with_capacity(terms.len(), terms.len() * 16);
        let null_jsonb = lance_arrow::json::encode_json("null").map_err(Failure::from_error)?;
        for (row, &term) in terms.iter().enumerate() {
            if !is_active(active, row) {
                if nullable {
                    builder.append_null();
                } else {
                    builder.append_value(&null_jsonb);
                }
            } else if is_nil(term) {
                require_nullable(nullable, row)?;
                builder.append_null();
            } else {
                let inner = unwrap_json_struct(term)?;
                let value = term_to_json(inner, depth + 1)?;
                let text = value.to_string();
                let bytes = lance_arrow::json::encode_json(&text)
                    .map_err(|e| Failure::from(e.to_string()))?;
                builder.append_value(&bytes);
            }
        }
        return Ok(Arc::new(builder.finish()));
    }
    // arrow.json (Utf8 or LargeUtf8)
    match field.data_type() {
        DataType::Utf8 => {
            let mut builder = StringBuilder::with_capacity(terms.len(), terms.len() * 16);
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    if nullable {
                        builder.append_null();
                    } else {
                        builder.append_value("null");
                    }
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    builder.append_null();
                } else {
                    let inner = unwrap_json_struct(term)?;
                    let value = term_to_json(inner, depth + 1)?;
                    builder.append_value(value.to_string());
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::LargeUtf8 => {
            let mut builder = LargeStringBuilder::with_capacity(terms.len(), terms.len() * 16);
            for (row, &term) in terms.iter().enumerate() {
                if !is_active(active, row) {
                    if nullable {
                        builder.append_null();
                    } else {
                        builder.append_value("null");
                    }
                } else if is_nil(term) {
                    require_nullable(nullable, row)?;
                    builder.append_null();
                } else {
                    let inner = unwrap_json_struct(term)?;
                    let value = term_to_json(inner, depth + 1)?;
                    builder.append_value(value.to_string());
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        _ => Err("Unsupported JSON field storage type".into()),
    }
}

fn unwrap_json_struct(term: Term<'_>) -> Result<Term<'_>, Failure> {
    if is_elixir_struct(term, super::elixir_json()) {
        map_get_required(term, super::value())
    } else {
        Ok(term)
    }
}

fn term_to_json(term: Term<'_>, depth: usize) -> Result<JsonValue, Failure> {
    if depth > MAX_TERM_DEPTH {
        return Err("Record nesting exceeds the maximum depth of 64".into());
    }
    if is_nil(term) {
        return Ok(JsonValue::Null);
    }
    if term.is_atom() {
        let b: bool = term.decode().map_err(|_| "Unsupported JSON atom value")?;
        return Ok(JsonValue::Bool(b));
    }
    if term.is_integer() {
        if let Ok(v) = term.decode::<i64>() {
            return Ok(v.into());
        }
        if let Ok(v) = term.decode::<u64>() {
            return Ok(v.into());
        }
        return Err("JSON integer out of 64-bit range".into());
    }
    if term.is_float() {
        let v: f64 = term.decode().map_err(|_| "Invalid float")?;
        return serde_json::Number::from_f64(v)
            .map(JsonValue::Number)
            .ok_or_else(|| "JSON floats must be finite".into());
    }
    if term.is_binary() {
        let bin: Binary<'_> = term.decode().map_err(|_| "Invalid binary")?;
        let s =
            std::str::from_utf8(bin.as_slice()).map_err(|_| "JSON strings must be valid UTF-8")?;
        return Ok(JsonValue::String(s.to_owned()));
    }
    if term.is_list() || term.is_empty_list() {
        let items = proper_list(term, "Expected proper list in JSON")?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(term_to_json(item, depth + 1)?);
        }
        return Ok(JsonValue::Array(out));
    }
    if term.is_map() {
        if is_elixir_struct(term, super::elixir_json()) {
            let inner = map_get_required(term, super::value())?;
            return term_to_json(inner, depth + 1);
        }
        let entries = plain_map_entries(term, "JSON objects must be plain maps")?;
        let mut map = serde_json::Map::with_capacity(entries.len());
        for (k, v) in entries {
            map.insert(k, term_to_json(v, depth + 1)?);
        }
        return Ok(JsonValue::Object(map));
    }
    Err("Unsupported JSON value".into())
}

// --- BEAM term inspection helpers ---

fn decode_packed_vector<'a>(term: Term<'a>) -> Result<Option<&'a [u8]>, Failure> {
    if !term.is_tuple() {
        return Ok(None);
    }
    let elems = get_tuple(term).map_err(|_| "Expected {:binary, bytes} packed vector tuple")?;
    if elems.len() == 2 && elems[0].is_atom() && super::binary() == elems[0] && elems[1].is_binary()
    {
        let bin: Binary<'a> = elems[1]
            .decode()
            .map_err(|_| "Expected packed vector binary")?;
        return Ok(Some(bin.as_slice()));
    }
    Err("Expected vector list or {:binary, bytes} tuple".into())
}

fn proper_list<'a>(term: Term<'a>, message: &str) -> Result<Vec<Term<'a>>, Failure> {
    if term.is_empty_list() {
        return Ok(Vec::new());
    }
    // Check proper-list length before iterating: Rustler's ListIterator panics on improper lists.
    let len = term.list_length().map_err(|_| message)?;
    let iter: ListIterator<'a> = term.decode().map_err(|_| message)?;
    let mut out = Vec::with_capacity(len);
    out.extend(iter);
    Ok(out)
}

fn is_struct_key(key: Term<'_>) -> bool {
    key.is_atom() && super::__struct__() == key
}

fn is_elixir_struct(term: Term<'_>, expected: rustler::Atom) -> bool {
    term.is_map()
        && term
            .map_get(super::__struct__())
            .is_ok_and(|name| name.is_atom() && expected == name)
}

fn map_get_required<'a>(term: Term<'a>, key: rustler::Atom) -> Result<Term<'a>, Failure> {
    term.map_get(key)
        .map_err(|_| "Missing required struct field".into())
}

fn check_iso_calendar(term: Term<'_>) -> Result<(), Failure> {
    let cal = map_get_required(term, super::calendar())?;
    if cal.is_atom() && super::elixir_calendar_iso() == cal {
        Ok(())
    } else {
        Err("Only Calendar.ISO temporal structs are supported".into())
    }
}

fn decode_microsecond_tuple(term: Term<'_>) -> Result<i64, Failure> {
    let elems = get_tuple(term).map_err(|_| "Invalid microsecond field")?;
    if elems.len() != 2 {
        return Err("Invalid microsecond field".into());
    }
    let us: i64 = elems[0].decode().map_err(|_| "Invalid microsecond value")?;
    let precision: i64 = elems[1]
        .decode()
        .map_err(|_| "Invalid microsecond precision")?;
    if !(0..1_000_000).contains(&us) || !(0..=6).contains(&precision) {
        return Err("Microsecond out of range".into());
    }
    Ok(us)
}

fn map_key_string(key: Term<'_>) -> Result<String, Failure> {
    if key.is_binary() {
        let bin: Binary<'_> = key.decode().map_err(|_| "Invalid map key")?;
        std::str::from_utf8(bin.as_slice())
            .map(ToOwned::to_owned)
            .map_err(|_| "Row keys must be valid UTF-8 strings or atoms".into())
    } else if key.is_atom() {
        decode_atom_string(key)
    } else {
        Err("Row keys must be strings or atoms".into())
    }
}

fn decode_atom_string(key: Term<'_>) -> Result<String, Failure> {
    if let Ok(name) = key.atom_to_string() {
        return Ok(name);
    }
    // Under NIF ABI 2.15, Rustler's atom_to_string decodes Latin-1 only.
    // Fall back to ETF serialization, which preserves full UTF-8 atom names.
    let bin = key.to_binary();
    decode_etf_atom(bin.as_slice())
        .ok_or_else(|| "Row keys must be valid UTF-8 strings or atoms".into())
}

fn decode_etf_atom(bytes: &[u8]) -> Option<String> {
    if bytes.first().copied()? != 131 {
        return None;
    }
    match bytes.get(1).copied()? {
        // SMALL_ATOM_UTF8_EXT: [131, 119, len: u8, utf8...]
        119 => {
            let len = usize::from(*bytes.get(2)?);
            let slice = bytes.get(3..3 + len)?;
            (bytes.len() == 3 + len)
                .then(|| std::str::from_utf8(slice).ok().map(ToOwned::to_owned))
                .flatten()
        }
        // ATOM_UTF8_EXT: [131, 118, len: u16be, utf8...]
        118 => {
            let len = usize::from(u16::from_be_bytes([*bytes.get(2)?, *bytes.get(3)?]));
            let slice = bytes.get(4..4 + len)?;
            (bytes.len() == 4 + len)
                .then(|| std::str::from_utf8(slice).ok().map(ToOwned::to_owned))
                .flatten()
        }
        _ => None,
    }
}

fn plain_map_entries<'a>(
    term: Term<'a>,
    message: &str,
) -> Result<Vec<(String, Term<'a>)>, Failure> {
    if !term.is_map() {
        return Err(message.into());
    }
    let iter = MapIterator::new(term).ok_or(message)?;
    let mut seen = HashSet::new();
    let mut entries = Vec::new();
    for (key, val) in iter {
        if is_struct_key(key) {
            return Err(message.into());
        }
        let name = map_key_string(key)?;
        if !seen.insert(name.clone()) {
            return Err("Duplicate row keys".into());
        }
        entries.push((name, val));
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::decode_etf_atom;

    #[test]
    fn decode_etf_atom_supports_small_and_wide_utf8_atoms() {
        // SMALL_ATOM_UTF8_EXT (119): "雪" (3 UTF-8 bytes)
        let small = [131, 119, 3, 0xE9, 0x9B, 0xAA];
        assert_eq!(decode_etf_atom(&small).as_deref(), Some("雪"));

        // ATOM_UTF8_EXT (118): 260-byte UTF-8 atom
        let long_name = "雪".repeat(90);
        let mut wide = vec![131, 118];
        wide.extend_from_slice(&(long_name.len() as u16).to_be_bytes());
        wide.extend_from_slice(long_name.as_bytes());
        assert_eq!(decode_etf_atom(&wide), Some(long_name));

        // Rejects truncated or invalid UTF-8 payloads
        assert_eq!(decode_etf_atom(&[131, 119, 2, 0xFF, 0xFE]), None);
        assert_eq!(decode_etf_atom(&[131, 119, 5, b'a']), None);
    }
}
