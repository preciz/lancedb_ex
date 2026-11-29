//! Direct Arrow RecordBatch -> BEAM term encoding (row maps and columnar maps).
use crate::error::Failure;
use arrow_array::{
    cast::AsArray, downcast_dictionary_array, types::*, Array, BinaryArray, BooleanArray,
    FixedSizeBinaryArray, FixedSizeListArray, LargeBinaryArray, LargeListArray, LargeStringArray,
    ListArray, MapArray, PrimitiveArray, RecordBatch, StringArray, StructArray,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field};
use rustler::{types::atom::nil, Binary, Encoder, Env, OwnedBinary, Term};
use serde_json::Value as JsonValue;

struct FormatterOptions<'a> {
    default: FormatOptions<'a>,
    date: FormatOptions<'a>,
}

impl FormatterOptions<'static> {
    fn new() -> Self {
        Self {
            default: FormatOptions::new().with_display_error(true),
            date: FormatOptions::new()
                .with_display_error(true)
                .with_datetime_format(Some("%Y-%m-%d")),
        }
    }
}

/// Encodes one or more Arrow RecordBatches directly into a BEAM list of string-keyed maps.
pub(crate) fn encode_rows<'a>(env: Env<'a>, batches: &[RecordBatch]) -> Result<Term<'a>, Failure> {
    encode_rows_checked(env, batches, || Ok(()))
}

/// Encodes one or more Arrow RecordBatches directly into a BEAM list of string-keyed maps,
/// invoking `check` between batches (and periodically within large batches) to support
/// cooperative cancellation and deadline enforcement during conversion.
pub(crate) fn encode_rows_checked<'a>(
    env: Env<'a>,
    batches: &[RecordBatch],
    mut check: impl FnMut() -> Result<(), Failure>,
) -> Result<Term<'a>, Failure> {
    check()?;
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if total_rows == 0 {
        return Ok(Vec::<Term<'a>>::new().encode(env));
    }
    let opts = FormatterOptions::new();
    let mut rows = Vec::with_capacity(total_rows);
    for raw_batch in batches {
        check()?;
        let num_rows = raw_batch.num_rows();
        if num_rows == 0 {
            continue;
        }
        let batch = crate::timestamp::utc_batch(raw_batch.clone())?;
        let schema = batch.schema();
        let keys: Vec<Term<'a>> = schema
            .fields()
            .iter()
            .map(|field| field.name().encode(env))
            .collect();
        let encoders: Vec<ColumnEncoder<'_, 'a>> = schema
            .fields()
            .iter()
            .zip(batch.columns())
            .map(|(field, array)| ColumnEncoder::prepare(env, field, array.as_ref(), &opts, false))
            .collect::<Result<_, _>>()?;
        let mut values = Vec::with_capacity(keys.len());
        for row in 0..num_rows {
            if row > 0 && row.is_multiple_of(256) {
                check()?;
            }
            values.clear();
            for encoder in &encoders {
                values.push(encoder.encode_row(env, row)?);
            }
            let map = Term::map_from_arrays(env, &keys, &values)
                .map_err(|_| Failure::new("execution", "Failed to build row map"))?;
            rows.push(map);
        }
    }
    check()?;
    Ok(rows.encode(env))
}

/// Encodes one Arrow RecordBatch into a columnar BEAM map (`%{column => [values]}`).
/// When `packed_vectors` is true, non-null fixed-size primitive vectors are encoded
/// as native-endian packed binaries (`<<f32-native, ...>>`, etc.).
pub(crate) fn encode_columns<'a>(
    env: Env<'a>,
    raw_batch: &RecordBatch,
    packed_vectors: bool,
) -> Result<Term<'a>, Failure> {
    let opts = FormatterOptions::new();
    let batch = crate::timestamp::utc_batch(raw_batch.clone())?;
    let schema = batch.schema();
    let num_rows = batch.num_rows();
    let keys: Vec<Term<'a>> = schema
        .fields()
        .iter()
        .map(|field| field.name().encode(env))
        .collect();
    let mut columns = Vec::with_capacity(keys.len());
    for (field, array) in schema.fields().iter().zip(batch.columns()) {
        let encoder = ColumnEncoder::prepare(env, field, array.as_ref(), &opts, packed_vectors)?;
        let mut col = Vec::with_capacity(num_rows);
        for row in 0..num_rows {
            col.push(encoder.encode_row(env, row)?);
        }
        columns.push(col.encode(env));
    }
    Term::map_from_arrays(env, &keys, &columns)
        .map_err(|_| Failure::new("execution", "Failed to build columnar map"))
}

enum ColumnEncoder<'b, 'a> {
    Null,
    Boolean(&'b BooleanArray),
    Int8(&'b PrimitiveArray<Int8Type>),
    Int16(&'b PrimitiveArray<Int16Type>),
    Int32(&'b PrimitiveArray<Int32Type>),
    Int64(&'b PrimitiveArray<Int64Type>),
    UInt8(&'b PrimitiveArray<UInt8Type>),
    UInt16(&'b PrimitiveArray<UInt16Type>),
    UInt32(&'b PrimitiveArray<UInt32Type>),
    UInt64(&'b PrimitiveArray<UInt64Type>),
    Float16(&'b PrimitiveArray<Float16Type>),
    Float32(&'b PrimitiveArray<Float32Type>),
    Float64(&'b PrimitiveArray<Float64Type>),
    Utf8(&'b StringArray),
    LargeUtf8(&'b LargeStringArray),
    Binary(&'b BinaryArray),
    LargeBinary(&'b LargeBinaryArray),
    FixedSizeBinary(&'b FixedSizeBinaryArray),
    DurationSecond(&'b PrimitiveArray<DurationSecondType>),
    DurationMillisecond(&'b PrimitiveArray<DurationMillisecondType>),
    DurationMicrosecond(&'b PrimitiveArray<DurationMicrosecondType>),
    DurationNanosecond(&'b PrimitiveArray<DurationNanosecondType>),
    /// Pre-constructed Arrow ArrayFormatter for exact ISO/decimal text formatting.
    Formatted {
        array: &'b dyn Array,
        formatter: ArrayFormatter<'b>,
    },
    LanceJson(&'b LargeBinaryArray),
    ArrowJsonUtf8(&'b StringArray),
    ArrowJsonLargeUtf8(&'b LargeStringArray),
    FixedSizeList {
        array: &'b FixedSizeListArray,
        size: usize,
        item: Box<ColumnEncoder<'b, 'a>>,
        packed: bool,
    },
    List {
        array: &'b ListArray,
        item: Box<ColumnEncoder<'b, 'a>>,
    },
    LargeList {
        array: &'b LargeListArray,
        item: Box<ColumnEncoder<'b, 'a>>,
    },
    Struct {
        array: &'b StructArray,
        keys: Vec<Term<'a>>,
        children: Vec<ColumnEncoder<'b, 'a>>,
    },
    Map {
        array: &'b MapArray,
        keys: Box<ColumnEncoder<'b, 'a>>,
        values: Box<ColumnEncoder<'b, 'a>>,
    },
    Dictionary {
        array: &'b dyn Array,
        values: Box<ColumnEncoder<'b, 'a>>,
    },
}

impl<'b, 'a> ColumnEncoder<'b, 'a> {
    fn prepare(
        env: Env<'a>,
        field: &Field,
        array: &'b dyn Array,
        opts: &'b FormatterOptions<'b>,
        packed_vectors: bool,
    ) -> Result<Self, Failure> {
        if lance_arrow::json::is_json_field(field) {
            let bin = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or("Expected LargeBinary array for lance.json field")?;
            return Ok(Self::LanceJson(bin));
        }
        if lance_arrow::json::is_arrow_json_field(field) {
            return match array.data_type() {
                DataType::Utf8 => Ok(Self::ArrowJsonUtf8(array.as_string::<i32>())),
                DataType::LargeUtf8 => Ok(Self::ArrowJsonLargeUtf8(array.as_string::<i64>())),
                _ => Err("Expected Utf8 or LargeUtf8 array for arrow.json field".into()),
            };
        }
        Self::prepare_type(env, field.data_type(), array, opts, packed_vectors)
    }

    fn prepare_type(
        env: Env<'a>,
        data_type: &DataType,
        array: &'b dyn Array,
        opts: &'b FormatterOptions<'b>,
        packed_vectors: bool,
    ) -> Result<Self, Failure> {
        Ok(match data_type {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Boolean(array.as_boolean()),
            DataType::Int8 => Self::Int8(array.as_primitive::<Int8Type>()),
            DataType::Int16 => Self::Int16(array.as_primitive::<Int16Type>()),
            DataType::Int32 => Self::Int32(array.as_primitive::<Int32Type>()),
            DataType::Int64 => Self::Int64(array.as_primitive::<Int64Type>()),
            DataType::UInt8 => Self::UInt8(array.as_primitive::<UInt8Type>()),
            DataType::UInt16 => Self::UInt16(array.as_primitive::<UInt16Type>()),
            DataType::UInt32 => Self::UInt32(array.as_primitive::<UInt32Type>()),
            DataType::UInt64 => Self::UInt64(array.as_primitive::<UInt64Type>()),
            DataType::Float16 => Self::Float16(array.as_primitive::<Float16Type>()),
            DataType::Float32 => Self::Float32(array.as_primitive::<Float32Type>()),
            DataType::Float64 => Self::Float64(array.as_primitive::<Float64Type>()),
            DataType::Utf8 => Self::Utf8(array.as_string::<i32>()),
            DataType::LargeUtf8 => Self::LargeUtf8(array.as_string::<i64>()),
            DataType::Binary => Self::Binary(array.as_binary::<i32>()),
            DataType::LargeBinary => Self::LargeBinary(array.as_binary::<i64>()),
            DataType::FixedSizeBinary(_) => Self::FixedSizeBinary(array.as_fixed_size_binary()),
            DataType::Duration(arrow_schema::TimeUnit::Second) => {
                Self::DurationSecond(array.as_primitive::<DurationSecondType>())
            }
            DataType::Duration(arrow_schema::TimeUnit::Millisecond) => {
                Self::DurationMillisecond(array.as_primitive::<DurationMillisecondType>())
            }
            DataType::Duration(arrow_schema::TimeUnit::Microsecond) => {
                Self::DurationMicrosecond(array.as_primitive::<DurationMicrosecondType>())
            }
            DataType::Duration(arrow_schema::TimeUnit::Nanosecond) => {
                Self::DurationNanosecond(array.as_primitive::<DurationNanosecondType>())
            }
            DataType::Date32 | DataType::Date64 => Self::Formatted {
                array,
                formatter: ArrayFormatter::try_new(array, &opts.date)
                    .map_err(Failure::from_error)?,
            },
            DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _) => Self::Formatted {
                array,
                formatter: ArrayFormatter::try_new(array, &opts.default)
                    .map_err(Failure::from_error)?,
            },
            DataType::FixedSizeList(item, size) => {
                let list = array
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or("Expected FixedSizeListArray")?;
                let packed = packed_vectors
                    && matches!(
                        item.data_type(),
                        DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::UInt8
                    );
                let size = usize::try_from(*size)
                    .map_err(|_| "FixedSizeListArray dimension cannot be negative")?;
                Self::FixedSizeList {
                    array: list,
                    size,
                    item: Box::new(Self::prepare(
                        env,
                        item,
                        list.values().as_ref(),
                        opts,
                        if packed { false } else { packed_vectors },
                    )?),
                    packed,
                }
            }
            DataType::List(item) => {
                let list = array
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or("Expected ListArray")?;
                Self::List {
                    array: list,
                    item: Box::new(Self::prepare(
                        env,
                        item,
                        list.values().as_ref(),
                        opts,
                        packed_vectors,
                    )?),
                }
            }
            DataType::LargeList(item) => {
                let list = array
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or("Expected LargeListArray")?;
                Self::LargeList {
                    array: list,
                    item: Box::new(Self::prepare(
                        env,
                        item,
                        list.values().as_ref(),
                        opts,
                        packed_vectors,
                    )?),
                }
            }
            DataType::Struct(fields) => {
                let st = array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or("Expected StructArray")?;
                let keys = fields.iter().map(|f| f.name().encode(env)).collect();
                let children = fields
                    .iter()
                    .zip(st.columns())
                    .map(|(f, col)| Self::prepare(env, f, col.as_ref(), opts, packed_vectors))
                    .collect::<Result<Vec<_>, _>>()?;
                Self::Struct {
                    array: st,
                    keys,
                    children,
                }
            }
            DataType::Map(entries, _) => {
                let map = array
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .ok_or("Expected MapArray")?;
                let DataType::Struct(children) = entries.data_type() else {
                    return Err("Expected Struct entries in MapArray".into());
                };
                let entries_struct = map.entries();
                Self::Map {
                    array: map,
                    keys: Box::new(Self::prepare(
                        env,
                        &children[0],
                        entries_struct.column(0).as_ref(),
                        opts,
                        false,
                    )?),
                    values: Box::new(Self::prepare(
                        env,
                        &children[1],
                        entries_struct.column(1).as_ref(),
                        opts,
                        packed_vectors,
                    )?),
                }
            }
            DataType::Dictionary(_, value_type) => {
                let values: &'b dyn Array = downcast_dictionary_array! {
                    array => array.values().as_ref(),
                    _ => return Err("Expected DictionaryArray".into()),
                };
                Self::Dictionary {
                    array,
                    values: Box::new(Self::prepare_type(
                        env,
                        value_type,
                        values,
                        opts,
                        packed_vectors,
                    )?),
                }
            }
            other => {
                return Err(Failure::new(
                    "unsupported",
                    format!("Unsupported Arrow output type: {other:?}"),
                ));
            }
        })
    }

    fn encode_row(&self, env: Env<'a>, row: usize) -> Result<Term<'a>, Failure> {
        match self {
            Self::Null => Ok(nil().encode(env)),
            Self::Boolean(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    Ok(a.value(row).encode(env))
                }
            }
            Self::Int8(a) => encode_prim(env, a, row),
            Self::Int16(a) => encode_prim(env, a, row),
            Self::Int32(a) => encode_prim(env, a, row),
            Self::Int64(a) => encode_prim(env, a, row),
            Self::UInt8(a) => encode_prim(env, a, row),
            Self::UInt16(a) => encode_prim(env, a, row),
            Self::UInt32(a) => encode_prim(env, a, row),
            Self::UInt64(a) => encode_prim(env, a, row),
            Self::Float16(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    encode_f64(env, f64::from(a.value(row)))
                }
            }
            Self::Float32(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    encode_f64(env, f64::from(a.value(row)))
                }
            }
            Self::Float64(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    encode_f64(env, a.value(row))
                }
            }
            Self::Utf8(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    Ok(a.value(row).encode(env))
                }
            }
            Self::LargeUtf8(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    Ok(a.value(row).encode(env))
                }
            }
            Self::Binary(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    Ok(make_binary(env, a.value(row))?.encode(env))
                }
            }
            Self::LargeBinary(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    Ok(make_binary(env, a.value(row))?.encode(env))
                }
            }
            Self::FixedSizeBinary(a) => {
                if a.is_null(row) {
                    Ok(nil().encode(env))
                } else {
                    Ok(make_binary(env, a.value(row))?.encode(env))
                }
            }
            Self::DurationSecond(a) => encode_prim(env, a, row),
            Self::DurationMillisecond(a) => encode_prim(env, a, row),
            Self::DurationMicrosecond(a) => encode_prim(env, a, row),
            Self::DurationNanosecond(a) => encode_prim(env, a, row),
            Self::Formatted { array, formatter } => {
                if array.is_null(row) {
                    return Ok(nil().encode(env));
                }
                let text = formatter
                    .value(row)
                    .try_to_string()
                    .map_err(Failure::from_error)?;
                Ok(text.encode(env))
            }
            Self::LanceJson(a) => {
                if a.is_null(row) {
                    return Ok(nil().encode(env));
                }
                let bytes = a.value(row);
                crate::compat::json::validate(bytes)?;
                let text = lance_arrow::json::decode_json(bytes);
                encode_json_text(env, &text)
            }
            Self::ArrowJsonUtf8(a) => {
                if a.is_null(row) {
                    return Ok(nil().encode(env));
                }
                encode_json_text(env, a.value(row))
            }
            Self::ArrowJsonLargeUtf8(a) => {
                if a.is_null(row) {
                    return Ok(nil().encode(env));
                }
                encode_json_text(env, a.value(row))
            }
            Self::FixedSizeList {
                array,
                size,
                item,
                packed,
            } => {
                if array.is_null(row) {
                    return Ok(nil().encode(env));
                }
                let start = array.value_offset(row) as usize;
                let end = start + *size;
                if *packed {
                    return encode_packed_vector(env, array.values().as_ref(), start, end);
                }
                match item.as_ref() {
                    Self::Float32(vals) => {
                        let mut out = Vec::with_capacity(*size);
                        for i in start..end {
                            if vals.is_null(i) {
                                out.push(nil().encode(env));
                            } else {
                                out.push(encode_f64(env, f64::from(vals.value(i)))?);
                            }
                        }
                        return Ok(out.encode(env));
                    }
                    Self::Float64(vals) => {
                        let mut out = Vec::with_capacity(*size);
                        for i in start..end {
                            if vals.is_null(i) {
                                out.push(nil().encode(env));
                            } else {
                                out.push(encode_f64(env, vals.value(i))?);
                            }
                        }
                        return Ok(out.encode(env));
                    }
                    Self::UInt8(vals) => {
                        let mut out = Vec::with_capacity(*size);
                        for i in start..end {
                            if vals.is_null(i) {
                                out.push(nil().encode(env));
                            } else {
                                out.push(vals.value(i).encode(env));
                            }
                        }
                        return Ok(out.encode(env));
                    }
                    _ => {}
                }
                let mut out = Vec::with_capacity(*size);
                for i in start..end {
                    out.push(item.encode_row(env, i)?);
                }
                Ok(out.encode(env))
            }
            Self::List { array, item } => {
                if array.is_null(row) {
                    return Ok(nil().encode(env));
                }
                let offsets = array.value_offsets();
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                let mut out = Vec::with_capacity(end - start);
                for i in start..end {
                    out.push(item.encode_row(env, i)?);
                }
                Ok(out.encode(env))
            }
            Self::LargeList { array, item } => {
                if array.is_null(row) {
                    return Ok(nil().encode(env));
                }
                let offsets = array.value_offsets();
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                let mut out = Vec::with_capacity(end - start);
                for i in start..end {
                    out.push(item.encode_row(env, i)?);
                }
                Ok(out.encode(env))
            }
            Self::Struct {
                array,
                keys,
                children,
            } => {
                if array.is_null(row) {
                    return Ok(nil().encode(env));
                }
                let mut vals = Vec::with_capacity(children.len());
                for child in children {
                    vals.push(child.encode_row(env, row)?);
                }
                Term::map_from_arrays(env, keys, &vals)
                    .map_err(|_| Failure::new("execution", "Failed to build struct map"))
            }
            Self::Map {
                array,
                keys,
                values,
            } => {
                if array.is_null(row) {
                    return Ok(nil().encode(env));
                }
                let offsets = array.value_offsets();
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                let mut pairs = Vec::with_capacity(end - start);
                for i in start..end {
                    let k = keys.encode_row(env, i)?;
                    let v = values.encode_row(env, i)?;
                    pairs.push((k, v).encode(env));
                }
                Ok(pairs.encode(env))
            }
            Self::Dictionary { array, values } => {
                let array = *array;
                if array.is_null(row) {
                    return Ok(nil().encode(env));
                }
                let key_index = downcast_dictionary_array! {
                    array => array.key(row),
                    _ => unreachable!(),
                };
                match key_index {
                    Some(index) => values.encode_row(env, index),
                    None => Ok(nil().encode(env)),
                }
            }
        }
    }
}

#[inline]
fn encode_prim<'a, T>(
    env: Env<'a>,
    array: &PrimitiveArray<T>,
    row: usize,
) -> Result<Term<'a>, Failure>
where
    T: ArrowPrimitiveType,
    T::Native: Encoder,
{
    if array.is_null(row) {
        Ok(nil().encode(env))
    } else {
        Ok(array.value(row).encode(env))
    }
}

#[inline]
fn encode_f64<'a>(env: Env<'a>, value: f64) -> Result<Term<'a>, Failure> {
    if !value.is_finite() {
        return Err(Failure::new(
            "invalid_data",
            "Non-finite floating value cannot be represented in Elixir",
        ));
    }
    Ok(value.encode(env))
}

fn make_binary<'a>(env: Env<'a>, bytes: &[u8]) -> Result<Binary<'a>, Failure> {
    let mut owned = OwnedBinary::new(bytes.len()).ok_or("Cannot allocate BEAM binary")?;
    owned.as_mut_slice().copy_from_slice(bytes);
    Ok(owned.release(env))
}

fn encode_packed_vector<'a>(
    env: Env<'a>,
    values: &dyn Array,
    start: usize,
    end: usize,
) -> Result<Term<'a>, Failure> {
    let len = end - start;
    match values.data_type() {
        DataType::Float32 => {
            let a = values.as_primitive::<Float32Type>();
            let mut owned = OwnedBinary::new(len * 4).ok_or("Cannot allocate vector binary")?;
            let dst = owned.as_mut_slice();
            for (idx, i) in (start..end).enumerate() {
                if a.is_null(i) {
                    return Err("Packed vectors cannot contain null elements".into());
                }
                let v = a.value(i);
                if !v.is_finite() {
                    return Err("Floating values must be finite".into());
                }
                dst[idx * 4..(idx + 1) * 4].copy_from_slice(&v.to_ne_bytes());
            }
            Ok(owned.release(env).encode(env))
        }
        DataType::Float64 => {
            let a = values.as_primitive::<Float64Type>();
            let mut owned = OwnedBinary::new(len * 8).ok_or("Cannot allocate vector binary")?;
            let dst = owned.as_mut_slice();
            for (idx, i) in (start..end).enumerate() {
                if a.is_null(i) {
                    return Err("Packed vectors cannot contain null elements".into());
                }
                let v = a.value(i);
                if !v.is_finite() {
                    return Err("Floating values must be finite".into());
                }
                dst[idx * 8..(idx + 1) * 8].copy_from_slice(&v.to_ne_bytes());
            }
            Ok(owned.release(env).encode(env))
        }
        DataType::Float16 => {
            let a = values.as_primitive::<Float16Type>();
            let mut owned = OwnedBinary::new(len * 2).ok_or("Cannot allocate vector binary")?;
            let dst = owned.as_mut_slice();
            for (idx, i) in (start..end).enumerate() {
                if a.is_null(i) {
                    return Err("Packed vectors cannot contain null elements".into());
                }
                let v = a.value(i);
                if !v.is_finite() {
                    return Err("Floating values must be finite".into());
                }
                dst[idx * 2..(idx + 1) * 2].copy_from_slice(&v.to_ne_bytes());
            }
            Ok(owned.release(env).encode(env))
        }
        DataType::UInt8 => {
            let a = values.as_primitive::<UInt8Type>();
            for i in start..end {
                if a.is_null(i) {
                    return Err("Packed vectors cannot contain null elements".into());
                }
            }
            let slice = &a.values()[start..end];
            Ok(make_binary(env, slice)?.encode(env))
        }
        _ => Err("Unsupported packed vector element type".into()),
    }
}

fn encode_json_text<'a>(env: Env<'a>, text: &str) -> Result<Term<'a>, Failure> {
    let parsed: JsonValue = serde_json::from_str(text).map_err(Failure::from_error)?;
    if parsed.is_null() {
        // Distinguish JSON `null` from SQL NULL using %LanceDB.JSON{value: nil}.
        let keys = [super::__struct__().encode(env), super::value().encode(env)];
        let vals = [super::elixir_json().encode(env), nil().encode(env)];
        return Term::map_from_arrays(env, &keys, &vals)
            .map_err(|_| Failure::new("execution", "Failed to build LanceDB.JSON struct"));
    }
    encode_json_value(env, &parsed)
}

fn encode_json_value<'a>(env: Env<'a>, value: &JsonValue) -> Result<Term<'a>, Failure> {
    match value {
        JsonValue::Null => Ok(nil().encode(env)),
        JsonValue::Bool(b) => Ok(b.encode(env)),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.encode(env))
            } else if let Some(u) = n.as_u64() {
                Ok(u.encode(env))
            } else if let Some(f) = n.as_f64() {
                encode_f64(env, f)
            } else {
                Err("Unsupported JSON number".into())
            }
        }
        JsonValue::String(s) => Ok(s.encode(env)),
        JsonValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(encode_json_value(env, item)?);
            }
            Ok(out.encode(env))
        }
        JsonValue::Object(map) => {
            let mut keys = Vec::with_capacity(map.len());
            let mut vals = Vec::with_capacity(map.len());
            for (k, v) in map {
                keys.push(k.encode(env));
                vals.push(encode_json_value(env, v)?);
            }
            Term::map_from_arrays(env, &keys, &vals)
                .map_err(|_| Failure::new("execution", "Failed to build JSON map"))
        }
    }
}
