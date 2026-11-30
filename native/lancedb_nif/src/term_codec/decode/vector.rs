//! Fixed-size list and packed native-endian vector array builders.
use super::beam::{decode_packed_vector, is_active, is_nil, proper_list, require_nullable};
use super::primitive::decode_number_f64;
use super::{build_array, MAX_TERM_DEPTH};
use crate::error::Failure;
use arrow_array::{
    builder::{NullBufferBuilder, PrimitiveBuilder},
    types::*,
    ArrayRef, FixedSizeListArray,
};
use arrow_schema::{DataType, Field};
use rustler::Term;
use std::sync::Arc;

type F16 = <Float16Type as ArrowPrimitiveType>::Native;

pub(super) fn vector_row_bytes(data_type: &DataType) -> Option<usize> {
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

pub(super) fn try_flat_packed_vector<'a>(
    field: &Field,
    term: Term<'a>,
) -> Result<Option<&'a [u8]>, Failure> {
    if !term.is_tuple() {
        return Ok(None);
    }
    if vector_row_bytes(field.data_type()).is_none() {
        return Err("Column values must be a proper list".into());
    }
    decode_packed_vector(term)
}

fn append_packed_f32(
    builder: &mut PrimitiveBuilder<Float32Type>,
    bytes: &[u8],
) -> Result<(), Failure> {
    for &chunk in bytes.as_chunks::<4>().0 {
        let v = f32::from_ne_bytes(chunk);
        if !v.is_finite() {
            return Err("Vector elements must be finite floats".into());
        }
        builder.append_value(v);
    }
    Ok(())
}

fn append_packed_f64(
    builder: &mut PrimitiveBuilder<Float64Type>,
    bytes: &[u8],
) -> Result<(), Failure> {
    for &chunk in bytes.as_chunks::<8>().0 {
        let v = f64::from_ne_bytes(chunk);
        if !v.is_finite() {
            return Err("Vector elements must be finite floats".into());
        }
        builder.append_value(v);
    }
    Ok(())
}

fn append_packed_f16(
    builder: &mut PrimitiveBuilder<Float16Type>,
    bytes: &[u8],
) -> Result<(), Failure> {
    for &chunk in bytes.as_chunks::<2>().0 {
        let v = F16::from_ne_bytes(chunk);
        if !v.is_finite() {
            return Err("Vector elements must be finite floats".into());
        }
        builder.append_value(v);
    }
    Ok(())
}

/// Decodes a flat native-endian byte buffer into a primitive vector element array.
pub(crate) fn decode_packed_elements(
    bytes: &[u8],
    data_type: &DataType,
) -> Result<ArrayRef, Failure> {
    match data_type {
        DataType::Float32 => {
            if !bytes.len().is_multiple_of(4) {
                return Err("Packed float32 vector byte length must be a multiple of 4".into());
            }
            let mut vals = PrimitiveBuilder::<Float32Type>::with_capacity(bytes.len() / 4);
            append_packed_f32(&mut vals, bytes)?;
            Ok(Arc::new(vals.finish()))
        }
        DataType::Float64 => {
            if !bytes.len().is_multiple_of(8) {
                return Err("Packed float64 vector byte length must be a multiple of 8".into());
            }
            let mut vals = PrimitiveBuilder::<Float64Type>::with_capacity(bytes.len() / 8);
            append_packed_f64(&mut vals, bytes)?;
            Ok(Arc::new(vals.finish()))
        }
        DataType::Float16 => {
            if !bytes.len().is_multiple_of(2) {
                return Err("Packed float16 vector byte length must be a multiple of 2".into());
            }
            let mut vals = PrimitiveBuilder::<Float16Type>::with_capacity(bytes.len() / 2);
            append_packed_f16(&mut vals, bytes)?;
            Ok(Arc::new(vals.finish()))
        }
        DataType::UInt8 => {
            let mut vals = PrimitiveBuilder::<UInt8Type>::with_capacity(bytes.len());
            vals.append_slice(bytes);
            Ok(Arc::new(vals.finish()))
        }
        _ => Err("Unsupported vector element type".into()),
    }
}

pub(super) fn build_flat_packed_vector(field: &Field, bytes: &[u8]) -> Result<ArrayRef, Failure> {
    let DataType::FixedSizeList(item, dim) = field.data_type() else {
        return Err("Expected vector column".into());
    };
    let values = decode_packed_elements(bytes, item.data_type())?;
    Ok(Arc::new(FixedSizeListArray::new(
        item.clone(),
        *dim,
        values,
        None,
    )))
}

#[allow(clippy::too_many_arguments)]
fn build_primitive_vector<T: ArrowPrimitiveType>(
    item: &Arc<Field>,
    dim: i32,
    size: usize,
    elem_bytes: usize,
    type_label: &str,
    zero: T::Native,
    terms: &[Term<'_>],
    active: Option<&[bool]>,
    nullable: bool,
    append_packed: impl Fn(&mut PrimitiveBuilder<T>, &[u8]) -> Result<(), Failure>,
    decode_elem: impl Fn(Term<'_>) -> Result<T::Native, Failure>,
) -> Result<ArrayRef, Failure> {
    let total = terms
        .len()
        .checked_mul(size)
        .ok_or("Fixed-size list total elements overflow")?;
    let expected_bytes = size * elem_bytes;
    let mut nulls = NullBufferBuilder::new(terms.len());
    let mut vals = PrimitiveBuilder::<T>::with_capacity(total);
    for (row, &term) in terms.iter().enumerate() {
        if !is_active(active, row) {
            nulls.append_non_null();
            for _ in 0..size {
                vals.append_value(zero);
            }
        } else if is_nil(term) {
            require_nullable(nullable, row)?;
            nulls.append_null();
            for _ in 0..size {
                vals.append_value(zero);
            }
        } else if let Some(bytes) = decode_packed_vector(term)? {
            if bytes.len() != expected_bytes {
                return Err(format!(
                    "Packed {type_label} vector expects {expected_bytes} bytes, got {}",
                    bytes.len()
                )
                .into());
            }
            nulls.append_non_null();
            append_packed(&mut vals, bytes)?;
        } else {
            let elems = proper_list(term, "Expected vector list or {:binary, bytes}")?;
            if elems.len() != size {
                return Err(format!("Vector expects dimension {size}, got {}", elems.len()).into());
            }
            nulls.append_non_null();
            for elem in elems {
                vals.append_value(decode_elem(elem)?);
            }
        }
    }
    Ok(Arc::new(FixedSizeListArray::new(
        item.clone(),
        dim,
        Arc::new(vals.finish()),
        nulls.finish(),
    )))
}

pub(super) fn build_fixed_size_list(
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

    // Fast path for primitive numeric vectors (accepts both Elixir lists and packed binaries).
    match item.data_type() {
        DataType::Float32 => {
            return build_primitive_vector::<Float32Type>(
                item,
                dim,
                size,
                4,
                "float32",
                0.0,
                terms,
                active,
                nullable,
                append_packed_f32,
                |elem| {
                    let v = decode_number_f64(elem)?;
                    if v.abs() > f32::MAX as f64 {
                        return Err("Float32 vector element out of finite range".into());
                    }
                    Ok(v as f32)
                },
            );
        }
        DataType::Float64 => {
            return build_primitive_vector::<Float64Type>(
                item,
                dim,
                size,
                8,
                "float64",
                0.0,
                terms,
                active,
                nullable,
                append_packed_f64,
                decode_number_f64,
            );
        }
        DataType::Float16 => {
            return build_primitive_vector::<Float16Type>(
                item,
                dim,
                size,
                2,
                "float16",
                F16::ZERO,
                terms,
                active,
                nullable,
                append_packed_f16,
                |elem| {
                    let v = decode_number_f64(elem)?;
                    if v.abs() > 65504.0 {
                        return Err("Float16 vector element out of finite range".into());
                    }
                    Ok(F16::from_f64(v))
                },
            );
        }
        DataType::UInt8 => {
            return build_primitive_vector::<UInt8Type>(
                item,
                dim,
                size,
                1,
                "uint8",
                0,
                terms,
                active,
                nullable,
                |vals, bytes| {
                    vals.append_slice(bytes);
                    Ok(())
                },
                |elem| {
                    if !elem.is_integer() {
                        return Err("Binary vectors require integers from 0 through 255".into());
                    }
                    let v: u64 = elem
                        .decode()
                        .map_err(|_| "Binary vectors require integers from 0 through 255")?;
                    u8::try_from(v)
                        .map_err(|_| "Binary vectors require integers from 0 through 255".into())
                },
            );
        }
        _ => {}
    }

    // Generic FixedSizeList fallback (elements remain non-null).
    let total = terms
        .len()
        .checked_mul(size)
        .ok_or("Fixed-size list total elements overflow")?;
    let mut nulls = NullBufferBuilder::new(terms.len());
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
