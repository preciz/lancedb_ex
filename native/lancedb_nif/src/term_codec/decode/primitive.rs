//! Primitive, string, binary, and decimal Arrow array builders from BEAM terms.
use super::beam::{is_active, is_nil, require_nullable};
use crate::error::Failure;
use arrow_array::{
    builder::{
        BinaryBuilder, BooleanBuilder, Decimal128Builder, Decimal256Builder,
        FixedSizeBinaryBuilder, LargeBinaryBuilder, LargeStringBuilder, PrimitiveBuilder,
        StringBuilder,
    },
    types::*,
    ArrayRef,
};
use rustler::{Binary, Term};
use std::sync::Arc;

pub(super) fn build_bool(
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

pub(super) fn build_signed<T: ArrowPrimitiveType>(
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

pub(super) fn build_unsigned<T: ArrowPrimitiveType>(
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

pub(super) fn decode_number_f64(term: Term<'_>) -> Result<f64, Failure> {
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

pub(super) fn build_float16(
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

pub(super) fn build_float32(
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

pub(super) fn build_float64(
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

pub(super) fn build_utf8(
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

pub(super) fn build_large_utf8(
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

pub(super) fn build_binary(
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

pub(super) fn build_large_binary(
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

pub(super) fn build_fixed_size_binary(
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

pub(super) fn build_decimal128(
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
            let canonical = crate::extended_value::decimal_str(text, precision, scale)?;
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

pub(super) fn build_decimal256(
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
            let canonical = crate::extended_value::decimal_str(text, precision, scale)?;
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
