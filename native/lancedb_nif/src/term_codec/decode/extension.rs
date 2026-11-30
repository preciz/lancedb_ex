//! Lance extension type builders (Blob v2 and native JSON / arrow.json).
use super::beam::{
    is_active, is_elixir_struct, is_nil, map_get_required, plain_map_entries, proper_list,
    require_nullable,
};
use super::MAX_TERM_DEPTH;
use crate::error::Failure;
use crate::term_codec as atoms;
use arrow_array::{
    builder::{
        LargeBinaryBuilder, LargeStringBuilder, NullBufferBuilder, PrimitiveBuilder, StringBuilder,
    },
    types::UInt64Type,
    ArrayRef, StructArray,
};
use arrow_schema::{DataType, Field};
use rustler::{Binary, Term};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;

pub(super) fn build_blob(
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
        } else if is_elixir_struct(term, atoms::elixir_blob_ref()) {
            let uri_term = map_get_required(term, atoms::uri())?;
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

pub(super) fn build_json(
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
    if is_elixir_struct(term, atoms::elixir_json()) {
        map_get_required(term, atoms::value())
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
        if is_elixir_struct(term, atoms::elixir_json()) {
            let inner = map_get_required(term, atoms::value())?;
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
