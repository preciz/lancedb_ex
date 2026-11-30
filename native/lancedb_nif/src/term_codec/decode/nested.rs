//! Nested list, large list, struct, and map Arrow array builders.
use super::beam::{
    is_active, is_nil, is_struct_key, map_key_string, proper_list, require_nullable,
};
use super::build_array;
use crate::batch::validation::map_keys::{canonical_keys, key_type};
use crate::error::Failure;
use arrow::buffer::OffsetBuffer;
use arrow::row::{RowConverter, SortField};
use arrow_array::{
    builder::{LargeStringBuilder, NullBufferBuilder, StringBuilder},
    Array, ArrayRef, LargeListArray, ListArray, MapArray, StructArray,
};
use arrow_schema::{DataType, Field};
use rustler::{
    types::{map::MapIterator, tuple::get_tuple},
    Term,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub(super) fn build_list(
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

pub(super) fn build_large_list(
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

pub(super) fn build_struct(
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

pub(super) fn build_map(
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
