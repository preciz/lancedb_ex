use crate::error::Failure;
use arrow_array::{
    cast::AsArray, Array, FixedSizeListArray, LargeListArray, ListArray, RecordBatch, StructArray,
};
use arrow_schema::{DataType, Field};
use serde_json::Value;

/// Lance 14 stores fixed-size-list item types but does not retain their field
/// metadata/name/nullability. Reject lossy table definitions before committing.
pub(crate) fn validate_storage_type(data_type: &DataType) -> Result<(), Failure> {
    match data_type {
        DataType::FixedSizeList(item, _) => {
            if item.name() != "item" || !item.is_nullable() || !item.metadata().is_empty() {
                return Err(Failure::new(
                    "unsupported",
                    "Lance 14 cannot persist custom vector item names, nullability or metadata",
                ));
            }
            validate_storage_type(item.data_type())
        }
        DataType::List(item) | DataType::LargeList(item) | DataType::Map(item, false) => {
            validate_storage_type(item.data_type())
        }
        DataType::Struct(fields) => {
            for field in fields {
                validate_storage_type(field.data_type())?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn validate_cast_type(data_type: &DataType) -> Result<(), Failure> {
    let description = data_type.to_string();
    // Arrow 58's parser can retain escape characters in quoted field names.
    // A mismatched struct cast can silently replace those fields with nulls.
    let parsed = description
        .parse::<DataType>()
        .map_err(Failure::from_error)?;
    if &parsed != data_type {
        return Err("Nested update type cannot round trip through the Arrow SQL type parser; use Table.upsert or Table.merge with complete records".into());
    }
    Ok(())
}

/// Returns true when a `data_storage_version` string selects Lance legacy format (v1 / 0.1).
pub(crate) fn is_legacy_version_str(version: &str) -> bool {
    matches!(
        version.trim().to_ascii_lowercase().as_str(),
        "0.1" | "legacy"
    )
}

/// Returns true when the table's persisted data storage format is Lance legacy (v1 / 0.1).
pub(crate) async fn is_legacy_table(table: &lancedb::Table) -> Result<bool, Failure> {
    let Some(wrapper) = table.dataset() else {
        return Ok(false);
    };
    let dataset = wrapper.get().await.map_err(Failure::from_error)?;
    Ok(is_legacy_dataset(&dataset))
}

pub(crate) fn is_legacy_dataset(dataset: &lance::Dataset) -> bool {
    dataset
        .manifest()
        .data_storage_format
        .lance_file_format()
        .to_manifest_string()
        == "0.1"
}

/// Lance v1 (`legacy` / `0.1`) only encodes null bitmaps for variable-length binary/string
/// (using zero-length offsets, which therefore cannot distinguish empty values from nulls)
/// and pure `Null` arrays. Plain-encoded fixed-stride columns, vectors, dictionaries,
/// structs, and lists silently replace nulls with zero/empty values on read.
pub(crate) fn legacy_supports_nulls(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
    )
}

fn legacy_null_error(path: &str, data_type: &DataType) -> Failure {
    Failure::new(
        "unsupported",
        format!(
            "Lance legacy storage format (0.1) cannot store null values in '{path}' ({data_type}); use data_storage_version \"2.0\" or newer"
        ),
    )
}

fn legacy_empty_error(path: &str, data_type: &DataType) -> Failure {
    Failure::new(
        "unsupported",
        format!(
            "Lance legacy storage format (0.1) cannot distinguish empty values from null in nullable '{path}' ({data_type}); use data_storage_version \"2.0\" or newer"
        ),
    )
}

/// Rejects any values (nulls or nullable empty strings/binaries) that Lance legacy
/// format (0.1) would silently corrupt on write.
pub(crate) fn validate_legacy_values(batch: &RecordBatch) -> Result<(), Failure> {
    let schema = batch.schema();
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        validate_legacy_field_array(column.as_ref(), field, field.name())?;
    }
    Ok(())
}

/// Validates an evaluated array against a destination field on a Lance legacy (0.1) table.
pub(crate) fn validate_legacy_field_array(
    array: &dyn Array,
    target_field: &Field,
    path: &str,
) -> Result<(), Failure> {
    let target_type = target_field.data_type();
    if !legacy_supports_nulls(target_type) && array.logical_null_count() > 0 {
        return Err(legacy_null_error(path, target_type));
    }
    if target_field.is_nullable() {
        check_legacy_empty_binary_like(array, target_type, path)?;
    }
    match (target_type, array.data_type()) {
        (DataType::Struct(fields), DataType::Struct(_)) => {
            let st: &StructArray = array.as_struct();
            for (field, child) in fields.iter().zip(st.columns()) {
                let child_path = format!("{path}.{}", field.name());
                validate_legacy_field_array(child.as_ref(), field, &child_path)?;
            }
        }
        (DataType::List(item), DataType::List(_)) => {
            let list: &ListArray = array.as_list();
            if !list.is_empty() {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                if end > start {
                    let sliced = list.values().slice(start, end - start);
                    validate_legacy_field_array(sliced.as_ref(), item, &format!("{path}[]"))?;
                }
            }
        }
        (DataType::LargeList(item), DataType::LargeList(_)) => {
            let list: &LargeListArray = array.as_list();
            if !list.is_empty() {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                if end > start {
                    let sliced = list.values().slice(start, end - start);
                    validate_legacy_field_array(sliced.as_ref(), item, &format!("{path}[]"))?;
                }
            }
        }
        (DataType::FixedSizeList(item, _), DataType::FixedSizeList(_, _)) => {
            let list: &FixedSizeListArray = array.as_fixed_size_list();
            if !list.is_empty() {
                validate_legacy_field_array(list.values().as_ref(), item, &format!("{path}[]"))?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn check_legacy_empty_binary_like(
    array: &dyn Array,
    target_type: &DataType,
    path: &str,
) -> Result<(), Failure> {
    match array.data_type() {
        DataType::Utf8 => {
            let a = array.as_string::<i32>();
            for i in 0..a.len() {
                if !a.is_null(i) && a.value(i).is_empty() {
                    return Err(legacy_empty_error(path, target_type));
                }
            }
        }
        DataType::LargeUtf8 => {
            let a = array.as_string::<i64>();
            for i in 0..a.len() {
                if !a.is_null(i) && a.value(i).is_empty() {
                    return Err(legacy_empty_error(path, target_type));
                }
            }
        }
        DataType::Binary => {
            let a = array.as_binary::<i32>();
            for i in 0..a.len() {
                if !a.is_null(i) && a.value(i).is_empty() {
                    return Err(legacy_empty_error(path, target_type));
                }
            }
        }
        DataType::LargeBinary => {
            let a = array.as_binary::<i64>();
            for i in 0..a.len() {
                if !a.is_null(i) && a.value(i).is_empty() {
                    return Err(legacy_empty_error(path, target_type));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Rejects literal update values that Lance legacy format (0.1) would drop or corrupt.
pub(crate) fn validate_legacy_literal_update(
    value: &Value,
    field: &Field,
    path: &str,
) -> Result<(), Failure> {
    if value.is_null() {
        if !legacy_supports_nulls(field.data_type()) {
            return Err(legacy_null_error(path, field.data_type()));
        }
        return Ok(());
    }
    if field.is_nullable()
        && matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        )
        && value.as_str().is_some_and(str::is_empty)
    {
        return Err(legacy_empty_error(path, field.data_type()));
    }
    match (field.data_type(), value) {
        (DataType::Struct(fields), Value::Object(map)) => {
            for child in fields {
                if let Some(child_val) = map.get(child.name()) {
                    let child_path = format!("{path}.{}", child.name());
                    validate_legacy_literal_update(child_val, child, &child_path)?;
                }
            }
        }
        (
            DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _),
            Value::Array(items),
        ) => {
            let item_path = format!("{path}[]");
            for elem in items {
                validate_legacy_literal_update(elem, item, &item_path)?;
            }
        }
        _ => {}
    }
    Ok(())
}
