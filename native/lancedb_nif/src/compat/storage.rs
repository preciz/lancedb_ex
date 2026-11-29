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
/// (sentinel offsets) and pure `Null` arrays. Plain-encoded fixed-stride columns, vectors,
/// dictionaries, structs, and lists silently replace nulls with zero/empty values on read.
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

/// Rejects any null values that Lance legacy format (0.1) would silently corrupt on write.
pub(crate) fn validate_legacy_nulls(batch: &RecordBatch) -> Result<(), Failure> {
    let schema = batch.schema();
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        validate_legacy_array(column.as_ref(), field.name())?;
    }
    Ok(())
}

fn validate_legacy_array(array: &dyn Array, path: &str) -> Result<(), Failure> {
    let data_type = array.data_type();
    if !legacy_supports_nulls(data_type) && array.null_count() > 0 {
        return Err(legacy_null_error(path, data_type));
    }
    match data_type {
        DataType::Struct(fields) => {
            let st: &StructArray = array.as_struct();
            for (field, child) in fields.iter().zip(st.columns()) {
                let child_path = format!("{path}.{}", field.name());
                validate_legacy_array(child.as_ref(), &child_path)?;
            }
        }
        DataType::List(_) => {
            let list: &ListArray = array.as_list();
            if !list.is_empty() {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                if end > start {
                    let sliced = list.values().slice(start, end - start);
                    validate_legacy_array(sliced.as_ref(), &format!("{path}[]"))?;
                }
            }
        }
        DataType::LargeList(_) => {
            let list: &LargeListArray = array.as_list();
            if !list.is_empty() {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                if end > start {
                    let sliced = list.values().slice(start, end - start);
                    validate_legacy_array(sliced.as_ref(), &format!("{path}[]"))?;
                }
            }
        }
        DataType::FixedSizeList(_, _) => {
            let list: &FixedSizeListArray = array.as_fixed_size_list();
            if !list.is_empty() {
                validate_legacy_array(list.values().as_ref(), &format!("{path}[]"))?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Rejects literal update values containing nulls that Lance legacy format (0.1) would drop.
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
