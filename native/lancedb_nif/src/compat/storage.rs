use crate::error::Failure;
use arrow_schema::DataType;
use std::collections::HashMap;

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

fn legacy_storage_error() -> Failure {
    Failure::new(
        "unsupported",
        "Lance legacy storage format (0.1) is unsupported for writes; use data_storage_version \"2.0\" or newer",
    )
}

/// Rejects legacy v1 (`"legacy"` / `"0.1"`) storage version overrides in storage options.
pub(crate) fn reject_legacy_storage_options(
    storage: Option<&HashMap<String, String>>,
) -> Result<(), Failure> {
    if storage
        .and_then(|opts| opts.get("new_table_data_storage_version"))
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "0.1" | "legacy"))
    {
        return Err(legacy_storage_error());
    }
    Ok(())
}

/// Rejects writes into externally opened Lance legacy (0.1) tables.
pub(crate) async fn ensure_v2_table(table: &lancedb::Table) -> Result<(), Failure> {
    if let Some(wrapper) = table.dataset() {
        let dataset = wrapper.get().await.map_err(Failure::from_error)?;
        ensure_v2_dataset(&dataset)?;
    }
    Ok(())
}

pub(crate) fn ensure_v2_dataset(dataset: &lance::Dataset) -> Result<(), Failure> {
    if dataset
        .manifest()
        .data_storage_format
        .lance_file_format()
        .to_manifest_string()
        == "0.1"
    {
        return Err(legacy_storage_error());
    }
    Ok(())
}
