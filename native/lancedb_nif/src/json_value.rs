//! Logical JSON values use Lance's native JSONB encoding, never opaque JSON text columns.
use crate::error::Failure;
use arrow_schema::Field;
use lance_arrow::json::{is_arrow_json_field, is_json_field};
use std::collections::HashMap;

pub(crate) fn is_json(field: &Field) -> bool {
    is_json_field(field) || is_arrow_json_field(field)
}

pub(crate) fn field(
    name: String,
    nullable: bool,
    mut metadata: HashMap<String, String>,
) -> Result<Field, Failure> {
    if metadata
        .get("ARROW:extension:name")
        .is_some_and(|name| name != "lance.json")
    {
        return Err("Conflicting JSON extension metadata".into());
    }
    let field = lance_arrow::json::json_field(&name, nullable);
    metadata.extend(field.metadata().clone());
    Ok(field.with_metadata(metadata))
}
