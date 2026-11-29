//! Blob inputs use Lance's logical struct; query descriptors remain ordinary structs.
use crate::error::Failure;
use arrow_schema::{DataType, Field};
use serde_json::{json, Value};
use std::sync::LazyLock;

pub(crate) const EXTENSION: &str = "ARROW:extension:name";
pub(crate) const NAME: &str = "lance.blob.v2";

static INPUT_TYPE: LazyLock<DataType> =
    LazyLock::new(|| lancedb::blob("", true).data_type().clone());

static MINIMAL_INPUT_TYPE: LazyLock<DataType> = LazyLock::new(|| {
    DataType::Struct(lance_core::datatypes::BLOB_V2_LOGICAL_MINIMAL_FIELDS.clone())
});

pub(crate) fn is_input(field: &Field) -> bool {
    lancedb::blob::is_blob(field)
        && (field.data_type() == &*INPUT_TYPE || field.data_type() == &*MINIMAL_INPUT_TYPE)
}

pub(crate) fn normalize(value: &mut Value, field: &Field) -> Result<(), Failure> {
    let has_range = field.data_type() == &*INPUT_TYPE;
    if value
        .as_object()
        .is_some_and(|map| map.len() == 1 && map.contains_key("__lancedb_binary__"))
    {
        *value = if has_range {
            json!({"data": value.take(), "uri": null, "position": null, "size": null})
        } else {
            json!({"data": value.take(), "uri": null})
        };
    }
    let object = value
        .as_object_mut()
        .ok_or("Blob values must be binaries, nil, or Blob.reference(uri)")?;
    if has_range && object.len() == 2 && object.contains_key("data") && object.contains_key("uri") {
        object.insert("position".into(), Value::Null);
        object.insert("size".into(), Value::Null);
    }
    let valid_shape = if has_range {
        object.len() == 4
            && object.contains_key("data")
            && object.contains_key("uri")
            && object.contains_key("position")
            && object.contains_key("size")
    } else {
        object.len() == 2 && object.contains_key("data") && object.contains_key("uri")
    };
    if !valid_shape {
        return Err("Blob structs must contain data and uri".into());
    }
    if object["data"].is_null() == object["uri"].is_null() {
        return Err(
            "Blob values must supply exactly one of data or uri; use nil for a null blob".into(),
        );
    }
    if !object["uri"].is_null() {
        crate::binary::normalize(&mut object["uri"], &DataType::Utf8)?;
        if !object["uri"]
            .as_str()
            .is_some_and(|uri| !uri.trim().is_empty())
        {
            return Err("Blob URI must be a non-empty UTF-8 string".into());
        }
    }
    if has_range {
        let has_position = !object["position"].is_null();
        let has_size = !object["size"].is_null();
        if has_position != has_size {
            return Err("Blob range must set both position and size".into());
        }
        if has_position {
            if object["uri"].is_null() {
                return Err("Blob range requires a URI".into());
            }
            if object["size"].as_u64().is_none_or(|size| size == 0) {
                return Err("Blob range size must be positive".into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn blob_normalization_is_idempotent_and_preserves_binary_values() {
        let field = lancedb::blob("payload", true);
        let mut value = json!({"__lancedb_binary__": "00ff"});
        crate::value::normalize(&mut value, &field).unwrap();
        assert_eq!(
            value,
            json!({"data":"00ff", "uri":null, "position":null, "size":null})
        );
        crate::value::normalize(&mut value, &field).unwrap();
        assert_eq!(
            value,
            json!({"data":"00ff", "uri":null, "position":null, "size":null})
        );
        assert!(crate::value::normalize(&mut Value::Null, &field).is_ok());

        let legacy = lance::blob::blob_field("payload", true);
        assert!(is_input(&legacy));
        let mut legacy_value = json!({"__lancedb_binary__": "00ff"});
        crate::value::normalize(&mut legacy_value, &legacy).unwrap();
        assert_eq!(legacy_value, json!({"data":"00ff", "uri":null}));

        assert!(!is_input(&Field::new(
            "payload",
            lance_core::datatypes::BLOB_V2_DESC_TYPE.clone(),
            true
        )));
        // Never describe prepared or custom non-nullable range layouts as logical input.
        let prepared = Field::new(
            "payload",
            lance_core::datatypes::BLOB_V2_PREPARED_TYPE.clone(),
            true,
        )
        .with_metadata(field.metadata().clone());
        assert!(!is_input(&prepared));
        let custom_range = Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Field::new("data", DataType::LargeBinary, true),
                    Field::new("uri", DataType::Utf8, true),
                    Field::new("position", DataType::UInt64, false),
                    Field::new("size", DataType::UInt64, false),
                ]
                .into(),
            ),
            true,
        )
        .with_metadata(field.metadata().clone());
        assert!(!is_input(&custom_range));

        let wire = crate::schema::schema_json(&arrow_schema::Schema::new(vec![field]));
        assert!(wire.contains("\"type\":\"blob\""));
        assert!(!wire.contains(EXTENSION));
    }
}
