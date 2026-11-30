//! Blob inputs use Lance's logical struct; query descriptors remain ordinary structs.
use arrow_schema::{DataType, Field};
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_input_detection_accepts_logical_layouts_and_rejects_descriptors() {
        let field = lancedb::blob("payload", true);
        assert!(is_input(&field));

        let minimal = lance::blob::blob_field("payload", true);
        assert!(is_input(&minimal));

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
