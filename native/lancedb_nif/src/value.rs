//! Stored-field type predicates and Arrow-to-SQL literal formatting for updates.
use crate::error::Failure;
use arrow_array::{cast::AsArray, types::*, Array};
use arrow_schema::{DataType, TimeUnit};

pub(crate) fn supported_field_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::FixedSizeBinary(_)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::Date32
        | DataType::Date64
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Boolean
        | DataType::Timestamp(_, _) => true,
        DataType::FixedSizeList(item, dim) => *dim > 0 && vector_element_type(item.data_type()),
        DataType::List(item) | DataType::LargeList(item) | DataType::Map(item, false) => {
            supported_field_type(item.data_type())
        }
        DataType::Dictionary(key, value) => {
            key.is_integer() && crate::extended_value::dictionary_value_type(value)
        }
        DataType::Struct(fields) => {
            !fields.is_empty()
                && fields
                    .iter()
                    .all(|field| supported_field_type(field.data_type()))
        }
        _ => false,
    }
}

/// Format an already-decoded, schema-validated Arrow element as a typed SQL literal.
pub(crate) fn sql_literal_from_array(
    array: &dyn Array,
    index: usize,
    data_type: &DataType,
) -> Result<String, Failure> {
    if array.is_null(index) {
        return typed_cast("NULL", data_type);
    }
    if matches!(
        data_type,
        DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) if *scale < 0
    ) {
        return Err(Failure::new(
            "unsupported",
            "Arrow 59 cannot cast negative-scale decimal SQL literals; use upsert or merge with complete rows",
        ));
    }
    let expression: String = match data_type {
        DataType::Boolean => {
            if array.as_boolean().value(index) {
                "true".into()
            } else {
                "false".into()
            }
        }
        DataType::Int8 => quote(&array.as_primitive::<Int8Type>().value(index).to_string()),
        DataType::Int16 => quote(&array.as_primitive::<Int16Type>().value(index).to_string()),
        DataType::Int32 => quote(&array.as_primitive::<Int32Type>().value(index).to_string()),
        DataType::Int64 => quote(&array.as_primitive::<Int64Type>().value(index).to_string()),
        DataType::UInt8 => quote(&array.as_primitive::<UInt8Type>().value(index).to_string()),
        DataType::UInt16 => quote(&array.as_primitive::<UInt16Type>().value(index).to_string()),
        DataType::UInt32 => quote(&array.as_primitive::<UInt32Type>().value(index).to_string()),
        DataType::UInt64 => quote(&array.as_primitive::<UInt64Type>().value(index).to_string()),
        DataType::Float16 => {
            format!(
                "{:?}",
                f32::from(array.as_primitive::<Float16Type>().value(index))
            )
        }
        DataType::Float32 => format!("{:?}", array.as_primitive::<Float32Type>().value(index)),
        DataType::Float64 => format!("{:?}", array.as_primitive::<Float64Type>().value(index)),
        DataType::Utf8 => quote(array.as_string::<i32>().value(index)),
        DataType::LargeUtf8 => quote(array.as_string::<i64>().value(index)),
        DataType::Binary => hex_decode_sql(array.as_binary::<i32>().value(index)),
        DataType::LargeBinary => hex_decode_sql(array.as_binary::<i64>().value(index)),
        DataType::FixedSizeBinary(_) => hex_decode_sql(array.as_fixed_size_binary().value(index)),
        DataType::Decimal128(_, _) => quote(
            &array
                .as_primitive::<Decimal128Type>()
                .value_as_string(index),
        ),
        DataType::Decimal256(_, _) => quote(
            &array
                .as_primitive::<Decimal256Type>()
                .value_as_string(index),
        ),
        DataType::Time32(TimeUnit::Second) => {
            int32_cast_sql(array.as_primitive::<Time32SecondType>().value(index))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            int32_cast_sql(array.as_primitive::<Time32MillisecondType>().value(index))
        }
        // Cast epoch integers directly: casting a timezone-free timestamp to a
        // zoned timestamp would reinterpret it as local time and shift the instant.
        DataType::Date32 => {
            int64_cast_sql(i64::from(array.as_primitive::<Date32Type>().value(index)))
        }
        DataType::Date64 => int64_cast_sql(array.as_primitive::<Date64Type>().value(index)),
        DataType::Time64(TimeUnit::Microsecond) => {
            int64_cast_sql(array.as_primitive::<Time64MicrosecondType>().value(index))
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            int64_cast_sql(array.as_primitive::<Time64NanosecondType>().value(index))
        }
        DataType::Duration(TimeUnit::Second) => {
            int64_cast_sql(array.as_primitive::<DurationSecondType>().value(index))
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            int64_cast_sql(array.as_primitive::<DurationMillisecondType>().value(index))
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            int64_cast_sql(array.as_primitive::<DurationMicrosecondType>().value(index))
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            int64_cast_sql(array.as_primitive::<DurationNanosecondType>().value(index))
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            int64_cast_sql(array.as_primitive::<TimestampSecondType>().value(index))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => int64_cast_sql(
            array
                .as_primitive::<TimestampMillisecondType>()
                .value(index),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, _) => int64_cast_sql(
            array
                .as_primitive::<TimestampMicrosecondType>()
                .value(index),
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            int64_cast_sql(array.as_primitive::<TimestampNanosecondType>().value(index))
        }
        DataType::Dictionary(key_type, value_type) => {
            let dict = array.as_any_dictionary();
            let value_index = dictionary_key_index(dict.keys(), key_type, index)?;
            sql_literal_from_array(dict.values().as_ref(), value_index, value_type)?
        }
        DataType::Map(_, _) => {
            return Err(
                "Map literal updates are unsupported by the SQL type cast; use upsert or merge with complete rows"
                    .into(),
            );
        }
        DataType::List(item) => {
            let slice = array.as_list::<i32>().value(index);
            format_list_sql(slice.as_ref(), item.data_type())?
        }
        DataType::LargeList(item) => {
            let slice = array.as_list::<i64>().value(index);
            format_list_sql(slice.as_ref(), item.data_type())?
        }
        DataType::FixedSizeList(item, _) => {
            let slice = array.as_fixed_size_list().value(index);
            format_list_sql(slice.as_ref(), item.data_type())?
        }
        DataType::Struct(fields) => {
            if fields.iter().any(|field| !field.is_nullable()) {
                return Err(
                    "SQL literals cannot cast non-null structs to required child fields; use Table.upsert or Table.merge with complete records"
                        .into(),
                );
            }
            let struct_array = array.as_struct();
            let mut arguments = Vec::with_capacity(fields.len() * 2);
            for (field, column) in fields.iter().zip(struct_array.columns()) {
                arguments.push(quote(field.name()));
                arguments.push(sql_literal_from_array(
                    column.as_ref(),
                    index,
                    field.data_type(),
                )?);
            }
            format!("named_struct({})", arguments.join(","))
        }
        other => {
            return Err(Failure::new(
                "unsupported",
                format!("Unsupported SQL literal type: {other:?}"),
            ));
        }
    };
    typed_cast(&expression, data_type)
}

fn dictionary_key_index(
    keys: &dyn Array,
    key_type: &DataType,
    index: usize,
) -> Result<usize, Failure> {
    let raw: i128 = match key_type {
        DataType::Int8 => i128::from(keys.as_primitive::<Int8Type>().value(index)),
        DataType::Int16 => i128::from(keys.as_primitive::<Int16Type>().value(index)),
        DataType::Int32 => i128::from(keys.as_primitive::<Int32Type>().value(index)),
        DataType::Int64 => i128::from(keys.as_primitive::<Int64Type>().value(index)),
        DataType::UInt8 => i128::from(keys.as_primitive::<UInt8Type>().value(index)),
        DataType::UInt16 => i128::from(keys.as_primitive::<UInt16Type>().value(index)),
        DataType::UInt32 => i128::from(keys.as_primitive::<UInt32Type>().value(index)),
        DataType::UInt64 => i128::from(keys.as_primitive::<UInt64Type>().value(index)),
        other => {
            return Err(Failure::new(
                "unsupported",
                format!("Unsupported dictionary key type: {other:?}"),
            ));
        }
    };
    usize::try_from(raw).map_err(|_| Failure::from("Invalid dictionary key index"))
}

fn format_list_sql(values: &dyn Array, item_type: &DataType) -> Result<String, Failure> {
    let expressions = (0..values.len())
        .map(|i| sql_literal_from_array(values, i, item_type))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(format!("make_array({})", expressions.join(",")))
}

fn hex_decode_sql(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    format!("decode({}, 'hex')", quote(&hex))
}

fn int32_cast_sql(value: i32) -> String {
    format!("arrow_cast({}, 'Int32')", quote(&value.to_string()))
}

fn int64_cast_sql(value: i64) -> String {
    format!("arrow_cast({}, 'Int64')", quote(&value.to_string()))
}

fn typed_cast(expression: &str, data_type: &DataType) -> Result<String, Failure> {
    let description = data_type.to_string();
    crate::compat::storage::validate_cast_type(data_type)?;
    Ok(format!("arrow_cast({expression}, {})", quote(&description)))
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

pub(crate) fn vector_element_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::UInt8
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BinaryArray, BooleanArray, Decimal128Array, Float32Array, Int64Array, StringArray,
        StructArray,
    };
    use arrow_schema::Field;
    use std::sync::Arc;

    #[test]
    fn supported_field_type_matches_storage_contract() {
        for data_type in [
            DataType::Utf8,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Boolean,
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
        ] {
            assert!(supported_field_type(&data_type));
        }
        assert!(!supported_field_type(&DataType::Null));
    }

    #[test]
    fn sql_literal_from_array_formats_scalars_nulls_and_guards() {
        let s = StringArray::from(vec![Some("o'hare"), None]);
        assert_eq!(
            sql_literal_from_array(&s, 0, &DataType::Utf8).unwrap(),
            "arrow_cast('o''hare', 'Utf8')"
        );
        assert_eq!(
            sql_literal_from_array(&s, 1, &DataType::Utf8).unwrap(),
            "arrow_cast(NULL, 'Utf8')"
        );

        let b = BinaryArray::from(vec![Some(&[0x00u8, 0xff][..])]);
        assert_eq!(
            sql_literal_from_array(&b, 0, &DataType::Binary).unwrap(),
            "arrow_cast(decode('00ff', 'hex'), 'Binary')"
        );

        let flag = BooleanArray::from(vec![Some(true)]);
        assert_eq!(
            sql_literal_from_array(&flag, 0, &DataType::Boolean).unwrap(),
            "arrow_cast(true, 'Boolean')"
        );

        let num = Int64Array::from(vec![Some(-42)]);
        assert_eq!(
            sql_literal_from_array(&num, 0, &DataType::Int64).unwrap(),
            "arrow_cast('-42', 'Int64')"
        );

        let flt = Float32Array::from(vec![Some(0.1_f32)]);
        assert_eq!(
            sql_literal_from_array(&flt, 0, &DataType::Float32).unwrap(),
            "arrow_cast(0.1, 'Float32')"
        );

        let dec = Decimal128Array::from(vec![Some(12345)])
            .with_precision_and_scale(10, 2)
            .unwrap();
        assert_eq!(
            sql_literal_from_array(&dec, 0, dec.data_type()).unwrap(),
            "arrow_cast('123.45', 'Decimal128(10, 2)')"
        );

        let neg_scale = Decimal128Array::from(vec![Some(12), None])
            .with_precision_and_scale(10, -2)
            .unwrap();
        assert_eq!(
            sql_literal_from_array(&neg_scale, 0, neg_scale.data_type())
                .unwrap_err()
                .kind,
            "unsupported"
        );
        assert!(sql_literal_from_array(&neg_scale, 1, neg_scale.data_type()).is_ok());

        let req_struct = StructArray::from(vec![(
            Arc::new(Field::new("req", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef,
        )]);
        assert!(sql_literal_from_array(&req_struct, 0, req_struct.data_type()).is_err());
    }
}
