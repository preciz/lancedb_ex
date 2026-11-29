//! Keep batch searches and document multivector scoring distinct, even though
//! the SDK chooses between them from the stored column type.
use crate::error::Failure;
use arrow_array::{ArrayRef, Float16Array, Float32Array, Float64Array, UInt8Array};
use arrow_schema::{DataType, Field, Schema};
use lance::datatypes::{format_field_path, Schema as LanceSchema};
use lancedb::query::VectorQuery;
use std::sync::Arc;

#[derive(Default, PartialEq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum SearchMode {
    #[default]
    Single,
    Batch,
    Multivector,
}

impl SearchMode {
    fn name(&self) -> &'static str {
        match self {
            Self::Single => "single-vector",
            Self::Batch => "batch",
            Self::Multivector => "multivector",
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum QueryVector {
    Values(Vec<f64>),
    Packed { packed: String },
}

enum DecodedVector {
    Values(Vec<f64>),
    Packed(Vec<u8>),
}

impl QueryVector {
    fn decode(self) -> Result<DecodedVector, Failure> {
        match self {
            Self::Values(values) => Ok(DecodedVector::Values(values)),
            Self::Packed { packed } => Ok(DecodedVector::Packed(crate::binary::decode(&packed)?)),
        }
    }
}

impl DecodedVector {
    fn matches(&self, dimension: usize, element: &DataType) -> bool {
        match self {
            Self::Values(values) => values.len() == dimension,
            Self::Packed(bytes) => {
                element_byte_width(element).is_some_and(|w| bytes.len() == dimension * w)
            }
        }
    }

    fn describe_against(&self, element: Option<&DataType>) -> String {
        match self {
            Self::Values(values) => format!("dimension {}", values.len()),
            Self::Packed(bytes) => {
                if let Some(width) = element.and_then(element_byte_width) {
                    if bytes.len().is_multiple_of(width) {
                        return format!(
                            "dimension {} ({} bytes)",
                            bytes.len() / width,
                            bytes.len()
                        );
                    }
                }
                format!("{} packed bytes", bytes.len())
            }
        }
    }

    fn into_array(self, data_type: &DataType) -> Result<ArrayRef, Failure> {
        match self {
            Self::Values(values) => query_array(values, data_type),
            Self::Packed(bytes) => query_array_packed(&bytes, data_type),
        }
    }
}

fn element_byte_width(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::UInt8 => Some(1),
        DataType::Float16 => Some(2),
        DataType::Float32 => Some(4),
        DataType::Float64 => Some(8),
        _ => None,
    }
}

#[derive(serde::Deserialize)]
pub(super) struct VectorInput {
    vector: QueryVector,
    #[serde(default)]
    additional_vectors: Vec<QueryVector>,
    #[serde(default)]
    search_mode: SearchMode,
}

impl VectorInput {
    pub(super) fn batch_singleton(&self) -> Option<bool> {
        (self.search_mode == SearchMode::Batch).then_some(self.additional_vectors.is_empty())
    }

    pub(super) async fn prepare(
        self,
        table: &lancedb::Table,
        column: Option<&str>,
        distance: Option<&str>,
    ) -> Result<(VectorQuery, Option<Vec<ArrayRef>>), Failure> {
        let search_mode = self.search_mode;
        let first_vec = self.vector.decode()?;
        let additional = self
            .additional_vectors
            .into_iter()
            .map(QueryVector::decode)
            .collect::<Result<Vec<_>, _>>()?;
        let schema = table.schema().await.map_err(Failure::from_error)?;
        let column = resolve_column(&search_mode, &first_vec, schema.as_ref(), column)?;
        let lance_schema = LanceSchema::try_from(schema.as_ref()).map_err(Failure::from_error)?;
        let field = lance_schema.field(&column).ok_or("Missing vector field")?;
        let stored_type = field.data_type();
        let element = match &stored_type {
            DataType::FixedSizeList(item, _) => item.data_type(),
            DataType::List(item) => match item.data_type() {
                DataType::FixedSizeList(item, _) => item.data_type(),
                _ => return Err("Invalid multivector type".into()),
            },
            _ => return Err("Invalid vector type".into()),
        };
        if (element == &DataType::UInt8) != (distance == Some("hamming")) {
            return Err(
                "uint8 vectors require Hamming distance; Hamming requires uint8 vectors".into(),
            );
        }
        let first = first_vec.into_array(element)?;
        let mut rest = Vec::with_capacity(additional.len());
        for vector in additional {
            rest.push(vector.into_array(element)?);
        }
        if element == &DataType::Float32 {
            let mut query = table
                .query()
                .nearest_to(TypedVector(first))
                .map_err(Failure::from_error)?
                .column(&column);
            for vector in rest {
                query = query
                    .add_query_vector(TypedVector(vector))
                    .map_err(Failure::from_error)?;
            }
            return Ok((query, None));
        }
        // SDK 0.41 rejects non-Float32 vectors in VectorQuery::add_query_vector.
        // Build the request with finite f32 placeholders and substitute the exact
        // typed vectors when planning through compat::vector_query::Query.
        let placeholder = |len: usize| TypedVector(Arc::new(Float32Array::from(vec![0.0; len])));
        let mut query = table
            .query()
            .nearest_to(placeholder(first.len()))
            .map_err(Failure::from_error)?
            .column(&column);
        for vector in &rest {
            query = query
                .add_query_vector(placeholder(vector.len()))
                .map_err(Failure::from_error)?;
        }
        let mut typed = Vec::with_capacity(1 + rest.len());
        typed.push(first);
        typed.extend(rest);
        Ok((query, Some(typed)))
    }
}

fn resolve_column(
    search_mode: &SearchMode,
    vector: &DecodedVector,
    schema: &Schema,
    column: Option<&str>,
) -> Result<String, Failure> {
    if *search_mode == SearchMode::Batch && schema.field_with_name("query_index").is_ok() {
        return Err("Batch search reserves the stored column name query_index".into());
    }
    if let Some(column) = column {
        let schema = LanceSchema::try_from(schema).map_err(Failure::from_error)?;
        let field = schema
            .field(column)
            .ok_or_else(|| format!("Unknown vector column: {column}"))?;
        let (dimension, elem) = column_shape(search_mode, &field.data_type()).ok_or_else(|| {
            format!(
                "Vector column '{column}' has a type incompatible with {} search",
                search_mode.name()
            )
        })?;
        if !vector.matches(dimension, &elem) {
            return Err(dimension_error(vector, &[(column.into(), dimension, elem)]));
        }
        return Ok(column.into());
    }
    let mut candidates = Vec::new();
    for field in schema.fields() {
        collect_candidates(search_mode, field, &mut Vec::new(), &mut candidates);
    }
    let matching: Vec<_> = candidates
        .iter()
        .filter(|(_, dimension, elem)| vector.matches(*dimension, elem))
        .collect();
    match matching.as_slice() {
        [(column, _, _)] => Ok(column.clone()),
        [] if candidates.is_empty() => Err(format!(
            "No vector column has a type compatible with {} search",
            search_mode.name()
        )
        .into()),
        [] => Err(dimension_error(vector, &candidates)),
        _ => Err("Expected exactly one matching vector column; specify vector_column".into()),
    }
}

fn dimension_error(vector: &DecodedVector, candidates: &[(String, usize, DataType)]) -> Failure {
    if let [(column, dimension, elem)] = candidates {
        return format!(
            "Vector column '{column}' expects dimension {dimension}; query has {}",
            vector.describe_against(Some(elem))
        )
        .into();
    }
    let dimensions = candidates
        .iter()
        .map(|(column, dimension, _)| format!("'{column}': {dimension}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "Query vector {} does not match any compatible vector column ({dimensions})",
        vector.describe_against(None)
    )
    .into()
}

fn collect_candidates(
    search_mode: &SearchMode,
    field: &Field,
    path: &mut Vec<String>,
    candidates: &mut Vec<(String, usize, DataType)>,
) {
    path.push(field.name().clone());
    if let Some((dimension, elem)) = column_shape(search_mode, field.data_type()) {
        candidates.push((
            format_field_path(&path.iter().map(String::as_str).collect::<Vec<_>>()),
            dimension,
            elem,
        ));
    } else if let DataType::Struct(fields) = field.data_type() {
        for child in fields {
            collect_candidates(search_mode, child, path, candidates);
        }
    }
    path.pop();
}

fn column_shape(search_mode: &SearchMode, data_type: &DataType) -> Option<(usize, DataType)> {
    let vector = match (data_type, search_mode) {
        (DataType::List(item), SearchMode::Multivector) => item.data_type(),
        (_, SearchMode::Batch | SearchMode::Single) => data_type,
        _ => return None,
    };
    match vector {
        DataType::FixedSizeList(item, dimension)
            if *dimension > 0
                && crate::value::vector_element_type(item.data_type())
                && (*search_mode != SearchMode::Multivector
                    || item.data_type() == &DataType::Float32) =>
        {
            Some((usize::try_from(*dimension).ok()?, item.data_type().clone()))
        }
        _ => None,
    }
}

// nearest_to normally coerces all input to f32. Preserve the stored vector type
// here to avoid losing f64 precision before the scanner sees the query.
struct TypedVector(ArrayRef);
impl lancedb::query::IntoQueryVector for TypedVector {
    fn to_query_vector(self, _: &DataType, _: &str) -> lancedb::Result<ArrayRef> {
        Ok(self.0)
    }
}

fn query_array(values: Vec<f64>, data_type: &DataType) -> Result<ArrayRef, Failure> {
    let field = Field::new("query", data_type.clone(), false);
    for value in &values {
        let mut value = if data_type == &DataType::UInt8 {
            if value.fract() != 0.0 || !(0.0..=255.0).contains(value) {
                return Err("Binary query vectors require integers from 0 through 255".into());
            }
            serde_json::json!(*value as u8)
        } else {
            serde_json::json!(value)
        };
        crate::value::normalize(&mut value, &field)?;
    }
    let array: ArrayRef = Arc::new(Float64Array::from(values));
    arrow_cast::cast(&array, data_type).map_err(Failure::from_error)
}

fn query_array_packed(bytes: &[u8], data_type: &DataType) -> Result<ArrayRef, Failure> {
    match data_type {
        DataType::Float32 => {
            if !bytes.len().is_multiple_of(4) {
                return Err(
                    "Packed float32 query vector byte length must be a multiple of 4".into(),
                );
            }
            let mut out = Vec::with_capacity(bytes.len() / 4);
            for &chunk in bytes.as_chunks::<4>().0 {
                let v = f32::from_ne_bytes(chunk);
                if !v.is_finite() {
                    return Err("Query vector elements must be finite floats".into());
                }
                out.push(v);
            }
            Ok(Arc::new(Float32Array::from(out)))
        }
        DataType::Float64 => {
            if !bytes.len().is_multiple_of(8) {
                return Err(
                    "Packed float64 query vector byte length must be a multiple of 8".into(),
                );
            }
            let mut out = Vec::with_capacity(bytes.len() / 8);
            for &chunk in bytes.as_chunks::<8>().0 {
                let v = f64::from_ne_bytes(chunk);
                if !v.is_finite() {
                    return Err("Query vector elements must be finite floats".into());
                }
                out.push(v);
            }
            Ok(Arc::new(Float64Array::from(out)))
        }
        DataType::Float16 => {
            if !bytes.len().is_multiple_of(2) {
                return Err(
                    "Packed float16 query vector byte length must be a multiple of 2".into(),
                );
            }
            let mut out = Vec::with_capacity(bytes.len() / 2);
            for &chunk in bytes.as_chunks::<2>().0 {
                let v = <arrow_array::types::Float16Type as arrow_array::ArrowPrimitiveType>::Native::from_ne_bytes(chunk);
                if !v.is_finite() {
                    return Err("Query vector elements must be finite floats".into());
                }
                out.push(v);
            }
            Ok(Arc::new(Float16Array::from(out)))
        }
        DataType::UInt8 => Ok(Arc::new(UInt8Array::from(bytes.to_vec()))),
        _ => Err("Unsupported vector element type".into()),
    }
}
