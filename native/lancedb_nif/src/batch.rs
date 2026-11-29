//! Arrow-owned batch values and direct Arrow <-> BEAM term conversion.
use crate::{error::Failure, term_codec};
use arrow_array::RecordBatch;
use rustler::{Env, ResourceArc, Term};
use std::panic::{RefUnwindSafe, UnwindSafe};
pub(crate) mod validation;

pub(crate) struct BatchResource {
    pub batch: RecordBatch,
}
impl RefUnwindSafe for BatchResource {}
impl UnwindSafe for BatchResource {}
#[rustler::resource_impl]
impl rustler::Resource for BatchResource {}

#[rustler::nif(schedule = "DirtyCpu")]
fn batch_rows<'a>(env: Env<'a>, batch: ResourceArc<BatchResource>) -> Result<Term<'a>, Failure> {
    term_codec::encode_rows(env, std::slice::from_ref(&batch.batch))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn batch_columns<'a>(
    env: Env<'a>,
    batch: ResourceArc<BatchResource>,
    packed_vectors: bool,
) -> Result<Term<'a>, Failure> {
    term_codec::encode_columns(env, &batch.batch, packed_vectors)
}

#[rustler::nif]
fn batch_size(batch: ResourceArc<BatchResource>) -> usize {
    batch.batch.num_rows()
}

#[rustler::nif(schedule = "DirtyCpu")]
fn batch_schema(batch: ResourceArc<BatchResource>) -> String {
    crate::schema::schema_json(&batch.batch.schema())
}

#[rustler::nif(schedule = "DirtyCpu")]
fn batch_to_ipc<'a>(
    env: Env<'a>,
    batch: ResourceArc<BatchResource>,
) -> Result<rustler::Binary<'a>, Failure> {
    let mut bytes = Vec::new();
    {
        let mut writer =
            arrow::ipc::writer::StreamWriter::try_new(&mut bytes, &batch.batch.schema())
                .map_err(Failure::from_error)?;
        writer.write(&batch.batch).map_err(Failure::from_error)?;
        writer.finish().map_err(Failure::from_error)?;
    }
    let mut binary = rustler::OwnedBinary::new(bytes.len()).ok_or("Cannot allocate IPC binary")?;
    binary.as_mut_slice().copy_from_slice(&bytes);
    Ok(binary.release(env))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn batch_from_ipc(bytes: rustler::Binary<'_>) -> Result<Vec<ResourceArc<BatchResource>>, Failure> {
    let batches = crate::compat::ipc::read_stream(bytes.as_slice())?;
    Ok(batches
        .into_iter()
        .map(|batch| ResourceArc::new(BatchResource { batch }))
        .collect())
}

#[rustler::nif(schedule = "DirtyCpu")]
fn batch_from_terms(
    rows: Term<'_>,
    schema: String,
    metadata: std::collections::HashMap<String, String>,
) -> Result<ResourceArc<BatchResource>, Failure> {
    let schema = crate::schema::definition::explicit_schema(&schema)?;
    let schema = std::sync::Arc::new(schema.as_ref().clone().with_metadata(metadata));
    let batch = term_codec::decode_rows(rows, schema)?;
    Ok(ResourceArc::new(BatchResource { batch }))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn batch_from_columns(
    columns: Term<'_>,
    schema: String,
    metadata: std::collections::HashMap<String, String>,
) -> Result<ResourceArc<BatchResource>, Failure> {
    let schema = crate::schema::definition::explicit_schema(&schema)?;
    let schema = std::sync::Arc::new(schema.as_ref().clone().with_metadata(metadata));
    let batch = term_codec::decode_columns(columns, schema)?;
    Ok(ResourceArc::new(BatchResource { batch }))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn batch_infer(rows: Term<'_>) -> Result<ResourceArc<BatchResource>, Failure> {
    let batch = term_codec::infer_rows(rows)?;
    Ok(ResourceArc::new(BatchResource { batch }))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn schema_validate(schema: String) -> Result<rustler::Atom, Failure> {
    crate::schema::storage::StorageSchema::prepare(crate::schema::definition::explicit_schema(
        &schema,
    )?)?;
    Ok(crate::resources::atoms::ok())
}
