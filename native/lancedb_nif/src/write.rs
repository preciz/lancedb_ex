use crate::error::Failure;
use crate::resources::TableResource;
use rustler::{env::SavedTerm, Atom, Env, OwnedEnv, ResourceArc, Term};

#[derive(rustler::NifMap)]
struct UpdateResult {
    updated: u64,
    version: u64,
}

#[derive(rustler::NifTaggedEnum)]
// Literal data is decoded directly via term_codec; SQL retains the SDK's expression semantics.
enum UpdateValue<'a> {
    Literal(Term<'a>),
    Sql(String),
}

enum SavedUpdateValue {
    Literal(SavedTerm),
    Sql(String),
}

struct SavedUpdateChanges {
    env: Option<OwnedEnv>,
    changes: Vec<(String, SavedUpdateValue)>,
}

impl SavedUpdateChanges {
    fn from_terms(changes: Vec<(String, UpdateValue<'_>)>) -> Self {
        let mut env: Option<OwnedEnv> = None;
        let mut saved = Vec::with_capacity(changes.len());
        for (column, value) in changes {
            let entry = match value {
                UpdateValue::Sql(expression) => SavedUpdateValue::Sql(expression),
                UpdateValue::Literal(term) => {
                    let owned = env.get_or_insert_with(OwnedEnv::new);
                    SavedUpdateValue::Literal(owned.save(term))
                }
            };
            saved.push((column, entry));
        }
        Self {
            env,
            changes: saved,
        }
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn update_rows<'a>(
    env: Env<'a>,
    table_res: ResourceArc<TableResource>,
    changes: Vec<(String, UpdateValue<'a>)>,
    filter: Option<String>,
    reference: Term<'a>,
) -> Result<Atom, Failure> {
    let saved = SavedUpdateChanges::from_terms(changes);
    crate::request::write(env, reference, move |permit| async move {
        let _permit = permit;
        update_rows_impl(table_res, saved, filter)
            .await
            .map(crate::wire::Counts)
            .map_err(Failure::before_write)
    })
}

async fn update_rows_impl(
    table_res: ResourceArc<TableResource>,
    saved: SavedUpdateChanges,
    filter: Option<String>,
) -> Result<UpdateResult, Failure> {
    table_res.ensure_mutable()?;
    crate::compat::storage::ensure_v2_table(&table_res.table).await?;
    let schema = table_res
        .table
        .schema()
        .await
        .map_err(Failure::from_error)?;
    let mut update = table_res.table.update();
    if let Some(filter) = filter {
        update = update.only_if(filter);
    }
    let mut env = saved.env;
    let mut expressions = Vec::with_capacity(saved.changes.len());
    for (column, value) in saved.changes {
        let field = schema
            .field_with_name(&column)
            .map_err(Failure::from_error)?;
        crate::compat::update::validate(field)?;
        let expression = match value {
            SavedUpdateValue::Sql(expression) => expression,
            SavedUpdateValue::Literal(saved_term) => env
                .as_mut()
                .expect("OwnedEnv allocated for literal values")
                .run(|env| {
                    let array = crate::term_codec::decode_single_value(saved_term.load(env), field)
                        .map_err(|e| {
                            let message = format!("Update value for '{}' {e}", field.name());
                            Failure::from_error(e).context(message)
                        })?;
                    crate::value::sql_literal_from_array(array.as_ref(), 0, field.data_type())
                        .map_err(|e| {
                            let message = format!("Update value for '{}' {e}", field.name());
                            Failure::from_error(e).context(message)
                        })
                })?,
        };
        expressions.push((column, expression));
    }
    drop(env);
    for (column, expression) in expressions {
        update = update.column(column, expression);
    }
    update
        .execute()
        .await
        .map(|result| UpdateResult {
            updated: result.rows_updated,
            version: result.version,
        })
        .map_err(|e| {
            let message = format!("Failed to update rows: {e}");
            Failure::write_error(e).context(message)
        })
}

#[derive(serde::Deserialize)]
pub(crate) struct MergeOptions {
    update: bool,
    update_condition: Option<String>,
    insert: bool,
    delete: bool,
    delete_condition: Option<String>,
    timeout_ms: Option<u64>,
    use_index: bool,
}

#[derive(Clone, rustler::NifMap)]
pub(crate) struct ConditionalMergeResult {
    inserted: u64,
    updated: u64,
    deleted: u64,
    version: u64,
    attempts: u32,
}

#[derive(rustler::NifMap)]
struct DeleteResult {
    deleted: u64,
    version: u64,
}

#[rustler::nif]
fn delete_rows_result(
    env: Env<'_>,
    table: ResourceArc<TableResource>,
    predicate: String,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    crate::request::write(env, reference, move |permit| async move {
        let _permit = permit;
        delete_rows_result_impl(table, predicate)
            .await
            .map(crate::wire::Counts)
            .map_err(Failure::before_write)
    })
}

async fn delete_rows_result_impl(
    table: ResourceArc<TableResource>,
    predicate: String,
) -> Result<DeleteResult, Failure> {
    table.ensure_mutable()?;
    let result = table
        .table
        .delete(&predicate)
        .await
        .map_err(Failure::write_error)?;
    Ok(DeleteResult {
        deleted: result.num_deleted_rows,
        version: result.version,
    })
}

pub(crate) fn merge_builder(
    table: &lancedb::Table,
    keys: &[String],
    options: MergeOptions,
) -> lancedb::table::merge::MergeInsertBuilder {
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut merge = table.merge_insert(&keys);
    if options.update {
        merge.when_matched_update_all(options.update_condition);
    }
    if options.insert {
        merge.when_not_matched_insert_all();
    }
    if options.delete {
        merge.when_not_matched_by_source_delete(options.delete_condition);
    }
    merge.use_index(options.use_index);
    if let Some(ms) = options.timeout_ms {
        merge.timeout(std::time::Duration::from_millis(ms));
    }
    merge
}
impl From<lancedb::table::MergeResult> for ConditionalMergeResult {
    fn from(result: lancedb::table::MergeResult) -> Self {
        Self {
            inserted: result.num_inserted_rows,
            updated: result.num_updated_rows,
            deleted: result.num_deleted_rows,
            version: result.version,
            attempts: result.num_attempts,
        }
    }
}
