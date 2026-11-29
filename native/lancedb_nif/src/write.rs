use crate::error::Failure;
use crate::resources::TableResource;
use rustler::{Atom, Env, ResourceArc, Term};

#[derive(rustler::NifMap)]
struct UpdateResult {
    updated: u64,
    version: u64,
}

#[derive(rustler::NifTaggedEnum)]
// Literal data is schema-checked; SQL retains the SDK's expression semantics.
enum UpdateValue {
    Literal(String),
    Sql(String),
}

impl UpdateValue {
    fn expression(self, field: &arrow_schema::Field, legacy: bool) -> Result<String, Failure> {
        match self {
            Self::Sql(expression) => Ok(expression),
            Self::Literal(json) => {
                let mut value: serde_json::Value =
                    serde_json::from_str(&json).map_err(Failure::from_error)?;
                crate::value::normalize(&mut value, field).map_err(|e| {
                    let message = format!("Update value for '{}' {e}", field.name());
                    Failure::from_error(e).context(message)
                })?;
                if legacy {
                    crate::compat::storage::validate_legacy_literal_update(
                        &value,
                        field,
                        field.name(),
                    )?;
                }
                crate::value::sql_literal(&value, field.data_type())
            }
        }
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn update_rows(
    env: Env<'_>,
    table_res: ResourceArc<TableResource>,
    changes: Vec<(String, UpdateValue)>,
    filter: Option<String>,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    crate::request::write(env, reference, move |permit| async move {
        let _permit = permit;
        update_rows_impl(table_res, changes, filter)
            .await
            .map(crate::wire::Counts)
            .map_err(Failure::before_write)
    })
}

async fn update_rows_impl(
    table_res: ResourceArc<TableResource>,
    changes: Vec<(String, UpdateValue)>,
    filter: Option<String>,
) -> Result<UpdateResult, Failure> {
    table_res.ensure_mutable()?;
    let schema = table_res
        .table
        .schema()
        .await
        .map_err(Failure::from_error)?;
    let legacy = crate::compat::storage::is_legacy_table(&table_res.table).await?;
    let mut update = table_res.table.update();
    if let Some(filter) = &filter {
        update = update.only_if(filter);
    }
    let mut legacy_sql_checks: Vec<(String, String, arrow_schema::Field)> = Vec::new();
    for (column, value) in changes {
        let field = schema
            .field_with_name(&column)
            .map_err(Failure::from_error)?;
        crate::compat::update::validate(field)?;
        let is_sql = matches!(value, UpdateValue::Sql(_));
        let expression = value.expression(field, legacy)?;
        if legacy && is_sql {
            legacy_sql_checks.push((column.clone(), expression.clone(), field.clone()));
        }
        update = update.column(column, expression);
    }
    if !legacy_sql_checks.is_empty() {
        use futures::TryStreamExt;
        use lancedb::query::{ExecutableQuery, QueryBase, Select};

        let anchor = schema.fields().first().ok_or("Table has no columns")?;
        let mut projection: Vec<(String, String)> = Vec::with_capacity(legacy_sql_checks.len() + 1);
        let mut aliases: Vec<(String, arrow_schema::Field)> =
            Vec::with_capacity(legacy_sql_checks.len());
        for (index, (_col, expr, field)) in legacy_sql_checks.into_iter().enumerate() {
            let mut alias = format!("__lancedb_legacy_update_{index}");
            while schema.field_with_name(&alias).is_ok() {
                alias.push('_');
            }
            projection.push((alias.clone(), expr));
            aliases.push((alias, field));
        }
        projection.push((
            anchor.name().clone(),
            format!("`{}`", anchor.name().replace('`', "``")),
        ));
        let mut preview = table_res.table.query().select(Select::Dynamic(projection));
        if let Some(filter) = &filter {
            preview = preview.only_if(filter);
        }
        let mut stream = preview.execute().await.map_err(Failure::from_error)?;
        while let Some(batch) = stream.try_next().await.map_err(Failure::from_error)? {
            for (alias, target_field) in &aliases {
                let col = batch
                    .column_by_name(alias)
                    .ok_or("Missing evaluated SQL update column")?;
                crate::compat::storage::validate_legacy_field_array(
                    col.as_ref(),
                    target_field,
                    target_field.name(),
                )?;
            }
        }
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
