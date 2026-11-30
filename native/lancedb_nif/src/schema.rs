use crate::error::Failure;
pub(crate) mod definition;
pub(crate) mod storage;
use definition::TypeDefinition;

use crate::resources::TableResource;
use lancedb::query::{ExecutableQuery, QueryBase, Select};
use rustler::{Atom, Env, ResourceArc, Term};

pub(crate) fn schema_json(schema: &arrow_schema::Schema) -> String {
    let fields: Vec<definition::FieldDefinition> = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().into())
        .collect();
    serde_json::json!({"fields": fields, "metadata": schema.metadata()}).to_string()
}

#[rustler::nif]
fn get_schema_json(
    env: Env<'_>,
    table_res: ResourceArc<TableResource>,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    crate::request::read(env, reference, async move {
        match table_res.table.schema().await {
            Ok(schema) => Ok(schema_json(schema.as_ref())),
            Err(e) => {
                let message = format!("Failed to get schema: {e}");
                Err(Failure::from_error(e).context(message))
            }
        }
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn add_columns(
    env: Env<'_>,
    table_res: ResourceArc<TableResource>,
    expressions: Vec<(String, String)>,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    crate::request::write(env, reference, move |permit| async move {
        let _permit = permit;
        add_columns_impl(table_res, expressions)
            .await
            .map(crate::wire::Version)
            .map_err(Failure::before_write)
    })
}

async fn add_columns_impl(
    table_res: ResourceArc<TableResource>,
    expressions: Vec<(String, String)>,
) -> Result<u64, Failure> {
    table_res.ensure_mutable()?;
    let schema = table_res
        .table
        .schema()
        .await
        .map_err(Failure::from_error)?;
    for (name, _) in &expressions {
        if schema.field_with_name(name).is_ok() {
            return Err(format!("Column '{name}' already exists").into());
        }
    }
    // Plan expressions first so we never commit types that add/upsert cannot encode.
    // The scanner needs a physical column even when every new expression
    // is a constant. Include an existing field with a quoted identifier.
    let anchor = schema.fields().first().ok_or("Table has no columns")?;
    let mut projection = expressions.clone();
    projection.push((
        anchor.name().clone(),
        format!("`{}`", anchor.name().replace('`', "``")),
    ));
    let planned = table_res
        .table
        .query()
        .select(Select::Dynamic(projection))
        .limit(1)
        .execute()
        .await
        .map_err(|e| {
            let message = format!("Invalid column expressions: {e}");
            Failure::from_error(e).context(message)
        })?;
    let planned_schema = planned.schema();
    let fields = expressions
        .iter()
        .map(|(name, _)| {
            planned_schema
                .field_with_name(name)
                .cloned()
                .map_err(Failure::from_error)
        })
        .collect::<Result<Vec<_>, _>>()?;
    storage::StorageSchema::prepare(std::sync::Arc::new(arrow_schema::Schema::new(fields)))?;
    drop(planned);
    crate::compat::storage::ensure_v2_table(&table_res.table).await?;
    table_res
        .table
        .add_columns()
        .transform(lancedb::table::NewColumnTransform::SqlExpressions(
            expressions,
        ))
        .execute()
        .await
        .map(|result| result.version)
        .map_err(|e| {
            let message = format!("Failed to add columns: {e}");
            Failure::write_error(e).context(message)
        })
}

#[derive(serde::Deserialize)]
struct Alteration {
    path: String,
    rename: Option<String>,
    nullable: Option<bool>,
    r#type: Option<TypeDefinition>,
}

// Canonical paths catch quoted aliases and overlapping edits before SDK mutation.
fn paths(schema: &lance::datatypes::Schema, names: &[String]) -> Result<Vec<Vec<String>>, Failure> {
    let mut paths: Vec<Vec<String>> = Vec::new();
    for name in names {
        let path = lance::datatypes::parse_field_path(name).map_err(Failure::from_error)?;
        schema
            .field(name)
            .ok_or_else(|| format!("Column '{name}' does not exist"))?;
        if paths
            .iter()
            .any(|existing| existing.starts_with(&path) || path.starts_with(existing))
        {
            return Err("Column changes must not contain duplicate or overlapping paths; use separate operations".into());
        }
        paths.push(path);
    }
    Ok(paths)
}

fn validate_renames(
    schema: &lance::datatypes::Schema,
    changes: &[Alteration],
    paths: &[Vec<String>],
) -> Result<(), Failure> {
    let mut destinations = std::collections::HashSet::new();
    for (change, path) in changes.iter().zip(paths) {
        if let Some(rename) = &change.rename {
            let (leaf, parent) = path.split_last().ok_or("Empty field path")?;
            let mut siblings = &schema.fields;
            for name in parent {
                siblings = &siblings
                    .iter()
                    .find(|field| &field.name == name)
                    .ok_or("Missing parent field")?
                    .children;
            }
            let mut destination = parent.to_vec();
            destination.push(rename.clone());
            if (rename != leaf && siblings.iter().any(|field| &field.name == rename))
                || !destinations.insert(destination.clone())
            {
                return Err(format!(
                    "Column name '{}' already exists or is used twice",
                    destination.join(".")
                )
                .into());
            }
        }
    }
    Ok(())
}

#[rustler::nif]
fn alter_columns(
    env: Env<'_>,
    table_res: ResourceArc<TableResource>,
    changes_json: String,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    crate::request::write(env, reference, move |permit| async move {
        let _permit = permit;
        alter_columns_impl(table_res, changes_json)
            .await
            .map(crate::wire::Version)
            .map_err(Failure::before_write)
    })
}

async fn alter_columns_impl(
    table_res: ResourceArc<TableResource>,
    changes_json: String,
) -> Result<u64, Failure> {
    table_res.ensure_mutable()?;
    crate::compat::storage::ensure_v2_table(&table_res.table).await?;
    let changes: Vec<Alteration> =
        serde_json::from_str(&changes_json).map_err(Failure::from_error)?;

    let arrow = table_res
        .table
        .schema()
        .await
        .map_err(Failure::from_error)?;
    let schema = lance::datatypes::Schema::try_from(arrow.as_ref()).map_err(Failure::from_error)?;
    let names: Vec<_> = changes.iter().map(|change| change.path.clone()).collect();
    let paths = paths(&schema, &names)?;
    validate_renames(&schema, &changes, &paths)?;
    let mut float_checks: Vec<(String, arrow_schema::DataType)> = Vec::new();
    let changes: Vec<_> = changes
        .into_iter()
        .map(|change| {
            let data_type = change
                .r#type
                .map(|definition| {
                    let field = schema.field(&change.path).ok_or("Missing cast field")?;
                    let target = storage::prepare_cast(field, definition.into_arrow()?)?;
                    let source = arrow_schema::Field::from(field);
                    if needs_float_finite_check(source.data_type(), &target) {
                        float_checks.push((change.path.clone(), target.clone()));
                    }
                    Ok::<_, Failure>(target)
                })
                .transpose()?;
            Ok(lancedb::table::ColumnAlteration {
                path: change.path,
                rename: change.rename,
                nullable: change.nullable,
                data_type,
            })
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    if !float_checks.is_empty() {
        validate_narrowing_float_casts(&table_res.table, &arrow, &float_checks).await?;
    }
    table_res
        .table
        .alter_columns(&changes)
        .await
        .map(|result| result.version)
        .map_err(|e| {
            let message = format!("Failed to alter columns: {e}");
            Failure::write_error(e).context(message)
        })
}

fn needs_float_finite_check(from: &arrow_schema::DataType, to: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType;

    match (from, to) {
        (
            DataType::Float64 | DataType::Decimal128(_, _) | DataType::Decimal256(_, _),
            DataType::Float32,
        ) => true,
        (
            DataType::Utf8 | DataType::LargeUtf8,
            DataType::Float16 | DataType::Float32 | DataType::Float64,
        ) => true,
        (src, DataType::Float16)
            if !matches!(
                src,
                DataType::Float16
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::UInt8
                    | DataType::Boolean
                    | DataType::Null
            ) =>
        {
            true
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::FixedSizeList(a, _), DataType::FixedSizeList(b, _))
        | (DataType::Map(a, _), DataType::Map(b, _)) => {
            needs_float_finite_check(a.data_type(), b.data_type())
        }
        (DataType::Dictionary(_, a), DataType::Dictionary(_, b)) => {
            needs_float_finite_check(a.as_ref(), b.as_ref())
        }
        (DataType::Struct(a), DataType::Struct(b)) => a
            .iter()
            .zip(b.iter())
            .any(|(fa, fb)| needs_float_finite_check(fa.data_type(), fb.data_type())),
        _ => false,
    }
}

async fn validate_narrowing_float_casts(
    table: &lancedb::Table,
    schema: &arrow_schema::Schema,
    checks: &[(String, arrow_schema::DataType)],
) -> Result<(), Failure> {
    use futures::TryStreamExt;

    let mut projection = Vec::with_capacity(checks.len());
    let mut aliases = Vec::with_capacity(checks.len());
    for (index, (path, target)) in checks.iter().enumerate() {
        let mut alias = format!("__lancedb_cast_check_{index}");
        while schema.field_with_name(&alias).is_ok() {
            alias.push('_');
        }
        projection.push((
            alias.clone(),
            lance::datatypes::escape_field_path_for_project(path),
        ));
        aliases.push((alias, path.as_str(), target));
    }
    let mut stream = table
        .query()
        .select(Select::Dynamic(projection))
        .execute()
        .await
        .map_err(Failure::from_error)?;
    while let Some(batch) = stream.try_next().await.map_err(Failure::from_error)? {
        for (alias, path, target) in &aliases {
            let col = batch
                .column_by_name(alias)
                .ok_or("Missing cast validation column")?;
            let casted = arrow_cast::cast(col.as_ref(), target).map_err(Failure::from_error)?;
            validate_finite_floats(casted.as_ref(), path, target)?;
        }
    }
    Ok(())
}

fn validate_finite_floats(
    array: &dyn arrow_array::Array,
    path: &str,
    target: &arrow_schema::DataType,
) -> Result<(), Failure> {
    use arrow_array::{cast::AsArray, types::*, Array};
    use arrow_schema::DataType;

    let overflow = || {
        Failure::new(
            "invalid_data",
            format!("Casting '{path}' to {target} overflows finite values to non-finite floats"),
        )
    };
    match array.data_type() {
        DataType::Float16 => {
            let a = array.as_primitive::<Float16Type>();
            for i in 0..a.len() {
                if !a.is_null(i) && !a.value(i).is_finite() {
                    return Err(overflow());
                }
            }
        }
        DataType::Float32 => {
            let a = array.as_primitive::<Float32Type>();
            for i in 0..a.len() {
                if !a.is_null(i) && !a.value(i).is_finite() {
                    return Err(overflow());
                }
            }
        }
        DataType::Float64 => {
            let a = array.as_primitive::<Float64Type>();
            for i in 0..a.len() {
                if !a.is_null(i) && !a.value(i).is_finite() {
                    return Err(overflow());
                }
            }
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            for i in 0..list.len() {
                if !list.is_null(i) {
                    let start = offsets[i] as usize;
                    let end = offsets[i + 1] as usize;
                    if end > start {
                        validate_finite_floats(
                            list.values().slice(start, end - start).as_ref(),
                            path,
                            target,
                        )?;
                    }
                }
            }
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = list.value_offsets();
            for i in 0..list.len() {
                if !list.is_null(i) {
                    let start = offsets[i] as usize;
                    let end = offsets[i + 1] as usize;
                    if end > start {
                        validate_finite_floats(
                            list.values().slice(start, end - start).as_ref(),
                            path,
                            target,
                        )?;
                    }
                }
            }
        }
        DataType::FixedSizeList(_, size) => {
            let list = array.as_fixed_size_list();
            let stride = usize::try_from(*size).unwrap_or(0);
            if stride > 0 {
                for i in 0..list.len() {
                    if !list.is_null(i) {
                        validate_finite_floats(
                            list.values().slice(i * stride, stride).as_ref(),
                            path,
                            target,
                        )?;
                    }
                }
            }
        }
        DataType::Struct(_) => {
            let st = array.as_struct();
            if st.null_count() == 0 {
                for col in st.columns() {
                    validate_finite_floats(col.as_ref(), path, target)?;
                }
            } else {
                for i in 0..st.len() {
                    if !st.is_null(i) {
                        for col in st.columns() {
                            validate_finite_floats(col.slice(i, 1).as_ref(), path, target)?;
                        }
                    }
                }
            }
        }
        DataType::Dictionary(_, _) => {
            let unpacked = arrow_cast::cast(
                array,
                match array.data_type() {
                    DataType::Dictionary(_, v) => v.as_ref(),
                    _ => unreachable!(),
                },
            )
            .map_err(Failure::from_error)?;
            validate_finite_floats(unpacked.as_ref(), path, target)?;
        }
        _ => {}
    }
    Ok(())
}

#[rustler::nif(schedule = "DirtyCpu")]
fn drop_columns(
    env: Env<'_>,
    table_res: ResourceArc<TableResource>,
    columns: Vec<String>,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    crate::request::write(env, reference, move |permit| async move {
        let _permit = permit;
        drop_columns_impl(table_res, columns)
            .await
            .map(crate::wire::Version)
            .map_err(Failure::before_write)
    })
}

async fn drop_columns_impl(
    table_res: ResourceArc<TableResource>,
    columns: Vec<String>,
) -> Result<u64, Failure> {
    table_res.ensure_mutable()?;
    let arrow = table_res
        .table
        .schema()
        .await
        .map_err(Failure::from_error)?;
    let schema = lance::datatypes::Schema::try_from(arrow.as_ref()).map_err(Failure::from_error)?;
    paths(&schema, &columns)?;
    let removed = schema.project(&columns).map_err(Failure::from_error)?;
    let remaining = schema.exclude(removed).map_err(Failure::from_error)?;
    if remaining.fields.is_empty() {
        return Err("At least one table column must remain".into());
    }
    storage::StorageSchema::prepare(std::sync::Arc::new(arrow_schema::Schema::from(&remaining)))?;
    let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
    table_res
        .table
        .drop_columns(&columns)
        .await
        .map(|result| result.version)
        .map_err(|e| {
            let message = format!("Failed to drop columns: {e}");
            Failure::write_error(e).context(message)
        })
}
