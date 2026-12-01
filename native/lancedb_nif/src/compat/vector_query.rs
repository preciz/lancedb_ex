//! SDK 0.42 restricts VectorQuery builders to Float32 and batch planning
//! downcasts every floating query to Float32. Keep the native builder and
//! shared scan for Float32, while substituting typed Float16/Float64/UInt8
//! query vectors and planning Float16/Float64 batches independently.
use arrow_array::ArrayRef;
use arrow_schema::{DataType, Schema};
use futures::{future::try_join_all, TryStreamExt};
use lance_datafusion::exec::{analyze_plan, execute_plan};
use lancedb::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use lancedb::datafusion::{
    common::ScalarValue,
    physical_plan::{
        displayable,
        expressions::{Column, Literal},
        projection::ProjectionExec,
        union::UnionExec,
        ExecutionPlan, PhysicalExpr,
    },
};
use lancedb::query::{ExecutableQuery, QueryExecutionOptions, VectorQuery};
use lancedb::table::{BaseTable, Table};
use std::sync::Arc;

pub(crate) struct Query {
    query: VectorQuery,
    typed_vectors: Option<Vec<ArrayRef>>,
    table: Option<Arc<dyn BaseTable>>,
    split_batch: bool,
}

impl Query {
    pub(crate) fn new(
        table: &Table,
        query: VectorQuery,
        typed_vectors: Option<Vec<ArrayRef>>,
        batch: bool,
    ) -> Self {
        let split_batch = batch
            && typed_vectors.as_ref().is_some_and(|vectors| {
                vectors.len() > 1
                    && matches!(
                        vectors[0].data_type(),
                        DataType::Float16 | DataType::Float64
                    )
            });
        let base_table = typed_vectors.is_some().then(|| table.base_table().clone());
        Self {
            query,
            typed_vectors,
            table: base_table,
            split_batch,
        }
    }
}

impl ExecutableQuery for Query {
    async fn create_plan(
        &self,
        options: QueryExecutionOptions,
    ) -> lancedb::Result<Arc<dyn ExecutionPlan>> {
        let (Some(table), Some(vectors)) = (&self.table, &self.typed_vectors) else {
            return self.query.create_plan(options).await;
        };
        let mut request = self.query.current_request().clone();
        if !self.split_batch {
            request.query_vector = vectors.clone();
            return table
                .create_plan(
                    &lancedb::table::query::AnyQuery::VectorQuery(request),
                    options,
                )
                .await;
        }
        let plans = try_join_all(vectors.iter().cloned().map(|vector| {
            let mut request = request.clone();
            request.query_vector = vec![vector];
            let options = options.clone();
            async move {
                table
                    .create_plan(
                        &lancedb::table::query::AnyQuery::VectorQuery(request),
                        options,
                    )
                    .await
            }
        }))
        .await?;
        let plans = plans
            .into_iter()
            .enumerate()
            .map(|(i, plan)| {
                let mut expressions: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![(
                    Arc::new(Literal::new(ScalarValue::Int32(Some(i as i32)))),
                    "query_index".into(),
                )];
                expressions.extend(plan.schema().fields().iter().enumerate().map(|(i, field)| {
                    (
                        Arc::new(Column::new(field.name(), i)) as Arc<dyn PhysicalExpr>,
                        field.name().clone(),
                    )
                }));
                ProjectionExec::try_new(expressions, plan)
                    .map(|plan| Arc::new(plan) as Arc<dyn ExecutionPlan>)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(UnionExec::try_new(plans)?)
    }

    async fn execute_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> lancedb::Result<SendableRecordBatchStream> {
        if self.table.is_none() {
            return self.query.execute_with_options(options).await;
        }
        let plan = self.create_plan(options).await?;
        let physical_schema = plan.schema();
        let convert_json = physical_schema
            .fields()
            .iter()
            .any(|field| lance_arrow::json::has_json_fields(field));
        let schema = if convert_json {
            let fields: Vec<_> = physical_schema
                .fields()
                .iter()
                .map(|field| {
                    if lance_arrow::json::has_json_fields(field) {
                        lance_arrow::json::lance_json_to_arrow_json(field)
                    } else {
                        field.as_ref().clone()
                    }
                })
                .collect();
            Arc::new(Schema::new_with_metadata(
                fields,
                physical_schema.metadata().clone(),
            ))
        } else {
            physical_schema
        };
        let stream = execute_plan(plan, Default::default())?;
        let stream = stream.map_err(lancedb::Error::from).and_then(move |batch| {
            let converted = if convert_json {
                crate::compat::json::mask_unreachable(&batch)
                    .map_err(|err| lancedb::Error::InvalidInput {
                        message: err.message,
                    })
                    .and_then(|masked| {
                        lance_arrow::json::convert_lance_json_to_arrow(&masked)
                            .map_err(|err| lancedb::Error::Arrow { source: err })
                    })
            } else {
                Ok(batch)
            };
            futures::future::ready(converted)
        });
        Ok(Box::pin(SimpleRecordBatchStream { schema, stream }))
    }

    async fn explain_plan(&self, verbose: bool) -> lancedb::Result<String> {
        if self.table.is_none() {
            return self.query.explain_plan(verbose).await;
        }
        let plan = self.create_plan(QueryExecutionOptions::default()).await?;
        let description = displayable(plan.as_ref()).indent(verbose).to_string();
        Ok(description)
    }

    async fn analyze_plan_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> lancedb::Result<String> {
        if self.table.is_none() {
            return self.query.analyze_plan_with_options(options).await;
        }
        let plan = self.create_plan(options).await?;
        Ok(analyze_plan(plan, Default::default()).await?)
    }
}
