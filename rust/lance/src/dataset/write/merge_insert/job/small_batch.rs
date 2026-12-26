// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::sync::{Arc, atomic::AtomicU64};

use arrow_schema::DataType;
use datafusion::{
    catalog::TableProvider,
    common::NullEquality,
    datasource::MemTable,
    logical_expr::JoinType,
    physical_optimizer::{PhysicalOptimizerRule, ensure_coop::EnsureCooperative},
    physical_plan::{
        ExecutionPlan, PhysicalExpr,
        coalesce_partitions::CoalescePartitionsExec,
        joins::{HashJoinExec, PartitionMode},
        projection::ProjectionExec,
    },
};
use datafusion_physical_expr::expressions::{Column, case, col, is_null, lit};
use lance_core::{ROW_ADDR, ROW_CREATED_AT_VERSION, ROW_ID, Result};
use lance_file::version::ConcreteFileVersion;

use super::super::{
    MERGE_ACTION_COLUMN, MERGE_SOURCE_SENTINEL, MergeInsertWriteStrategy, SourceDedupeBehavior,
    WhenMatched, assign_action::Action, exec::FullSchemaMergeInsertExec,
};
use super::{
    BuildPlan, MergeBudget, MergeInsertJob, PlanRoute, choose_build_side, in_memory_build_bytes,
};

impl MergeInsertJob {
    /// A small materialized upsert has a fixed physical plan once we know its
    /// source builds the hash table. Avoid optimizing the full logical and
    /// physical trees to rediscover that plan on every request.
    pub(super) async fn plan_small_batch(
        &self,
        route: PlanRoute,
        source: &Arc<dyn TableProvider>,
        target: &Arc<dyn TableProvider>,
        budget: &MergeBudget,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let [key] = self.params.on.as_slice() else {
            return Ok(None);
        };
        if self.params.write_version(&self.dataset) == ConcreteFileVersion::V1
            || route.write != MergeInsertWriteStrategy::RewriteRows
            || !matches!(route.join_type, JoinType::Left | JoinType::Inner)
            || self.params.source_dedupe_behavior != SourceDedupeBehavior::Fail
        {
            return Ok(None);
        }
        let matched = match self.params.when_matched {
            WhenMatched::UpdateAll => Action::UpdateAll,
            WhenMatched::DoNothing => Action::Nothing,
            _ => return Ok(None),
        };
        let Some(table) = source.downcast_ref::<MemTable>() else {
            return Ok(None);
        };
        let [partition] = table.batches.as_slice() else {
            return Ok(None);
        };
        // Keep the source in one execution batch. Larger inputs still benefit
        // from the optimizer's partitioning and expression rewrites.
        let max_rows = budget.session_ctx.copied_config().batch_size();
        if !matches!(partition.read().await.as_slice(), [batch] if batch.num_rows() <= max_rows) {
            return Ok(None);
        }
        let schema = source.schema();
        let target_schema = target.schema();
        let n = schema.fields().len();
        if n != self.dataset.schema().fields.len()
            || schema
                .fields()
                .iter()
                .zip(target_schema.fields())
                .any(|(source, target)| {
                    source.name() != target.name()
                        || source.data_type() != target.data_type()
                        || matches!(
                            source.name().as_str(),
                            MERGE_ACTION_COLUMN | MERGE_SOURCE_SENTINEL
                        )
                })
            || self
                .dataset
                .schema()
                .fields_pre_order()
                .any(|f| f.is_blob() || f.is_blob_v2())
            || !matches!(
                schema.field_with_name(key)?.data_type(),
                DataType::Int32
                    | DataType::Int64
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Utf8
                    | DataType::LargeUtf8
            )
        {
            return Ok(None);
        }
        let mut projection = vec![
            target_schema.index_of(key)?,
            target_schema.index_of(ROW_ID)?,
            target_schema.index_of(ROW_ADDR)?,
        ];
        if let Ok(index) = target_schema.index_of(ROW_CREATED_AT_VERSION) {
            projection.push(index);
        }
        let target_bytes = self.target_build_bytes(&target_schema.project(&projection)?);
        let source_bytes = in_memory_build_bytes(source).await;
        if !matches!(
            choose_build_side(target_bytes, source_bytes, budget.build_bytes, true),
            BuildPlan::Source {
                fallback_to_target: false
            }
        ) {
            return Ok(None);
        }

        let state = budget.session_ctx.state();
        let source = source.scan(&state, None, &[], None).await?;
        let target = target.scan(&state, Some(&projection), &[], None).await?;
        let on = vec![(col(key, &source.schema())?, col(key, &target.schema())?)];
        // Keep all source columns and the target controls, dropping the second key.
        let columns = (0..n).chain(n + 1..n + projection.len()).collect();
        let join = HashJoinExec::try_new(
            source,
            target,
            on,
            None,
            &route.join_type,
            Some(columns),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?;
        // Both joins always retain a source row. The nullable target address
        // distinguishes unmatched inserts even when the source key is NULL.
        let schema = join.schema();
        let action = if route.join_type == JoinType::Left {
            case(
                None,
                vec![(is_null(col(ROW_ADDR, &schema)?)?, lit(Action::Insert as u8))],
                Some(lit(matched as u8)),
            )?
        } else {
            lit(matched as u8)
        };
        let mut exprs = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                (
                    Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>,
                    f.name().clone(),
                )
            })
            .collect::<Vec<_>>();
        exprs.push((action, MERGE_ACTION_COLUMN.to_owned()));
        let mut input: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(exprs, Arc::new(join))?);
        if input.properties().output_partitioning().partition_count() > 1 {
            input = Arc::new(CoalescePartitionsExec::new(input));
        }
        // A small source can still probe a large target. Keep the normal
        // cooperative scheduling boundaries around the scans.
        let input = EnsureCooperative::new().optimize(input, state.config_options())?;
        let mut writer = FullSchemaMergeInsertExec::try_new(
            input,
            self.dataset.clone(),
            self.params.clone(),
            Arc::new(AtomicU64::new(0)),
            Vec::new(),
            self.write_params.clone(),
        )?
        .with_pending_data_uploads(self.pending_data_uploads.clone());
        if let Some(context) = &self.staged_context {
            writer = writer.with_staged_context(context.clone());
        }
        Ok(Some(Arc::new(writer)))
    }
}
