use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, StringBuilder, UInt64Builder};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue, plan_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::stream;
use memex::sql_index::{
    COLUMNS, Cell, Column, Cursor, ScanPlan, Scope, Snapshot, literal_like, substring_grams,
};
use std::fmt;
use std::sync::Arc;

#[derive(Clone)]
pub struct Events {
    snapshot: Snapshot,
    schema: SchemaRef,
    fts: Option<String>,
    pushdown: bool,
}

impl Events {
    pub fn new(snapshot: Snapshot, pushdown: bool) -> Self {
        let schema = Arc::new(Schema::new(
            COLUMNS
                .iter()
                .map(|&(name, column)| {
                    let data_type = if column.number().is_some() {
                        DataType::UInt64
                    } else {
                        DataType::Utf8
                    };
                    Field::new(name, data_type, true)
                })
                .collect::<Vec<_>>(),
        ));
        Self {
            snapshot,
            schema,
            fts: None,
            pushdown,
        }
    }

    fn predicate(&self, expr: &Expr) -> Option<Predicate> {
        if !self.pushdown {
            return None;
        }
        match expr {
            Expr::ScalarFunction(function)
                if function.name() == "contains" && self.snapshot.has_trigrams() =>
            {
                let [text, Expr::Literal(pattern, _)] = function.args.as_slice() else {
                    return None;
                };
                substring(text, string_value(pattern)?)
            }
            Expr::Like(like)
                if self.snapshot.has_trigrams()
                    && !like.negated
                    && !like.case_insensitive
                    && like.escape_char.is_none() =>
            {
                let Expr::Literal(pattern, _) = like.pattern.as_ref() else {
                    return None;
                };
                substring(&like.expr, literal_like(string_value(pattern)?)?)
            }
            Expr::BinaryExpr(binary) => {
                let (col, op, value) = if let (Expr::Column(col), Expr::Literal(value, _)) =
                    (binary.left.as_ref(), binary.right.as_ref())
                {
                    (column(&col.name)?, binary.op, value)
                } else if let (Expr::Literal(value, _), Expr::Column(col)) =
                    (binary.left.as_ref(), binary.right.as_ref())
                {
                    (column(&col.name)?, flip(binary.op), value)
                } else {
                    return None;
                };
                if col.number().is_some() {
                    let value = u64_value(value)?;
                    Some(match op {
                        Operator::Eq => Predicate::Range(col, value, value),
                        Operator::LtEq => Predicate::Range(col, 0, value),
                        Operator::GtEq => Predicate::Range(col, value, u64::MAX),
                        Operator::Lt if value > 0 => Predicate::Range(col, 0, value - 1),
                        Operator::Gt if value < u64::MAX => {
                            Predicate::Range(col, value + 1, u64::MAX)
                        }
                        Operator::Lt | Operator::Gt => Predicate::Empty,
                        _ => return None,
                    })
                } else if op == Operator::Eq && self.snapshot.supports_text_equality(col) {
                    Some(Predicate::Text(col, string_value(value)?.to_owned()))
                } else {
                    None
                }
            }
            Expr::Between(between) if !between.negated => {
                if let (Expr::Column(col), Expr::Literal(lo, _), Expr::Literal(hi, _)) = (
                    between.expr.as_ref(),
                    between.low.as_ref(),
                    between.high.as_ref(),
                ) {
                    let col = column(&col.name)?;
                    col.number()?;
                    Some(Predicate::Range(col, u64_value(lo)?, u64_value(hi)?))
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

impl fmt::Debug for Events {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Events")
            .field("indexed_rows", &self.snapshot.live_rows())
            .field("pushdown", &self.pushdown)
            .finish_non_exhaustive()
    }
}

impl TableFunctionImpl for Events {
    fn call_with_args(&self, args: TableFunctionArgs<'_, '_>) -> Result<Arc<dyn TableProvider>> {
        let [Expr::Literal(arg, _)] = args.exprs() else {
            return plan_err!("memex_search requires one constant search string");
        };
        let Some(fts) = string_value(arg).filter(|arg| !arg.trim().is_empty()) else {
            return plan_err!("memex_search requires a non-empty search string");
        };
        Ok(Arc::new(Self {
            fts: Some(fts.to_owned()),
            ..self.clone()
        }))
    }
}

#[async_trait]
impl TableProvider for Events {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| match self.predicate(filter) {
                Some(Predicate::Substring(_)) => TableProviderFilterPushDown::Inexact,
                Some(_) => TableProviderFilterPushDown::Exact,
                None => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut scope = Scope::default();
        for expr in filters {
            match self.predicate(expr) {
                Some(Predicate::Range(col, lo, hi)) => scope.narrow(col, lo, hi),
                Some(Predicate::Text(col, value)) => scope.equal(col, value),
                Some(Predicate::Substring(grams)) => scope.narrow_substring(grams),
                Some(Predicate::Empty) => scope.exclude_all(),
                None => return plan_err!("DataFusion supplied an unsupported pushed predicate"),
            }
        }
        let (schema, columns) = match projection {
            Some(indices) => (
                Arc::new(self.schema.project(indices)?),
                indices.iter().map(|&i| COLUMNS[i].1).collect(),
            ),
            None => (
                self.schema(),
                COLUMNS.iter().map(|&(_, column)| column).collect(),
            ),
        };
        let scan = Arc::new(
            ScanPlan::new(&self.snapshot, &scope, self.fts.as_deref(), columns)
                .map_err(external)?,
        );
        let options = &session.config_options().execution;
        let partitions = scan
            .job_count()
            .max(1)
            .min(options.target_partitions.max(1));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Arc::new(TantivyExec {
            scan,
            schema,
            properties,
            partitions,
            batch_size: options.batch_size.into(),
            filters: filters.len(),
            fts: self.fts.is_some(),
        }))
    }
}

enum Predicate {
    Range(Column, u64, u64),
    Text(Column, String),
    Substring(Vec<String>),
    Empty,
}

fn substring(text: &Expr, literal: &str) -> Option<Predicate> {
    let (text, lower) = match text {
        Expr::ScalarFunction(function) if function.name() == "lower" => {
            let [text] = function.args.as_slice() else {
                return None;
            };
            (text, true)
        }
        text => (text, false),
    };
    let Expr::Column(text) = text else {
        return None;
    };
    (column(&text.name)? == Column::Text)
        .then(|| substring_grams(literal, lower))
        .flatten()
        .map(Predicate::Substring)
}

fn column(name: &str) -> Option<Column> {
    COLUMNS
        .iter()
        .find_map(|&(key, column)| (key == name).then_some(column))
}

fn flip(operator: Operator) -> Operator {
    match operator {
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        other => other,
    }
}

fn u64_value(value: &ScalarValue) -> Option<u64> {
    use ScalarValue::*;
    match value {
        UInt64(value) => *value,
        UInt32(Some(value)) => Some(u64::from(*value)),
        UInt16(Some(value)) => Some(u64::from(*value)),
        UInt8(Some(value)) => Some(u64::from(*value)),
        Int64(Some(value)) => (*value).try_into().ok(),
        Int32(Some(value)) => (*value).try_into().ok(),
        Int16(Some(value)) => (*value).try_into().ok(),
        Int8(Some(value)) => (*value).try_into().ok(),
        _ => None,
    }
}

fn string_value(value: &ScalarValue) -> Option<&str> {
    match value {
        ScalarValue::Utf8(value) | ScalarValue::LargeUtf8(value) | ScalarValue::Utf8View(value) => {
            value.as_deref()
        }
        _ => None,
    }
}

fn external(error: anyhow::Error) -> DataFusionError {
    DataFusionError::External(error.into())
}

struct TantivyExec {
    scan: Arc<ScanPlan>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    partitions: usize,
    batch_size: usize,
    filters: usize,
    fts: bool,
}

impl fmt::Debug for TantivyExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, f)
    }
}

impl DisplayAs for TantivyExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TantivyExec: partitions={}, projection={:?}, pushed_filters={}, lexical={}, trigram_segments={}",
            self.partitions,
            self.scan.projection(),
            self.filters,
            self.fts,
            self.scan.trigram_segments(),
        )
    }
}

impl ExecutionPlan for TantivyExec {
    fn name(&self) -> &str {
        "TantivyExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return plan_err!("TantivyExec has no child plans");
        }
        Ok(self)
    }

    fn execute(&self, partition: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if partition >= self.partitions {
            return plan_err!("Tantivy partition out of range: {partition}");
        }
        let scan = self.scan.clone();
        let schema = self.schema.clone();
        let batch_size = self.batch_size.max(1);
        let segments = (partition..scan.job_count()).step_by(self.partitions);
        let batches = stream::try_unfold((Cursor::default(), segments), {
            let schema = schema.clone();
            move |(mut cursor, mut segments)| {
                let scan = scan.clone();
                let schema = schema.clone();
                async move {
                    let batch = batch(&scan, &mut cursor, &mut segments, schema, batch_size)?;
                    Ok(batch.map(|batch| (batch, (cursor, segments))))
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
    }
}

enum Builder {
    Integer(UInt64Builder),
    Text(StringBuilder),
}

fn batch(
    scan: &ScanPlan,
    cursor: &mut Cursor,
    segments: &mut impl Iterator<Item = usize>,
    schema: SchemaRef,
    size: usize,
) -> Result<Option<RecordBatch>> {
    let mut builders = scan
        .projection()
        .iter()
        .map(|col| {
            if col.number().is_some() {
                Builder::Integer(UInt64Builder::with_capacity(size))
            } else {
                Builder::Text(StringBuilder::with_capacity(size, 0))
            }
        })
        .collect::<Vec<_>>();
    let rows = scan
        .read(
            cursor,
            size,
            || segments.next(),
            |_, column, value| {
                match (&mut builders[column], value) {
                    (Builder::Integer(builder), Cell::Integer(value)) => {
                        builder.append_option(value)
                    }
                    (Builder::Text(builder), Cell::Text(value)) => builder.append_option(value),
                    _ => anyhow::bail!("Tantivy projection type disagrees with the Arrow schema"),
                }
                Ok(())
            },
        )
        .map_err(external)?;
    if rows == 0 {
        return Ok(None);
    }
    let arrays = builders
        .iter_mut()
        .map(|builder| -> ArrayRef {
            match builder {
                Builder::Integer(builder) => Arc::new(builder.finish()),
                Builder::Text(builder) => Arc::new(builder.finish()),
            }
        })
        .collect();
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(Some(RecordBatch::try_new_with_options(
        schema, arrays, &options,
    )?))
}
