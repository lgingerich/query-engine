pub(crate) mod errors;

use crate::ParquetSource;
use crate::bind::BoundFilter;
use crate::bind::BoundQuery;
use crate::bind::ScalarValue;
use crate::bind::TableCol;
use crate::plan::errors::PlanError;
use crate::query::CompareOp;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;
/*
3. plan(scan_request) -> ScanPlan
    using Parquet metadata, plan out what row groups and data we keep
    no io or execution here, only checks against metadata

At this point, we've only read the footer. We haven't done any IO. Just want the full scope of things to pass into the parquet read for pruning.



## What to take from the SQL and hand to the scan

Example: `SELECT name FROM t WHERE age > 30 AND city = 'Austin' LIMIT 10`

| From SQL | Example | Used for |
| --- | --- | --- |
| Columns needed | `name`, `age`, `city` | **Projection:** never read any other column |
| Simple filters (column op constant) | `age > 30`, `city = 'Austin'` | **Pruning:** skip row groups and pages |
| Limit | `10` | Stop reading early. Only safe when there's no ORDER BY or aggregation after the scan |

Complex filters such as `upper(city) = 'AUSTIN'` or `age > other_col` can't be pushed down. Keep them for row-by-row filtering.



*/

/// Position of a column in a decoded batch, i.e. an index into `ScanPlan.read_columns`.
/// A distinct type so it cannot be confused with a `TableCol`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadCol(pub(crate) usize);

#[derive(Debug)]
pub(crate) struct ScanPlan {
    /// Projection, residual filters, limit, and output schema from bind.
    query: BoundQuery,
    /// Table columns to decode, filter columns first, then projection columns not already included.
    read_columns: Vec<TableCol>,
    /// Decoded column each of `query.filters` tests, in the same order.
    filter_columns: Vec<ReadCol>,
    /// Decoded column for each output column, in output order.
    projection: Vec<ReadCol>,
    /// Row groups that survived footer and bloom-filter pruning, in file order.
    row_groups: Vec<PlannedRowGroup>,
}

#[derive(Debug)]
pub(crate) struct PlannedRowGroup {
    /// Index into the file's row groups.
    index: usize,
    /// Half-open row offsets within this row group, in increasing order.
    rows: Vec<RowRange>,
}

#[derive(Debug)]
pub(crate) struct RowRange {
    start: u64,
    end: u64,
    /// Indices into `ScanPlan.query.filters` that still require row-level evaluation.
    /// Empty means every row in `[start, end)` is guaranteed to pass all filters.
    // residual_filters: Vec<usize>,
}

pub(crate) fn plan(bound_query: BoundQuery, source: &ParquetSource) -> Result<ScanPlan, PlanError> {
    // TODO: Combine multiple filters on same column so that we're only checking pruning over a single complete range
    // TODO: If a row group's [min, max] is fully contained in a filter's range AND it has no NULLs (null_count == 0 or column is non-nullable), drop that filter from this row group's residual_filters.
    // TODO: Handle short circuit when query has LIMIT but does not include ORDER BY
    // TODO: Support page index pruning
    // TODO: Re-order cheaper/more-selective filter columns first

    // Short circuit on "LIMIT 0" query
    if bound_query.limit == Some(0) {
        return Ok(ScanPlan {
            query: bound_query,
            read_columns: Vec::new(),
            filter_columns: Vec::new(),
            projection: Vec::new(),
            row_groups: Vec::new(),
        });
    }

    let mut read_columns =
        Vec::with_capacity(bound_query.filters.len() + bound_query.projection.len());
    // Put column indexes from predicate (row) filters into `read_columns` before projection (column) filters
    // Projection pushdown can only throw away columns after predicate pushdown so we want to do predicate filtering first
    let filter_columns = bound_query
        .filters
        .iter()
        .map(|filter| read_col(&mut read_columns, filter.column))
        .collect();
    let projection = bound_query
        .projection
        .iter()
        .map(|&column| read_col(&mut read_columns, column))
        .collect();

    let metadata = source.metadata();
    let mut row_groups = Vec::with_capacity(metadata.num_row_groups());
    // TODO: `.all()` is only correct for AND. Need `.any()` when we have OR in WHERE filters.
    for (index, row_group) in metadata.row_groups().iter().enumerate() {
        let raw_num_rows = row_group.num_rows();
        let num_rows = match u64::try_from(raw_num_rows) {
            Ok(0) => continue, // empty row group, nothing to read
            Ok(n) => n,
            Err(_) => {
                return Err(PlanError::InvalidRowCount {
                    row_group: index,
                    num_rows: raw_num_rows,
                });
            }
        };

        // skip row group if filters can't match
        if !bound_query
            .filters
            .iter()
            .all(|filter| row_group_may_match(row_group, num_rows, filter))
        {
            continue;
        }

        // row ranges are relative to each row group, therefore start is always 0
        row_groups.push(PlannedRowGroup {
            index,
            rows: vec![RowRange {
                start: 0,
                end: num_rows,
            }],
        });
    }

    Ok(ScanPlan {
        query: bound_query,
        read_columns,
        filter_columns,
        projection,
        row_groups,
    })
}

/// Position of `column` in `read_columns`, appending it if it is not there yet.
/// Linear search: fine for the handful of columns a query reads; switch to a
/// `TableCol -> ReadCol` map if wide `SELECT *` planning shows up in profiles.
fn read_col(read_columns: &mut Vec<TableCol>, column: TableCol) -> ReadCol {
    let position = read_columns
        .iter()
        .position(|&c| c == column)
        .unwrap_or_else(|| {
            read_columns.push(column);
            read_columns.len() - 1
        });
    ReadCol(position)
}

/// Whether footer stats leave any chance that `filter` matches a row in this
/// row group. Errs toward `true`: missing stats or an unhandled type keep it
fn row_group_may_match(row_group: &RowGroupMetaData, num_rows: u64, filter: &BoundFilter) -> bool {
    let Some(stats) = row_group.column(filter.column.0).statistics() else {
        return true;
    };
    // All nulls: no comparison is ever true
    if stats.null_count_opt() == Some(num_rows) {
        return false;
    }
    // Truncated bounds still bound the values, except for `<>`, which needs exact min == max
    if filter.op == CompareOp::NotEq && !(stats.min_is_exact() && stats.max_is_exact()) {
        return true;
    }

    let op = filter.op;
    match (stats, &filter.value) {
        (Statistics::Int32(s), ScalarValue::Int32(v) | ScalarValue::Date32(v)) => {
            may_match(op, v, s.min_opt(), s.max_opt())
        }
        // INT32-stored decimal: widen bounds to the bound value's i64
        (Statistics::Int32(s), ScalarValue::Decimal(v)) => {
            let min = s.min_opt().map(|&m| i64::from(m));
            let max = s.max_opt().map(|&m| i64::from(m));
            may_match(op, v, min.as_ref(), max.as_ref())
        }
        (Statistics::Int64(s), ScalarValue::Int64(v) | ScalarValue::Decimal(v)) => {
            may_match(op, v, s.min_opt(), s.max_opt())
        }
        // Legacy min/max fields were written with signed byte order, wrong for strings
        (Statistics::ByteArray(s), ScalarValue::Utf8(v)) if !stats.is_min_max_deprecated() => {
            may_match(op, v.as_bytes(), s.min_bytes_opt(), s.max_bytes_opt())
        }
        _ => true,
    }
}

/// Whether some value in `[min, max]` can satisfy `x op v`. A `None` bound is unknown
fn may_match<T: PartialOrd + ?Sized>(
    op: CompareOp,
    v: &T,
    min: Option<&T>,
    max: Option<&T>,
) -> bool {
    match op {
        CompareOp::Eq => !(min.is_some_and(|m| v < m) || max.is_some_and(|m| v > m)),
        CompareOp::NotEq => !(min.is_some_and(|m| m == v) && max.is_some_and(|m| m == v)),
        CompareOp::Lt => !min.is_some_and(|m| m >= v),
        CompareOp::LtEq => !min.is_some_and(|m| m > v),
        CompareOp::Gt => !max.is_some_and(|m| m <= v),
        CompareOp::GtEq => !max.is_some_and(|m| m < v),
    }
}
