use super::filters::{field_type, scalar_type};
use super::*;
use crate::search::column;
use arrow_array::{
    BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use fyrr_core::attributes::{AttributeSchema, AttributeType, format_uuid};
use fyrr_core::limits::mcp::MAX_AGGREGATE_GROUPS;
use serde_json::{Number, Value};
use std::cmp::Ordering;

/// An `f64` in the IEEE total order, so that a float group key and a float
/// minimum have one.
#[derive(Clone, Copy, Debug)]
struct Float(f64);
impl PartialEq for Float {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Float {}
impl PartialOrd for Float {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Float {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// A scalar read from a column. A column holds one type, so the derived order
/// is the order of that type.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Cell {
    Int(i64),
    Uint(u64),
    Float(Float),
    Bool(bool),
    Text(String),
    Time(i64),
    Uuid([u8; 16]),
}

impl Cell {
    fn json(&self) -> Value {
        match self {
            Self::Int(value) => (*value).into(),
            Self::Uint(value) => (*value).into(),
            Self::Float(value) => float_json(value.0),
            Self::Bool(value) => (*value).into(),
            Self::Text(value) => value.clone().into(),
            Self::Time(micros) => chrono::DateTime::from_timestamp_micros(*micros)
                .map_or(Value::Null, |time| McpTime(time).to_string().into()),
            Self::Uuid(bytes) => format_uuid(*bytes).into(),
        }
    }
}

/// A scalar column of a batch, downcast once for its kind.
enum Column<'a> {
    Int(&'a Int64Array),
    Uint(&'a UInt64Array),
    Float(&'a Float64Array),
    Bool(&'a BooleanArray),
    Text(&'a StringArray),
    Time(&'a TimestampMicrosecondArray),
    Uuid(&'a FixedSizeBinaryArray),
}

impl<'a> Column<'a> {
    /// The column `name` of `batch`. The caller has checked that `kind` is a
    /// scalar.
    fn of(batch: &'a RecordBatch, name: &str, kind: AttributeType) -> Result<Self> {
        let error = PublicationRowsInvalid;
        Ok(match kind {
            AttributeType::String => Self::Text(column(batch, name, error)?),
            AttributeType::Int => Self::Int(column(batch, name, error)?),
            AttributeType::Uint => Self::Uint(column(batch, name, error)?),
            AttributeType::Float => Self::Float(column(batch, name, error)?),
            AttributeType::Bool => Self::Bool(column(batch, name, error)?),
            AttributeType::Datetime => Self::Time(column(batch, name, error)?),
            AttributeType::Uuid => Self::Uuid(column(batch, name, error)?),
            AttributeType::Bytes | AttributeType::Array(_) => return Err(InvalidArgument),
        })
    }

    /// The value of `row`, or `None` when it is null.
    fn get(&self, row: usize) -> Result<Option<Scalar<'a>>> {
        let value =
            |array: &dyn Array, value: &dyn Fn() -> Scalar<'a>| (!array.is_null(row)).then(value);
        Ok(match self {
            Self::Int(array) => value(*array, &|| Scalar::Int(array.value(row))),
            Self::Uint(array) => value(*array, &|| Scalar::Uint(array.value(row))),
            // `-0.0` is `0.0`: one group, one minimum.
            Self::Float(array) => value(*array, &|| Scalar::Float(Float(array.value(row) + 0.0))),
            Self::Bool(array) => value(*array, &|| Scalar::Bool(array.value(row))),
            Self::Text(array) => value(*array, &|| Scalar::Text(array.value(row))),
            Self::Time(array) => value(*array, &|| Scalar::Time(array.value(row))),
            Self::Uuid(array) if array.is_null(row) => None,
            Self::Uuid(array) => Some(Scalar::Uuid(
                array
                    .value(row)
                    .try_into()
                    .map_err(|_| PublicationRowsInvalid)?,
            )),
        })
    }
}

/// A value of a row, its text borrowed from the batch: a [`Cell`] is made of
/// it only for a new group key or a new minimum or maximum.
#[derive(Clone, Copy, Debug)]
enum Scalar<'a> {
    Int(i64),
    Uint(u64),
    Float(Float),
    Bool(bool),
    Text(&'a str),
    Time(i64),
    Uuid([u8; 16]),
}

impl Scalar<'_> {
    fn owned(self) -> Cell {
        match self {
            Self::Int(value) => Cell::Int(value),
            Self::Uint(value) => Cell::Uint(value),
            Self::Float(value) => Cell::Float(value),
            Self::Bool(value) => Cell::Bool(value),
            Self::Text(value) => Cell::Text(value.to_owned()),
            Self::Time(value) => Cell::Time(value),
            Self::Uuid(value) => Cell::Uuid(value),
        }
    }

    /// The order of this value against `cell`, as [`Cell`]'s own order.
    fn cmp(self, cell: &Cell) -> Ordering {
        match (self, cell) {
            (Self::Int(a), Cell::Int(b)) => a.cmp(b),
            (Self::Uint(a), Cell::Uint(b)) => a.cmp(b),
            (Self::Float(a), Cell::Float(b)) => a.cmp(b),
            (Self::Bool(a), Cell::Bool(b)) => a.cmp(b),
            (Self::Text(a), Cell::Text(b)) => a.cmp(b.as_str()),
            (Self::Time(a), Cell::Time(b)) => a.cmp(b),
            (Self::Uuid(a), Cell::Uuid(b)) => a.cmp(b),
            (value, cell) => value.owned().cmp(cell),
        }
    }
}

/// The order of the group key `group` against the values `key`, as the order
/// of `Vec<Cell>`.
fn compare(group: &[Cell], key: &[Scalar<'_>]) -> Ordering {
    group
        .iter()
        .zip(key)
        .map(|(cell, value)| value.cmp(cell).reverse())
        .find(|order| order.is_ne())
        .unwrap_or_else(|| group.len().cmp(&key.len()))
}

/// What a measure reads of a batch.
enum Input<'a> {
    /// Documents, whatever they hold.
    Documents,
    /// Whether a document holds the field, of any type.
    Present(&'a arrow_array::ArrayRef),
    Value(Column<'a>),
}

/// A float as JSON; `null` when JSON cannot hold it (NaN and infinity).
fn float_json(value: f64) -> Value {
    Number::from_f64(value).map_or(Value::Null, Value::Number)
}

/// One aggregate of the request, checked against the namespace's schema.
struct Measure {
    op: AggregateOp,
    column: Option<(String, AttributeType)>,
}

impl Measure {
    fn new(aggregation: &Aggregation, attributes: &AttributeSchema) -> Result<Self> {
        let column = match &aggregation.field {
            None => None,
            Some(field) => {
                let kind = match aggregation.op {
                    // Documents that hold the field, of whatever type.
                    AggregateOp::Count => field_type(field, attributes)?,
                    AggregateOp::Min | AggregateOp::Max => scalar_type(field, attributes)?,
                    AggregateOp::Sum | AggregateOp::Avg => match scalar_type(field, attributes)? {
                        kind
                        @ (AttributeType::Int | AttributeType::Uint | AttributeType::Float) => kind,
                        _ => return Err(InvalidArgument),
                    },
                };
                Some((field.clone(), kind))
            }
        };
        Ok(Self {
            op: aggregation.op,
            column,
        })
    }

    /// What this measure reads of `batch`.
    fn input<'a>(&self, batch: &'a RecordBatch) -> Result<Input<'a>> {
        Ok(match &self.column {
            None => Input::Documents,
            Some((name, _)) if self.op == AggregateOp::Count => {
                Input::Present(batch.column_by_name(name).ok_or(PublicationRowsInvalid)?)
            }
            Some((name, kind)) => Input::Value(Column::of(batch, name, *kind)?),
        })
    }

    /// Adds the document of `row`, read through `input`; a null value is skipped.
    fn add(&self, acc: &mut Acc, input: &Input<'_>, row: usize) -> Result<()> {
        let value = match input {
            Input::Documents => {
                acc.count += 1;
                return Ok(());
            }
            Input::Present(array) => {
                acc.count += u64::from(!array.is_null(row));
                return Ok(());
            }
            Input::Value(column) => column.get(row)?,
        };
        let Some(value) = value else {
            return Ok(());
        };
        acc.count += 1;
        match (self.op, value) {
            (_, Scalar::Int(value)) if self.sums() => acc.int += i128::from(value),
            (_, Scalar::Uint(value)) if self.sums() => acc.int += i128::from(value),
            (AggregateOp::Sum, Scalar::Float(value)) => acc.float += value.0,
            // A running mean: the sum of two large finite values overflows, their mean does not.
            (AggregateOp::Avg, Scalar::Float(value)) => {
                let n = acc.count as f64;
                acc.float = acc.float - acc.float / n + value.0 / n;
            }
            (AggregateOp::Min, value)
                if acc.best.as_ref().is_none_or(|best| value.cmp(best).is_lt()) =>
            {
                acc.best = Some(value.owned());
            }
            (AggregateOp::Max, value)
                if acc.best.as_ref().is_none_or(|best| value.cmp(best).is_gt()) =>
            {
                acc.best = Some(value.owned());
            }
            _ => {}
        }
        Ok(())
    }

    fn sums(&self) -> bool {
        matches!(self.op, AggregateOp::Sum | AggregateOp::Avg)
    }

    #[allow(clippy::cast_precision_loss)] // an average is a float
    fn finish(&self, acc: &Acc) -> Value {
        match self.op {
            AggregateOp::Count => acc.count.into(),
            _ if acc.count == 0 => Value::Null,
            AggregateOp::Sum => match self.column {
                Some((_, AttributeType::Float)) => float_json(acc.float),
                // shortcut: a sum past the 64-bit range is an approximate float; exact sums wait for a request that needs them
                _ => i64::try_from(acc.int)
                    .map(Value::from)
                    .or_else(|_| u64::try_from(acc.int).map(Value::from))
                    .unwrap_or_else(|_| float_json(acc.int as f64)),
            },
            AggregateOp::Avg => match self.column {
                Some((_, AttributeType::Float)) => float_json(acc.float),
                _ => float_json(acc.int as f64 / acc.count as f64),
            },
            AggregateOp::Min | AggregateOp::Max => {
                acc.best.as_ref().map_or(Value::Null, Cell::json)
            }
        }
    }
}

/// What one group has seen of one aggregate. `count` is of documents with a
/// value, so `sum` and `avg` of no value are `null`.
#[derive(Clone, Default)]
struct Acc {
    count: u64,
    /// The sum of whole numbers.
    int: i128,
    /// The sum of floats, or their running mean for `avg`.
    float: f64,
    best: Option<Cell>,
}

impl PreparedReader {
    /// The aggregates of the documents the caller may read and `filter`
    /// selects, per group of `group_by` values, in key order. A document with
    /// no value in a `group_by` field is in no group. More than
    /// `MAX_AGGREGATE_GROUPS` groups is `invalid_argument`.
    pub async fn aggregate(&mut self, args: &AggregateInput) -> Result<AggregateOutput> {
        args.validate().map_err(|_| InvalidArgument)?;
        let attributes = &self.manifest.settings.namespace.attributes;
        let group_by = args
            .group_by
            .iter()
            .flatten()
            .map(|field| scalar_type(field, attributes).map(|kind| (field.clone(), kind)))
            .collect::<Result<Vec<_>>>()?;
        let measures = args
            .aggregations
            .iter()
            .map(|aggregation| Measure::new(aggregation, attributes))
            .collect::<Result<Vec<_>>>()?;
        let columns: Vec<&str> = group_by
            .iter()
            .map(|(name, _)| name.as_str())
            .chain(
                measures
                    .iter()
                    .filter_map(|measure| measure.column.as_ref())
                    .map(|(name, _)| name.as_str()),
            )
            .collect();
        // The groups in key order.
        let mut groups: Vec<(Vec<Cell>, Vec<Acc>)> = Vec::new();
        if group_by.is_empty() {
            // Without `group_by` the answer is one group, even over no document.
            groups.push((vec![], vec![Acc::default(); measures.len()]));
        }
        let metadata = self
            .scan_documents(args.filter.as_ref(), &columns, |batch, rows| {
                let keys = group_by
                    .iter()
                    .map(|(name, kind)| Column::of(batch, name, *kind))
                    .collect::<Result<Vec<_>>>()?;
                let inputs = measures
                    .iter()
                    .map(|measure| measure.input(batch))
                    .collect::<Result<Vec<_>>>()?;
                let mut key = Vec::with_capacity(keys.len());
                'rows: for row in rows {
                    key.clear();
                    for column in &keys {
                        match column.get(*row)? {
                            Some(value) => key.push(value),
                            None => continue 'rows,
                        }
                    }
                    let group = match groups.binary_search_by(|(group, _)| compare(group, &key)) {
                        Ok(group) => group,
                        Err(_) if groups.len() >= MAX_AGGREGATE_GROUPS => {
                            return Err(InvalidArgument);
                        }
                        Err(group) => {
                            let cells = key.iter().map(|value| value.owned()).collect();
                            groups.insert(group, (cells, vec![Acc::default(); measures.len()]));
                            group
                        }
                    };
                    for ((measure, acc), input) in
                        measures.iter().zip(&mut groups[group].1).zip(&inputs)
                    {
                        measure.add(acc, input, *row)?;
                    }
                }
                Ok(())
            })
            .await?;
        Ok(AggregateOutput {
            groups: groups
                .into_iter()
                .map(|(key, accs)| AggregateGroup {
                    key: key.iter().map(Cell::json).collect(),
                    values: measures
                        .iter()
                        .zip(&accs)
                        .map(|(measure, acc)| measure.finish(acc))
                        .collect(),
                })
                .collect(),
            metadata,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ArrayRef;
    use serde_json::json;
    use std::sync::Arc;

    fn batch(floats: &[f64], ints: &[i64]) -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "f",
                Arc::new(Float64Array::from(floats.to_vec())) as ArrayRef,
            ),
            ("i", Arc::new(Int64Array::from(ints.to_vec())) as ArrayRef),
        ])
        .unwrap()
    }

    fn run(op: AggregateOp, field: &str, kind: AttributeType, batch: &RecordBatch) -> Value {
        let measure = Measure {
            op,
            column: Some((field.into(), kind)),
        };
        let mut acc = Acc::default();
        let input = measure.input(batch).unwrap();
        for row in 0..batch.num_rows() {
            measure.add(&mut acc, &input, row).unwrap();
        }
        measure.finish(&acc)
    }

    #[test]
    fn the_average_of_large_finite_floats_is_finite() {
        let batch = batch(&[1e308, 1e308, 1e308], &[0, 0, 0]);
        let average = run(AggregateOp::Avg, "f", AttributeType::Float, &batch);
        assert_eq!(average.as_f64(), Some(1e308));
        // The sum does overflow, and JSON holds no infinity.
        assert_eq!(
            run(AggregateOp::Sum, "f", AttributeType::Float, &batch),
            Value::Null
        );
        assert_eq!(
            run(AggregateOp::Avg, "i", AttributeType::Int, &batch),
            json!(0.0)
        );
    }

    #[test]
    fn a_sum_of_whole_numbers_is_exact_in_the_64_bit_range() {
        let batch = batch(&[0.0, 0.0], &[i64::MAX - 1, 1]);
        assert_eq!(
            run(AggregateOp::Sum, "i", AttributeType::Int, &batch),
            json!(i64::MAX)
        );
        let batch = batch_of(&[i64::MAX, 1]);
        assert_eq!(
            run(AggregateOp::Sum, "i", AttributeType::Int, &batch),
            json!(9_223_372_036_854_775_808_u64)
        );
    }

    fn batch_of(ints: &[i64]) -> RecordBatch {
        batch(&vec![0.0; ints.len()], ints)
    }

    /// A key read from a batch orders against a kept key as the kept keys
    /// order among themselves, so the groups stay in key order. Each column
    /// alone decides an order, so every kind is compared; keys of several
    /// columns start with a text column that repeats, so the later ones decide
    /// too.
    #[test]
    fn a_borrowed_key_orders_as_a_kept_one() {
        use arrow_array::{FixedSizeBinaryArray, TimestampMicrosecondArray, UInt64Array};
        let texts = ["a", "a", "b", "é", "", "a\u{0}", "b"];
        let floats = [
            -0.0,
            0.0,
            -1.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            2.0,
        ];
        let ints = [3, -1, 0, i64::MIN, 7, 3, i64::MAX];
        let uints = [3, 0, u64::MAX, 7, 1 << 63, 3, 1];
        let bools = [true, false, true, false, false, true, true];
        let times = [0, -1, i64::MAX, 1_700_000_000_000_000, -5, 0, 42];
        let uuids: Vec<[u8; 16]> = [0u8, 255, 1, 128, 0, 7, 255]
            .iter()
            .enumerate()
            .map(|(row, first)| {
                let mut uuid = [u8::try_from(row).unwrap(); 16];
                uuid[0] = *first;
                uuid
            })
            .collect();
        let batch = RecordBatch::try_from_iter([
            ("t", Arc::new(StringArray::from(texts.to_vec())) as ArrayRef),
            (
                "f",
                Arc::new(Float64Array::from(floats.to_vec())) as ArrayRef,
            ),
            ("i", Arc::new(Int64Array::from(ints.to_vec())) as ArrayRef),
            ("u", Arc::new(UInt64Array::from(uints.to_vec())) as ArrayRef),
            (
                "b",
                Arc::new(BooleanArray::from(bools.to_vec())) as ArrayRef,
            ),
            (
                "d",
                Arc::new(TimestampMicrosecondArray::from(times.to_vec())) as ArrayRef,
            ),
            (
                "x",
                Arc::new(
                    FixedSizeBinaryArray::try_from_iter(uuids.iter().map(|uuid| uuid.as_slice()))
                        .unwrap(),
                ) as ArrayRef,
            ),
        ])
        .unwrap();
        let columns = [
            Column::of(&batch, "t", AttributeType::String).unwrap(),
            Column::of(&batch, "f", AttributeType::Float).unwrap(),
            Column::of(&batch, "i", AttributeType::Int).unwrap(),
            Column::of(&batch, "u", AttributeType::Uint).unwrap(),
            Column::of(&batch, "b", AttributeType::Bool).unwrap(),
            Column::of(&batch, "d", AttributeType::Datetime).unwrap(),
            Column::of(&batch, "x", AttributeType::Uuid).unwrap(),
        ];
        let key = |row: usize, of: &[usize]| -> Vec<Scalar<'_>> {
            of.iter()
                .map(|column| columns[*column].get(row).unwrap().unwrap())
                .collect()
        };
        let keys: Vec<Vec<usize>> = (0..columns.len())
            .map(|column| vec![column])
            .chain((2..=columns.len()).map(|width| (0..width).collect()))
            .collect();
        for of in &keys {
            for a in 0..texts.len() {
                for b in 0..texts.len() {
                    let kept: Vec<Cell> = key(a, of).into_iter().map(Scalar::owned).collect();
                    let other: Vec<Cell> = key(b, of).into_iter().map(Scalar::owned).collect();
                    assert_eq!(
                        compare(&kept, &key(b, of)),
                        kept.cmp(&other),
                        "{a} {b} {of:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn negative_zero_is_zero_in_a_key_and_a_minimum() {
        let batch = batch(&[-0.0, 0.0], &[0, 0]);
        let column = Column::of(&batch, "f", AttributeType::Float).unwrap();
        let keys: Vec<_> = (0..2)
            .map(|row| column.get(row).unwrap().map(Scalar::owned))
            .collect();
        assert_eq!(keys[0], keys[1]);
        assert_eq!(
            run(AggregateOp::Min, "f", AttributeType::Float, &batch)
                .as_f64()
                .map(f64::is_sign_negative),
            Some(false)
        );
    }
}
