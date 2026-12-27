use super::*;
use crate::filter::{field_type, scalar_type};
use crate::response_budget::AggregateBytes;
use crate::search::column;
use arrow_array::{
    BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use fyrr_core::attributes::{AttributeSchema, AttributeType, format_uuid};
use fyrr_core::limits::mcp::MAX_AGGREGATE_GROUPS;
use serde_json::{Number, Value};
use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash, Hasher};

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
/// Two floats are equal in the total order exactly when their bits are.
impl Hash for Float {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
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
    fn into_json(self) -> Value {
        match self {
            Self::Int(value) => value.into(),
            Self::Uint(value) => value.into(),
            Self::Float(value) => float_json(value.0),
            Self::Bool(value) => value.into(),
            Self::Text(value) => value.into(),
            Self::Time(micros) => chrono::DateTime::from_timestamp_micros(micros)
                .map_or(Value::Null, |time| McpTime(time).to_string().into()),
            Self::Uuid(bytes) => format_uuid(bytes).into(),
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
            AttributeType::Uuid => {
                let array: &FixedSizeBinaryArray = column(batch, name, error)?;
                if array.value_length() != 16 {
                    return Err(error);
                }
                Self::Uuid(array)
            }
            AttributeType::Bytes | AttributeType::Array(_) => return Err(InvalidArgument),
        })
    }

    /// The value of `row`, or `None` when it is null.
    fn get(&self, row: usize) -> Option<Scalar<'a>> {
        let value =
            |array: &dyn Array, value: &dyn Fn() -> Scalar<'a>| (!array.is_null(row)).then(value);
        match self {
            Self::Int(array) => value(*array, &|| Scalar::Int(array.value(row))),
            Self::Uint(array) => value(*array, &|| Scalar::Uint(array.value(row))),
            // `-0.0` is `0.0`: one group, one minimum.
            Self::Float(array) => value(*array, &|| Scalar::Float(Float(array.value(row) + 0.0))),
            Self::Bool(array) => value(*array, &|| Scalar::Bool(array.value(row))),
            Self::Text(array) => value(*array, &|| Scalar::Text(array.value(row))),
            Self::Time(array) => value(*array, &|| Scalar::Time(array.value(row))),
            // `of` has checked the width.
            Self::Uuid(array) => value(*array, &|| {
                let mut uuid = [0; 16];
                uuid.copy_from_slice(array.value(row));
                Scalar::Uuid(uuid)
            }),
        }
    }
}

/// A value of a row, its text borrowed from the batch: a [`Cell`] is made of
/// it only for a new group key or a new minimum or maximum.
#[derive(Clone, Copy, Debug, Hash)]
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
    fn add(
        &self,
        acc: &mut Acc,
        input: &Input<'_>,
        row: usize,
        bytes: &mut AggregateBytes,
    ) -> Result<()> {
        let value = match input {
            Input::Documents => {
                acc.count += 1;
                return Ok(());
            }
            Input::Present(array) => {
                acc.count += u64::from(!array.is_null(row));
                return Ok(());
            }
            Input::Value(column) => column.get(row),
        };
        let Some(value) = value else {
            return Ok(());
        };
        acc.count += 1;
        match (self.op, value) {
            (_, Scalar::Int(value)) if self.sums() => acc.int += i128::from(value),
            (_, Scalar::Uint(value)) if self.sums() => acc.int += i128::from(value),
            (AggregateOp::Sum, Scalar::Float(value)) => {
                let part = acc.take_carry(value.0);
                acc.float = acc.take_carry(acc.float + part);
            }
            // A running mean: the sum of two large finite values overflows,
            // their mean does not. Two-sum on `value - mean` plus the FMA
            // division remainder keeps constant streams, subnormals, scaled
            // zero-sum triples, and large cancelling pairs exact; only a
            // difference past the float range falls back to the weighted form.
            (AggregateOp::Avg, Scalar::Float(value)) => {
                if acc.count == 1 {
                    acc.float = value.0;
                } else {
                    let n = acc.count as f64;
                    let delta = value.0 - acc.float;
                    if delta.is_finite() {
                        let b = delta - value.0;
                        let err = (value.0 - (delta - b)) - (acc.float + b);
                        let q = delta / n;
                        let rem = (-q).mul_add(n, delta) + err;
                        if rem.is_finite() {
                            acc.float += q;
                            if rem != 0.0 {
                                acc.float += rem / n;
                            }
                        } else {
                            acc.float = acc.float - acc.float / n + value.0 / n;
                        }
                    } else {
                        acc.float = acc.float - acc.float / n + value.0 / n;
                    }
                }
            }
            (AggregateOp::Min, value)
                if acc.best.as_ref().is_none_or(|best| value.cmp(best).is_lt()) =>
            {
                acc.replace(value, bytes)?;
            }
            (AggregateOp::Max, value)
                if acc.best.as_ref().is_none_or(|best| value.cmp(best).is_gt()) =>
            {
                acc.replace(value, bytes)?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Adds the documents of `rows`, which are all of their batch when `whole`.
    fn add_rows(
        &self,
        acc: &mut Acc,
        input: &Input<'_>,
        rows: &[usize],
        whole: bool,
        bytes: &mut AggregateBytes,
    ) -> Result<()> {
        match input {
            Input::Documents => acc.count += rows.len() as u64,
            Input::Present(array) if whole => {
                acc.count += (array.len() - array.null_count()) as u64;
            }
            _ => {
                for row in rows {
                    self.add(acc, input, *row, bytes)?;
                }
            }
        }
        Ok(())
    }

    fn sums(&self) -> bool {
        matches!(self.op, AggregateOp::Sum | AggregateOp::Avg)
    }

    #[allow(clippy::cast_precision_loss)] // an average is a float
    fn finish(&self, acc: Acc) -> Value {
        match self.op {
            AggregateOp::Count => acc.count.into(),
            _ if acc.count == 0 => Value::Null,
            AggregateOp::Sum => match self.column {
                // Round once: two units alone overflow, but a negative
                // remainder can bring the result back into range.
                Some((_, AttributeType::Float)) => {
                    float_json((acc.int as f64).mul_add(Acc::UNIT, acc.float))
                }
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
            AggregateOp::Min | AggregateOp::Max => acc.best.map_or(Value::Null, Cell::into_json),
        }
    }
}

/// What one group has seen of one aggregate. `count` is of documents with a
/// value, so `sum` and `avg` of no value are `null`.
#[derive(Clone, Default)]
struct Acc {
    count: u64,
    /// The sum of whole numbers, or the signed carry for a float sum.
    int: i128,
    /// The remainder of a float sum, or the running mean for `avg`.
    float: f64,
    best: Option<Cell>,
}

impl Acc {
    /// 2^1023. Two remainders strictly below this magnitude add without
    /// overflowing. Subtracting this power of two from a larger magnitude
    /// is exact, and leaves the small values at their original scale.
    const UNIT: f64 = f64::from_bits(0x7fe0_0000_0000_0000);

    fn replace(&mut self, value: Scalar<'_>, bytes: &mut AggregateBytes) -> Result<()> {
        if let Scalar::Text(text) = value {
            // Reserve before allocating while the previous extremum is still live.
            bytes.reserve(text.len())?;
            if let Some(Cell::Text(old)) = &self.best {
                bytes.release(old.len());
            }
        }
        self.best = Some(value.owned());
        Ok(())
    }

    fn take_carry(&mut self, value: f64) -> f64 {
        if value.abs() < Self::UNIT {
            return value;
        }
        self.int += if value.is_sign_negative() { -1 } else { 1 };
        value - Self::UNIT.copysign(value)
    }
}

/// Open-addressing slots for the group keys: at most half full.
const SLOTS: usize = (2 * MAX_AGGREGATE_GROUPS).next_power_of_two();

/// The groups of a request and what each measure has seen of them.
struct Groups<'m> {
    by: &'m [(String, AttributeType)],
    measures: &'m [Measure],
    bytes: &'m mut AggregateBytes,
    /// Keys and their accumulators, in the order the groups were first seen.
    groups: Vec<(Vec<Cell>, Vec<Acc>)>,
    /// The hash of each group's key.
    hashes: Vec<u64>,
    /// The index of a group plus one, at the first free slot from its hash on;
    /// 0 is a free slot.
    slots: Vec<u16>,
    /// Per-request random seed for open-addressing probe positions.
    hasher: RandomState,
}

impl<'m> Groups<'m> {
    fn new(
        by: &'m [(String, AttributeType)],
        measures: &'m [Measure],
        bytes: &'m mut AggregateBytes,
    ) -> Self {
        let mut groups = Vec::new();
        let mut slots = Vec::new();
        if by.is_empty() {
            // Without `group_by` the answer is one group, even over no document.
            groups.push((vec![], vec![Acc::default(); measures.len()]));
        } else {
            slots = vec![0; SLOTS];
        }
        Self {
            by,
            measures,
            bytes,
            groups,
            hashes: Vec::new(),
            slots,
            hasher: RandomState::new(),
        }
    }

    /// Adds the documents of `rows` of `batch`. A document with no value in a
    /// `group_by` field is in no group.
    fn add(&mut self, batch: &RecordBatch, rows: &[usize]) -> Result<()> {
        let keys = self
            .by
            .iter()
            .map(|(name, kind)| Column::of(batch, name, *kind))
            .collect::<Result<Vec<_>>>()?;
        let inputs = self
            .measures
            .iter()
            .map(|measure| measure.input(batch))
            .collect::<Result<Vec<_>>>()?;
        if keys.is_empty() {
            let whole = rows.len() == batch.num_rows();
            for ((measure, acc), input) in
                self.measures.iter().zip(&mut self.groups[0].1).zip(&inputs)
            {
                measure.add_rows(acc, input, rows, whole, self.bytes)?;
            }
            return Ok(());
        }
        let mut key = Vec::with_capacity(keys.len());
        'rows: for row in rows {
            key.clear();
            for column in &keys {
                match column.get(*row) {
                    Some(value) => key.push(value),
                    None => continue 'rows,
                }
            }
            let group = self.group(&key)?;
            for ((measure, acc), input) in self
                .measures
                .iter()
                .zip(&mut self.groups[group].1)
                .zip(&inputs)
            {
                measure.add(acc, input, *row, self.bytes)?;
            }
        }
        Ok(())
    }

    /// The index of the group of `key`; a new group when none has it yet.
    /// More than `MAX_AGGREGATE_GROUPS` groups is `invalid_argument`.
    fn group(&mut self, key: &[Scalar<'_>]) -> Result<usize> {
        let hash = self.hasher.hash_one(key);
        let mut slot = usize::try_from(hash % SLOTS as u64).unwrap_or_default();
        while let Some(group) = usize::from(self.slots[slot]).checked_sub(1) {
            if self.hashes[group] == hash && compare(&self.groups[group].0, key).is_eq() {
                return Ok(group);
            }
            slot = (slot + 1) % SLOTS;
        }
        let group = self.groups.len();
        if group >= MAX_AGGREGATE_GROUPS {
            return Err(InvalidArgument);
        }
        // Vector growth, group headers and the MCP object, plus space per
        // scalar for the accumulator, output Value and formatted UUID/time.
        let text = key
            .iter()
            .map(|value| match value {
                Scalar::Text(text) => text.len(),
                _ => 0,
            })
            .sum::<usize>();
        let scalar = size_of::<Acc>() + size_of::<Value>() + 64;
        self.bytes
            .reserve(1024 + (key.len() + self.measures.len()) * scalar + text)?;
        self.slots[slot] = u16::try_from(group + 1).map_err(|_| InvalidArgument)?;
        self.hashes.push(hash);
        self.groups.push((
            key.iter().map(|value| value.owned()).collect(),
            vec![Acc::default(); self.measures.len()],
        ));
        Ok(group)
    }

    /// The groups in key order.
    fn finish(mut self) -> Vec<AggregateGroup> {
        self.groups.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        self.groups
            .into_iter()
            .map(|(key, accs)| AggregateGroup {
                key: key.into_iter().map(Cell::into_json).collect(),
                values: self
                    .measures
                    .iter()
                    .zip(accs)
                    .map(|(measure, acc)| measure.finish(acc))
                    .collect(),
            })
            .collect()
    }
}

impl PreparedReader {
    /// The aggregates of the documents the caller may read and `filter`
    /// selects, per group of `group_by` values, in key order. A document with
    /// no value in a `group_by` field is in no group. More than
    /// `MAX_AGGREGATE_GROUPS` groups is `invalid_argument`.
    pub async fn aggregate(&mut self, args: &AggregateInput) -> Result<AggregateOutput> {
        self.aggregate_reserved(args)
            .await
            .map(|(answer, _)| answer)
    }

    pub(crate) async fn aggregate_reserved(
        &mut self,
        args: &AggregateInput,
    ) -> Result<(AggregateOutput, AggregateBytes)> {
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
        let Ok(mut bytes) = AggregateBytes::new(&self.namespace.budget.aggregate) else {
            // Even when the first page is unavailable, check the grant
            // that scan_documents would have read before visiting any row.
            self.request_prologue(false).await?;
            return Err(Busy);
        };
        let mut groups = Groups::new(&group_by, &measures, &mut bytes);
        let metadata = self
            .scan_documents(args.filter.as_ref(), &columns, None, |batch, rows| {
                groups.add(batch, rows)
            })
            .await?;
        Ok((
            AggregateOutput {
                groups: groups.finish(),
                metadata,
            },
            bytes,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ArrayRef;
    use serde_json::json;
    use std::sync::Arc;

    fn budget() -> AggregateBytes {
        AggregateBytes::new(&Arc::new(tokio::sync::Semaphore::new(4096))).unwrap()
    }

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
        let mut bytes = budget();
        let mut acc = Acc::default();
        let input = measure.input(batch).unwrap();
        for row in 0..batch.num_rows() {
            measure.add(&mut acc, &input, row, &mut bytes).unwrap();
        }
        measure.finish(acc)
    }

    #[test]
    fn large_finite_floats_overflow_only_when_the_result_does() {
        let batch = batch(&[1e308, 1e308, 1e308], &[0, 0, 0]);
        let average = run(AggregateOp::Avg, "f", AttributeType::Float, &batch);
        assert_eq!(average.as_f64(), Some(1e308));
        // A difference past the float range: the mean is still finite.
        let average = |floats: &[f64]| {
            let batch = self::batch(floats, &vec![0; floats.len()]);
            run(AggregateOp::Avg, "f", AttributeType::Float, &batch).as_f64()
        };
        let mean = average(&[1e308, -1e308, 1e308]).unwrap();
        assert!((mean - 1e308 / 3.0).abs() <= 1e293, "{mean}");
        // Large cancelling opposite-sign pairs, scaled zero-sum triples, and
        // cancelling subnormals stay exact without ULP drift or underflow.
        assert_eq!(
            average(&[10_000_000_000_000_000.0, -9_999_999_999_999_998.0]),
            Some(1.0)
        );
        assert_eq!(
            average(&[-10_000_000_000_000_000.0, 9_999_999_999_999_998.0]),
            Some(-1.0)
        );
        assert_eq!(average(&[1.0, 1.0, -2.0]), Some(0.0));
        let triple = 1.0 + 5.0 * f64::EPSILON;
        assert_eq!(average(&[triple, triple, -2.0 * triple]), Some(0.0));
        let scale = 2.0_f64.powi(1000);
        assert_eq!(average(&[scale, scale, -2.0 * scale]), Some(0.0));
        let min_sub = f64::from_bits(1);
        assert_eq!(average(&[min_sub, -min_sub]), Some(0.0));
        // The mean of a constant is that constant, to the bit.
        for value in [10.0, 0.3, -0.3, 1e-305, -1e-305] {
            assert_eq!(average(&[value; 10]), Some(value));
        }
        let sum = |values: &[f64]| {
            let batch = self::batch(values, &vec![0; values.len()]);
            run(AggregateOp::Sum, "f", AttributeType::Float, &batch).as_f64()
        };
        for x in [1e308, -1e308, f64::MAX, f64::MIN] {
            assert_eq!(sum(&[x, x, -x]), Some(x));
            assert_eq!(sum(&[x, -x, x]), Some(x));
            assert_eq!(sum(&[-x, x, x]), Some(x));
            assert_eq!(sum(&[x, x, x, -x, -x, -x, min_sub]), Some(min_sub));
            assert_eq!(sum(&[x, x]), None);
        }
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
                .map(|column| columns[*column].get(row).unwrap())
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

    /// Groups come in key order whatever order their rows come in; a count
    /// of the whole batch is the count of its rows.
    #[test]
    fn groups_come_in_key_order_and_counts_take_every_selected_row() {
        let ints: Vec<i64> = (0..MAX_AGGREGATE_GROUPS as i64).rev().collect();
        let floats: Vec<Option<f64>> = (0..ints.len())
            .map(|row| (row % 3 != 0).then_some(1.0))
            .collect();
        let batch = RecordBatch::try_from_iter([
            ("f", Arc::new(Float64Array::from(floats)) as ArrayRef),
            ("i", Arc::new(Int64Array::from(ints)) as ArrayRef),
        ])
        .unwrap();
        // Documents, and documents that hold `f`.
        let measures = [None, Some(("f".to_owned(), AttributeType::Float))].map(|column| Measure {
            op: AggregateOp::Count,
            column,
        });
        let by = [("i".to_owned(), AttributeType::Int)];
        let rows: Vec<usize> = (0..batch.num_rows()).collect();
        // Every row its own group, twice over, in descending key order.
        let mut bytes = budget();
        let mut groups = Groups::new(&by, &measures, &mut bytes);
        groups.add(&batch, &rows).unwrap();
        groups.add(&batch, &rows).unwrap();
        let output = groups.finish();
        let keys: Vec<i64> = output.iter().map(|g| g.key[0].as_i64().unwrap()).collect();
        assert_eq!(keys, (0..MAX_AGGREGATE_GROUPS as i64).collect::<Vec<_>>());
        assert!(output.iter().all(|g| g.values[0] == json!(2)));
        // One group more is refused.
        let mut bytes = budget();
        let mut groups = Groups::new(&by, &measures, &mut bytes);
        groups.add(&batch, &rows).unwrap();
        let extra = self::batch(&[1.0], &[-1]);
        assert!(matches!(groups.add(&extra, &[0]), Err(InvalidArgument)));
        // Without `group_by`: all rows, and some of them.
        for rows in [rows.clone(), vec![1, 3, 6]] {
            let mut bytes = budget();
            let mut groups = Groups::new(&[], &measures, &mut bytes);
            groups.add(&batch, &rows).unwrap();
            let present = rows.iter().filter(|row| *row % 3 != 0).count();
            assert_eq!(
                groups.finish()[0].values,
                [json!(rows.len()), json!(present)]
            );
        }
    }

    #[test]
    fn negative_zero_is_zero_in_a_key_and_a_minimum() {
        let batch = batch(&[-0.0, 0.0], &[0, 0]);
        let column = Column::of(&batch, "f", AttributeType::Float).unwrap();
        let keys: Vec<_> = (0..2)
            .map(|row| column.get(row).map(Scalar::owned))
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
