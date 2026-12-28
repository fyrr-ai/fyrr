//! The rows a commit writes, in steps of at most a group's rows and bytes.
use crate::{Result, WriterError};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, OffsetSizeTrait, RecordBatch, RecordBatchIterator};
use arrow_buffer::ArrowNativeType;
use fyrr_core::config::Config;
use lance::dataset::WriteParams;
use lance::dataset::fragment::write::FragmentCreateBuilder;
use lance::session::Session;
use lance::table::format::Fragment;
use std::sync::Arc;

/// Writes `rows` in [`Steps`]: the caller stages them as one change of the
/// dataset, so what it rewrites is never refused for its size.
pub(crate) async fn write_rows(
    config: &Config,
    rows: Vec<RecordBatch>,
    session: Option<Arc<Session>>,
) -> Result<Vec<Fragment>> {
    let mut steps = Steps {
        session,
        ..Default::default()
    };
    for row in rows {
        steps.push(config, row).await?;
    }
    steps.finish(config).await
}

/// Writes `rows` as data files, unbounded: the caller bounds what it holds.
async fn write_fragments(
    config: &Config,
    rows: Vec<RecordBatch>,
    session: Option<Arc<Session>>,
) -> Result<Vec<Fragment>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let params = WriteParams {
        store_params: Some(crate::prepare::store_params(config)?),
        session,
        ..Default::default()
    };
    // Rows with attribute columns and rows without (a document's marker) are
    // written apart: a fragment has one schema.
    let dimensions = config.embedding.vector_dimensions();
    let element = config.namespace.settings.dense_element;
    let built_in = crate::prepare::schema(dimensions, element);
    let mut groups: Vec<(arrow_schema::SchemaRef, Vec<RecordBatch>)> = Vec::new();
    for row in rows {
        let extra: Vec<_> = row
            .schema()
            .fields()
            .iter()
            .skip(built_in.fields().len())
            .map(|f| arrow_schema::Field::new(f.name(), f.data_type().clone(), true))
            .collect();
        let schema = if extra.is_empty() {
            built_in.clone()
        } else {
            crate::prepare::schema_with(dimensions, element, extra)
        };
        match groups.iter_mut().find(|(known, _)| *known == schema) {
            Some((_, batches)) => batches.push(row),
            None => groups.push((schema, vec![row])),
        }
    }
    let mut fragments = Vec::new();
    for (schema, batches) in groups {
        // One batch per schema: Lance writes each batch it is given apart, so
        // rows held one by one would cost their write per row.
        let batch = arrow_select::concat::concat_batches(&schema, &batches)
            .map_err(|_| WriterError::FragmentWriteFailed)?;
        drop(batches);
        fragments.extend(
            FragmentCreateBuilder::new(&fyrr_storage::dataset_uri(config))
                .write_params(&params)
                .write_fragments(RecordBatchIterator::new([Ok(batch)], schema))
                .await
                .map_err(|_| WriterError::FragmentWriteFailed)?,
        );
    }
    Ok(fragments)
}

pub(crate) const ROW_OVERHEAD_BYTES: u64 = 16384;

/// Adds the rows of `batch`, loaded from storage, to the `(rows, bytes)` held so
/// far, the lists of a multi-vector attribute included, and checks the total
/// against the bounds of a group: a patch holds the stored rows it loads, so
/// those that are too many are refused as they are loaded.
pub(crate) fn hold_rows(config: &Config, held: &mut (u64, u64), batch: &RecordBatch) -> Result<()> {
    let (count, bytes) = row_size(std::slice::from_ref(batch))?;
    held.0 = held.0.saturating_add(count);
    held.1 = held
        .1
        .saturating_add(bytes.saturating_sub(ROW_OVERHEAD_BYTES));
    if held.0 > fyrr_storage::group_max_rows()
        || held.1.saturating_add(ROW_OVERHEAD_BYTES) > config.writer.commit.group_max_bytes.as_u64()
    {
        return Err(WriterError::EnvelopeBoundsInvalid);
    }
    Ok(())
}

pub(crate) fn row_size(rows: &[RecordBatch]) -> Result<(u64, u64)> {
    let count = rows.iter().map(|b| b.num_rows() as u64).sum::<u64>();
    let bytes = rows
        .iter()
        .flat_map(|b| b.columns())
        .try_fold(ROW_OVERHEAD_BYTES, |sum, a| {
            sum.checked_add(column_size(a)?)
                .ok_or(WriterError::EnvelopeBoundsInvalid)
        })?;
    Ok((count, bytes))
}

fn column_size(a: &ArrayRef) -> Result<u64> {
    if let Some(list) = a.as_any().downcast_ref::<ListArray>() {
        let mut bytes = (list.len() as u64 + 1) * 4 + list.len().div_ceil(8) as u64;
        for row in 0..list.len() {
            if !list.is_null(row) {
                bytes += list
                    .value(row)
                    .to_data()
                    .get_slice_memory_size()
                    .map_err(|_| WriterError::ChangedRowsInvalid)? as u64;
            }
        }
        return Ok(bytes);
    }
    let bytes = a.to_data().get_slice_memory_size();
    Ok(bytes.map_err(|_| WriterError::ChangedRowsInvalid)? as u64)
}

/// What [`column_size`] gives the row `row` of `a` alone, without slicing it.
pub(crate) fn row_column_size(a: &dyn Array, row: usize) -> Result<u64> {
    let Some(list) = a.as_list_opt::<i32>() else {
        return slice_size(a, row, row + 1);
    };
    let offsets = list.value_offsets();
    let values = if list.is_null(row) {
        0
    } else {
        slice_size(
            list.values().as_ref(),
            offsets[row].as_usize(),
            offsets[row + 1].as_usize(),
        )?
    };
    Ok(2 * 4 + 1 + values)
}

/// The bytes Arrow gives the rows `start..end` of `a` as a slice, from the widths
/// and offsets of its buffers: a null bitmap counts only when one of them is null.
/// A kind not handled here is sliced and sized by Arrow.
fn slice_size(a: &dyn Array, start: usize, end: usize) -> Result<u64> {
    use arrow_schema::DataType::{
        Binary, Boolean, FixedSizeBinary, FixedSizeList, LargeBinary, LargeUtf8, Utf8,
    };
    fn spanned<O: OffsetSizeTrait>(offsets: &[O], start: usize, end: usize) -> usize {
        (end - start + 1) * std::mem::size_of::<O>() + (offsets[end] - offsets[start]).as_usize()
    }
    let len = end - start;
    let data = match a.data_type() {
        Boolean => Some(len.div_ceil(8)),
        Utf8 => a
            .as_string_opt::<i32>()
            .map(|s| spanned(s.value_offsets(), start, end)),
        LargeUtf8 => a
            .as_string_opt::<i64>()
            .map(|s| spanned(s.value_offsets(), start, end)),
        Binary => a
            .as_binary_opt::<i32>()
            .map(|b| spanned(b.value_offsets(), start, end)),
        LargeBinary => a
            .as_binary_opt::<i64>()
            .map(|b| spanned(b.value_offsets(), start, end)),
        FixedSizeBinary(width) => usize::try_from(*width).ok().map(|width| len * width),
        FixedSizeList(..) => match a.as_fixed_size_list_opt() {
            Some(list) => {
                let size = list.value_length().as_usize();
                let values = slice_size(list.values().as_ref(), start * size, end * size)?;
                Some(usize::try_from(values).map_err(|_| WriterError::ChangedRowsInvalid)?)
            }
            None => None,
        },
        kind => kind.primitive_width().map(|width| len * width),
    };
    let Some(data) = data else {
        let bytes = a.slice(start, len).to_data().get_slice_memory_size();
        return Ok(bytes.map_err(|_| WriterError::ChangedRowsInvalid)? as u64);
    };
    let nulls = a
        .nulls()
        .is_some_and(|n| n.slice(start, len).null_count() > 0);
    Ok((data + if nulls { len.div_ceil(8) } else { 0 }) as u64)
}

/// What a column of strings holds at most in one batch: the offsets of its array, and
/// of the strings of its lists, have 32 bits.
pub(crate) const COLUMN_BYTES: u64 = 3 * 512 * 1024 * 1024;

/// Whether the offsets of an array of `kind` count bytes.
fn of_strings(kind: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType::{Binary, List, Utf8};
    match kind {
        Utf8 | Binary => true,
        List(item) => matches!(item.data_type(), Utf8 | Binary),
        _ => false,
    }
}

/// The rows that a scan of rows with their metadata reads at a time, and about the
/// bytes of them.
pub(crate) const STEP_ROWS: usize = 64;
pub(super) const STEP_BYTES: u64 = 64 * 1024 * 1024;
/// What the metadata of a row holds at most, escaped as JSON: the IDs of its document's
/// containers, the tokens of these and of its readers, and those of its section.
const MAX_ROW_METADATA: usize =
    fyrr_core::limits::MAX_READERS * ((2 * fyrr_core::limits::MAX_ID_BYTES + 3) + 3 * 80);
// Lance reads the rows of a step that it found without an index as one batch, whatever
// their bytes: a column of them fits an Arrow array.
const _: () = assert!(STEP_ROWS * MAX_ROW_METADATA < i32::MAX as usize);

/// Reads `scan` a step at a time, in one place for every scan of the commit that reads
/// the metadata of rows. With a bound on bytes Lance joins the batches of no two
/// fragments that an index found.
pub(crate) fn in_steps(
    scan: &mut lance::dataset::scanner::Scanner,
) -> &lance::dataset::scanner::Scanner {
    scan.batch_size(STEP_ROWS)
        .batch_size_bytes(STEP_BYTES)
        .batch_readahead(1)
        .fragment_readahead(1)
}

/// Rows written in steps of at most a group's rows and bytes, and of no column of
/// strings over [`COLUMN_BYTES`], or of one row that is over them alone: the rows of
/// a step not yet written, and the fragments of those written.
pub(crate) struct Steps {
    pub(super) session: Option<Arc<Session>>,
    pub(super) rows: Vec<RecordBatch>,
    pub(super) held: (u64, u64),
    /// The bytes of each column of strings held, and their bound.
    pub(super) columns: Vec<u64>,
    pub(super) column: u64,
    pub(super) fragments: Vec<Fragment>,
}

impl Default for Steps {
    fn default() -> Self {
        Self {
            session: None,
            rows: Vec::new(),
            held: (0, 0),
            columns: Vec::new(),
            column: COLUMN_BYTES,
            fragments: Vec::new(),
        }
    }
}

impl Steps {
    /// Holds the rows of `batch`, and writes the step held first when a row
    /// would put it over. The rows of `batch` in one step are held as one
    /// slice: a step of one-row batches costs its write per row.
    pub(crate) async fn push(&mut self, config: &Config, batch: RecordBatch) -> Result<()> {
        let schema = batch.schema();
        let strings: Vec<_> = (schema.fields().iter())
            .map(|field| of_strings(field.data_type()))
            .collect();
        let mut sizes = vec![0; batch.num_columns()];
        let mut start = 0;
        for row in 0..batch.num_rows() {
            let mut bytes = 0;
            for ((size, column), &of_strings) in sizes.iter_mut().zip(batch.columns()).zip(&strings)
            {
                let one = row_column_size(column.as_ref(), row)?;
                bytes += one;
                *size = if of_strings { one } else { 0 };
            }
            if self.columns.len() < sizes.len() {
                self.columns.resize(sizes.len(), 0);
            }
            if (!self.rows.is_empty() || row > start)
                && (self.held.0 + 1 > fyrr_storage::group_max_rows()
                    || (self.columns.iter().zip(&sizes))
                        .any(|(held, size)| held + size > self.column)
                    || ROW_OVERHEAD_BYTES
                        .saturating_add(self.held.1)
                        .saturating_add(bytes)
                        > config.writer.commit.group_max_bytes.as_u64())
            {
                if row > start {
                    self.rows.push(batch.slice(start, row - start));
                }
                start = row;
                self.held = (0, 0);
                self.columns.fill(0);
                let full = std::mem::take(&mut self.rows);
                self.fragments
                    .extend(write_fragments(config, full, self.session.clone()).await?);
            }
            self.held = (self.held.0 + 1, self.held.1.saturating_add(bytes));
            for (held, size) in self.columns.iter_mut().zip(&sizes) {
                *held += size;
            }
        }
        if batch.num_rows() > start {
            self.rows.push(batch.slice(start, batch.num_rows() - start));
        }
        Ok(())
    }

    /// The rows held and not yet written, in the order they were pushed.
    #[cfg(test)]
    pub(crate) fn held(&self) -> &[RecordBatch] {
        &self.rows
    }

    /// Writes the step held and gives the fragments of every step.
    pub(crate) async fn finish(mut self, config: &Config) -> Result<Vec<Fragment>> {
        self.fragments
            .extend(write_fragments(config, self.rows, self.session).await?);
        Ok(self.fragments)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::{
        BooleanBuilder, FixedSizeBinaryBuilder, FixedSizeListBuilder, Float16Builder,
        Float32Builder, ListBuilder, StringBuilder,
    };
    use arrow_array::{
        BinaryArray, Float64Array, Int64Array, LargeBinaryArray, LargeStringArray, NullArray,
        StringArray, TimestampMicrosecondArray, UInt64Array,
    };
    use std::sync::Arc;

    /// A row is sized as `column_size` sizes it sliced alone, for every kind of
    /// column a commit writes, with nulls, and in arrays that are slices themselves.
    #[test]
    fn a_row_is_sized_as_its_slice() {
        let mut vectors = FixedSizeListBuilder::new(Float16Builder::new(), 2);
        let mut lists = ListBuilder::new(FixedSizeListBuilder::new(Float32Builder::new(), 2));
        let mut tokens = ListBuilder::new(StringBuilder::new());
        let mut flags = BooleanBuilder::new();
        let mut ids = FixedSizeBinaryBuilder::new(4);
        for row in 0..6 {
            for value in [row as f32, 1.0] {
                vectors.values().append_value(half::f16::from_f32(value));
            }
            vectors.append(row != 2);
            for _ in 0..row % 3 {
                lists.values().values().append_slice(&[1.0, row as f32]);
                lists.values().append(row != 4);
            }
            lists.append(row != 1);
            for token in ["tok:a", "tok:žluť"].iter().take(row % 3) {
                tokens.values().append_value(token);
            }
            tokens.append(row != 3);
            flags.append_option((row != 5).then_some(row % 2 == 0));
            match row {
                1 => ids.append_null(),
                _ => ids.append_value([row as u8; 4]).unwrap(),
            }
        }
        let text = [Some("a"), None, Some("zażółć"), Some(""), Some("bb"), None];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(text.to_vec())),
            Arc::new(StringArray::from(vec!["x"; 6])),
            Arc::new(LargeStringArray::from(text.to_vec())),
            Arc::new(BinaryArray::from(
                text.map(|t| t.map(str::as_bytes)).to_vec(),
            )),
            Arc::new(LargeBinaryArray::from(
                text.map(|t| t.map(str::as_bytes)).to_vec(),
            )),
            Arc::new(Int64Array::from(vec![
                Some(1),
                None,
                Some(3),
                None,
                Some(5),
                Some(6),
            ])),
            Arc::new(UInt64Array::from(vec![1, 2, 3, 4, 5, 6])),
            Arc::new(Float64Array::from(vec![1.0; 6])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1); 6]).with_timezone("UTC")),
            Arc::new(NullArray::new(6)),
            Arc::new(flags.finish()),
            Arc::new(ids.finish()),
            Arc::new(vectors.finish()),
            Arc::new(lists.finish()),
            Arc::new(tokens.finish()),
        ];
        for column in columns {
            for column in [column.clone(), column.slice(1, 4)] {
                for row in 0..column.len() {
                    assert_eq!(
                        row_column_size(column.as_ref(), row).unwrap(),
                        column_size(&column.slice(row, 1)).unwrap(),
                        "{} row {row}",
                        column.data_type()
                    );
                }
            }
        }
    }
}
