use super::*;
use arrow_array::{ArrayRef, StringArray};
use std::sync::Arc;

/// A scanned batch of `(source_id, root_id, project)` rows.
fn batch(rows: &[(&str, &str, &str)]) -> RecordBatch {
    let column = |values: Vec<&str>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    RecordBatch::try_from_iter([
        ("source_id", column(rows.iter().map(|row| row.0).collect())),
        ("root_id", column(rows.iter().map(|row| row.1).collect())),
        ("project", column(rows.iter().map(|row| row.2).collect())),
    ])
    .unwrap()
}

/// The `(root_id, project)` of each row the scan visits, over `batches` in order.
fn visited(batches: &[RecordBatch]) -> Vec<(String, String)> {
    let mut seen = BTreeSet::new();
    let mut rows = Vec::new();
    for batch in batches {
        visit_new_documents(batch, &mut seen, |batch, row| {
            rows.push((
                strings(batch, "root_id")?.value(row).to_owned(),
                strings(batch, "project")?.value(row).to_owned(),
            ));
            Ok(())
        })
        .unwrap();
    }
    rows
}

#[test]
fn a_document_counts_once_by_its_first_row_wherever_its_rows_are() {
    let a1 = ("s", "a", "first");
    let a2 = ("s", "a", "second");
    let b = ("s", "b", "web");
    let expected = [("a".into(), "first".into()), ("b".into(), "web".into())];
    // Rows of `a` split across two batches.
    assert_eq!(visited(&[batch(&[a1, b]), batch(&[a2])]), expected);
    // Rows of `a` with a row of another document between them.
    assert_eq!(visited(&[batch(&[a1, b, a2])]), expected);
    // Rows of `a` one after the other.
    assert_eq!(visited(&[batch(&[a1, a2, b])]), expected);
    // The same root in two sources is two documents.
    assert_eq!(
        visited(&[batch(&[a1, ("t", "a", "other")])]),
        [("a".into(), "first".into()), ("a".into(), "other".into())]
    );
    assert!(visited(&[batch(&[])]).is_empty());
}
