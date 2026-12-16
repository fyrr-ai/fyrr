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
    let pool = tokio::sync::Semaphore::new(1);
    let mut seen = Documents::new(&pool);
    let (mut rows, mut visited) = (Vec::new(), Vec::new());
    for batch in batches {
        new_documents(batch, &mut seen, &mut rows).unwrap();
        for row in &rows {
            visited.push((
                strings(batch, "root_id").unwrap().value(*row).to_owned(),
                strings(batch, "project").unwrap().value(*row).to_owned(),
            ));
        }
    }
    visited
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

    // One long key and scratch fit in a page. Seeing it again is free,
    // but retaining a second equally long key must fail mid-batch.
    let pool = tokio::sync::Semaphore::new(1);
    let mut seen = Documents::new(&pool);
    let root = "é".repeat(800);
    let mut rows = Vec::new();
    let first = ("s", root.as_str(), "first");
    new_documents(&batch(&[first]), &mut seen, &mut rows).unwrap();
    let next = batch(&[first, b, ("t", &root, "other")]);
    assert_eq!(new_documents(&next, &mut seen, &mut rows), Err(Busy));
    assert_eq!(rows, [1]);
    drop(seen);
    assert!(pool.try_acquire().is_ok());

    // A source that ends where another begins is not the same document: the
    // key holds the length of the source.
    assert_eq!(
        visited(&[batch(&[("ab", "c", "one"), ("a", "bc", "two")])]),
        [("c".into(), "one".into()), ("bc".into(), "two".into())]
    );
}

/// A batch of `(updated_at, root_id, record_id)` rows of one source.
fn listed(rows: &[(i64, &str, &str)]) -> RecordBatch {
    let column = |values: Vec<&str>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    RecordBatch::try_from_iter([
        (
            "updated_at",
            Arc::new(arrow_array::Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
        ("source_id", column(rows.iter().map(|_| "s").collect())),
        ("root_id", column(rows.iter().map(|row| row.1).collect())),
        ("record_id", column(rows.iter().map(|row| row.2).collect())),
        (
            "_rowid",
            Arc::new(arrow_array::UInt64Array::from_iter_values(
                0..rows.len() as u64,
            )),
        ),
    ])
    .unwrap()
}

/// The `(root_id, record_id)` of the first `page_end` documents of `batches`,
/// newest first.
fn first(batches: &[RecordBatch], page_end: usize) -> Vec<(String, String)> {
    let order = [
        ordering("updated_at", false),
        ordering("source_id", true),
        ordering("root_id", true),
        ordering("record_id", true),
    ];
    let mut page = FirstDocuments::new(&order, page_end);
    for batch in batches {
        page.push(batch).unwrap();
    }
    page.kept
        .into_values()
        .map(|hit| (hit.root, hit.record.unwrap()))
        .collect()
}

#[test]
fn a_listing_keeps_the_first_row_of_each_document_across_batches() {
    // `a` has a better row in the second batch than in the first, `c` in the
    // third; `e` comes last and is newest, so it pushes `d` and then `c` out
    // of a short page.
    let batches = [
        listed(&[
            (5, "a", "a2"),
            (4, "b", "b1"),
            (3, "c", "c2"),
            (1, "d", "d1"),
        ]),
        listed(&[(1, "d", "d2"), (5, "a", "a1"), (2, "f", "f1")]),
        listed(&[(6, "e", "e1"), (3, "c", "c1"), (5, "a", "a3")]),
    ];
    let page = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(root, record)| (root.to_string(), record.to_string()))
            .collect()
    };
    assert_eq!(
        first(&batches, 10),
        page(&[
            ("e", "e1"),
            ("a", "a1"),
            ("b", "b1"),
            ("c", "c1"),
            ("f", "f1"),
            ("d", "d1")
        ])
    );
    assert_eq!(
        first(&batches, 4),
        page(&[("e", "e1"), ("a", "a1"), ("b", "b1"), ("c", "c1")])
    );
    assert_eq!(first(&batches, 2), page(&[("e", "e1"), ("a", "a1")]));
    // One batch, its rows in any order.
    let rows = [
        (5, "a", "a2"),
        (4, "b", "b1"),
        (5, "a", "a1"),
        (6, "e", "e1"),
    ];
    assert_eq!(
        first(&[listed(&rows)], 2),
        page(&[("e", "e1"), ("a", "a1")])
    );
    assert!(first(&[listed(&[])], 2).is_empty());

    // Doubling path: top document has many records in one batch so `best`
    // must double past them to find the second distinct document.
    let doubled: Vec<(i64, &str, &str)> = [
        (10, "český", "r09"),
        (10, "český", "r02"),
        (10, "český", "r05"),
        (10, "český", "r01"),
        (10, "český", "r04"),
        (10, "český", "r03"),
        (10, "český", "r08"),
        (10, "český", "r07"),
        (10, "český", "r06"),
        (5, "日本語", "r2"),
        (5, "日本語", "r1"),
        (1, "ascii", "r1"),
    ]
    .into_iter()
    .collect();
    assert_eq!(
        first(&[listed(&doubled)], 2),
        page(&[("český", "r01"), ("日本語", "r1")])
    );

    // Nulls sort first ascending and last descending (matching `ordering()`),
    // and floats (including signed zeros and NaN) follow Arrow's total float ordering.
    let typed = RecordBatch::try_from_iter([
        (
            "score",
            Arc::new(arrow_array::Float64Array::from(vec![
                None,
                Some(f64::NAN),
                Some(0.0),
                Some(-0.0),
                Some(-1.5),
            ])) as ArrayRef,
        ),
        (
            "source_id",
            Arc::new(StringArray::from(vec!["s"; 5])) as ArrayRef,
        ),
        (
            "root_id",
            Arc::new(StringArray::from(vec![
                "null", "nan", "pos0", "neg0", "neg",
            ])) as ArrayRef,
        ),
        (
            "record_id",
            Arc::new(StringArray::from(vec!["r1"; 5])) as ArrayRef,
        ),
        (
            "_rowid",
            Arc::new(arrow_array::UInt64Array::from_iter_values(0..5)),
        ),
    ])
    .unwrap();
    for (asc, want) in [
        (true, ["null", "neg", "neg0", "pos0", "nan"]),
        (false, ["nan", "pos0", "neg0", "neg", "null"]),
    ] {
        let order = [
            ordering("score", asc),
            ordering("source_id", true),
            ordering("root_id", true),
            ordering("record_id", true),
        ];
        let mut kept = FirstDocuments::new(&order, 5);
        kept.push(&typed).unwrap();
        let got: Vec<&str> = kept.kept.values().map(|hit| &*hit.root).collect();
        assert_eq!(got, want, "asc={asc}");
    }
}
