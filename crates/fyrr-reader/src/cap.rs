//! Caps on the hits per value of an attribute: what each candidate holds of the
//! attributes a request caps, read for the rows the caller may read.
use crate::error::*;
use crate::retrieval::{Bonus, Candidate, Selection, ValueCap as Cap, lane_row_ids};
use crate::search::{PreparedReader, ids, strings};
use fyrr_core::attributes::AttributeType;
use fyrr_core::http_api::QueryRequest;
use fyrr_core::mcp::ValueCap;

// shortcut: only text values can be capped; cap a number or a flag when a request needs it.
/// The columns of a document, besides the declared `string` attributes, that a
/// cap may name.
const BUILT_IN: [&str; 3] = ["author", "project", "source_type"];

/// Refuses a cap on a column that is neither one of `BUILT_IN` nor a declared
/// `string` attribute.
pub(crate) fn check(reader: &PreparedReader, caps: Option<&[ValueCap]>) -> Result<()> {
    for cap in caps.into_iter().flatten() {
        if !BUILT_IN.contains(&cap.attribute.as_str())
            && reader
                .manifest
                .settings
                .namespace
                .attributes
                .get(&cap.attribute)
                .copied()
                != Some(AttributeType::String)
        {
            return Err(InvalidArgument);
        }
    }
    Ok(())
}

/// How the request selects hits from the candidates of the lanes. The values
/// of a capped attribute are read only for those candidates, which the caller
/// may read: `rows_by_id` refuses any other row.
pub(crate) async fn ranking_inputs(
    reader: &PreparedReader,
    args: &QueryRequest,
    lanes: [&[Candidate]; 2],
) -> Result<(Bonus, Selection)> {
    let mut selection = Selection {
        records: args.members.group_documents == Some(false),
        caps: Vec::new(),
    };
    let boosts: Vec<_> = args
        .members
        .boosts
        .iter()
        .flatten()
        .filter(|boost| boost.weight() > 0.0)
        .collect();
    let caps = args.members.caps.as_deref().unwrap_or_default();
    if boosts.is_empty() && caps.is_empty() {
        return Ok((Bonus::new(), selection));
    }
    let row_ids = lane_row_ids(lanes);
    if row_ids.is_empty() {
        return Ok((Bonus::new(), selection));
    }
    let mut names: Vec<_> = boosts
        .iter()
        .map(|boost| boost.attribute())
        .chain(caps.iter().map(|cap| cap.attribute.as_str()))
        .collect();
    names.sort_unstable();
    names.dedup();
    let batch = reader
        .rows_by_id(&row_ids, &names, PublicationInvalid)
        .await?;
    let rows = ids(&batch)?;
    if rows.values().as_ref() != row_ids.as_slice() {
        return Err(StorageUnavailable);
    }
    for cap in caps {
        let values = strings(&batch, &cap.attribute)?;
        selection.caps.push(Cap {
            max: cap.max as usize,
            values: rows
                .values()
                .iter()
                .zip(values)
                .filter_map(|(id, value)| Some((*id, value?.to_owned())))
                .collect(),
        });
    }
    Ok((crate::boost::bonuses(reader, &boosts, &batch)?, selection))
}
