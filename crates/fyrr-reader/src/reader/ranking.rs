//! What ranks the candidates of the lanes besides their own scores: the values
//! a request boosts or caps, read for the rows the caller may read.
use super::*;
use crate::retrieval::{ValueCap as Cap, lane_row_ids};
use arrow_array::{Float64Array, Int64Array, TimestampMicrosecondArray};
use fyrr_core::attributes::AttributeType;

/// Validate every boost and cap before retrieval, even a zero-weight boost.
pub(super) fn check(attributes: &AttributeSchema, args: &QueryRequest) -> Result<()> {
    for boost in args.members.boosts.iter().flatten() {
        let kind = match boost.attribute() {
            "updated_at" => Some(AttributeType::Datetime),
            name => attributes.get(name).copied(),
        };
        let valid = match boost {
            Boost::Attribute { .. } => matches!(
                kind,
                Some(AttributeType::Int | AttributeType::Uint | AttributeType::Float)
            ),
            Boost::Recency { .. } => kind == Some(AttributeType::Datetime),
        };
        if !valid {
            return Err(InvalidArgument);
        }
    }
    for cap in args.members.caps.iter().flatten() {
        if !matches!(cap.attribute.as_str(), "author" | "project" | "source_type")
            && attributes.get(&cap.attribute) != Some(&AttributeType::String)
        {
            return Err(InvalidArgument);
        }
    }
    Ok(())
}

/// How the request selects hits from the candidates of the lanes. The values
/// of a capped attribute are read only for those candidates, which the caller
/// may read: `rows_by_id` refuses any other row.
pub(super) async fn inputs(
    reader: &PreparedReader,
    args: &QueryRequest,
    lanes: [&[Candidate]; 2],
) -> Result<(Bonus, Selection)> {
    let mut selection = Selection {
        records: args.members.group_documents == Some(false),
        caps: Vec::new(),
    };
    let boosts = args
        .members
        .boosts
        .iter()
        .flatten()
        .filter(|boost| boost.weight() > 0.0);
    let caps = args.members.caps.as_deref().unwrap_or_default();
    let mut names: Vec<_> = boosts
        .clone()
        .map(Boost::attribute)
        .chain(caps.iter().map(|cap| cap.attribute.as_str()))
        .collect();
    if names.is_empty() {
        return Ok((Bonus::new(), selection));
    }
    let row_ids = lane_row_ids(lanes);
    if row_ids.is_empty() {
        return Ok((Bonus::new(), selection));
    }
    names.sort_unstable();
    names.dedup();
    let batch = reader
        .rows_by_id(&row_ids, &names, PublicationInvalid)
        .await?;
    if ids(&batch)?.values().as_ref() != row_ids.as_slice() {
        return Err(StorageUnavailable);
    }
    for cap in caps {
        let values = strings(&batch, &cap.attribute)?;
        selection.caps.push(Cap {
            max: cap.max as usize,
            values: row_ids
                .iter()
                .zip(values)
                .filter_map(|(id, value)| Some((*id, value?.to_owned())))
                .collect(),
        });
    }
    let attributes = &reader.manifest.settings.namespace.attributes;
    let mut bonus = Bonus::new();
    for boost in boosts {
        let name = boost.attribute();
        match boost {
            Boost::Attribute {
                weight, midpoint, ..
            } => {
                let score = |x| weight * attribute(x, *midpoint);
                match attributes.get(name) {
                    Some(AttributeType::Int) => add(
                        &mut bonus,
                        &row_ids,
                        column::<Int64Array>(&batch, name, PublicationRowsInvalid)?.iter(),
                        |x| score(x as f64),
                    ),
                    Some(AttributeType::Uint) => add(
                        &mut bonus,
                        &row_ids,
                        column::<UInt64Array>(&batch, name, PublicationRowsInvalid)?.iter(),
                        |x| score(x as f64),
                    ),
                    Some(AttributeType::Float) => add(
                        &mut bonus,
                        &row_ids,
                        column::<Float64Array>(&batch, name, PublicationRowsInvalid)?.iter(),
                        score,
                    ),
                    _ => return Err(InvalidArgument),
                }
            }
            Boost::Recency {
                weight,
                midpoint,
                origin,
                ..
            } => {
                let times =
                    column::<TimestampMicrosecondArray>(&batch, name, PublicationRowsInvalid)?;
                let origin = origin.0.timestamp_micros();
                let midpoint = midpoint.as_millis() as f64;
                add(&mut bonus, &row_ids, times.iter(), |time| {
                    let distance = time.abs_diff(origin) as f64 / 1e3;
                    weight * recency(distance, midpoint)
                });
            }
        }
    }
    Ok((bonus, selection))
}

/// Accumulate in request order, including a zero term for each missing value.
fn add<T>(
    bonus: &mut Bonus,
    ids: &[u64],
    values: impl Iterator<Item = Option<T>>,
    score: impl Fn(T) -> f64,
) {
    for (&id, value) in ids.iter().zip(values) {
        *bonus.entry(id).or_default() += value.map_or(0.0, &score);
    }
}

/// `x / (x + midpoint)` for a midpoint above 0. A negative `x`, or one that is
/// no number, counts as 0. Computed from the ratio of the smaller to the
/// larger, so that no sum of two finite numbers overflows.
fn attribute(x: f64, midpoint: f64) -> f64 {
    let x = x.max(0.0);
    if x <= midpoint {
        let ratio = x / midpoint;
        ratio / (1.0 + ratio)
    } else {
        1.0 / (1.0 + midpoint / x)
    }
}

/// `midpoint / (midpoint + distance)`, both in the same unit, a midpoint above 0
/// and a distance of 0 or more.
fn recency(distance: f64, midpoint: f64) -> f64 {
    midpoint / (midpoint + distance)
}

#[cfg(test)]
#[path = "tests/boost.rs"]
mod tests;
