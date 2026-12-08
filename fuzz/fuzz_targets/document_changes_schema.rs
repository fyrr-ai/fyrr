//! `check_document_changes_schema` (and its `check_fields`) on the contract's
//! schema after a sequence of edits, against what its documentation says: every
//! contract field present once, of the same type (list item names aside) and
//! no weaker nullability; added fields nullable; no name twice at one level;
//! field order free; the contract named and of this major version.
#![no_main]

use arbitrary::Arbitrary;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use fyrr_core::connector::{check_document_changes_schema, document_changes_arrow_schema};
use libfuzzer_sys::fuzz_target;
use std::collections::HashMap;
use std::sync::Arc;

const CONTRACT_KEY: &str = "fyrr.contract";
const VERSION_KEY: &str = "fyrr.schema_version";

#[derive(Debug, Arbitrary)]
enum Edit {
    Remove(u8),
    Add {
        name: Name,
        kind: Kind,
        nullable: bool,
    },
    Duplicate(u8),
    SetNullable(u8, bool),
    Retype(u8, Kind),
    Swap(u8, u8),
    Version(u16, u16),
    Contract(bool),
}

/// Names of the contract's fields and new ones.
#[derive(Debug, Arbitrary)]
enum Name {
    Contract(u8),
    New(u8),
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum Kind {
    Utf8,
    LargeUtf8,
    Int64,
    UInt32,
    Float32,
    Boolean,
    Timestamp {
        utc: bool,
    },
    /// A list whose item is named `item`, or `element` as other producers name it.
    List {
        element: bool,
        of: Leaf,
        nullable: bool,
    },
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum Leaf {
    Utf8,
    Float32,
    Int64,
}

impl Kind {
    fn data_type(self) -> DataType {
        match self {
            Self::Utf8 => DataType::Utf8,
            Self::LargeUtf8 => DataType::LargeUtf8,
            Self::Int64 => DataType::Int64,
            Self::UInt32 => DataType::UInt32,
            Self::Float32 => DataType::Float32,
            Self::Boolean => DataType::Boolean,
            Self::Timestamp { utc } => {
                DataType::Timestamp(TimeUnit::Microsecond, utc.then(|| "UTC".into()))
            }
            Self::List {
                element,
                of,
                nullable,
            } => {
                let item = if element { "element" } else { "item" };
                let of = match of {
                    Leaf::Utf8 => DataType::Utf8,
                    Leaf::Float32 => DataType::Float32,
                    Leaf::Int64 => DataType::Int64,
                };
                DataType::List(Arc::new(Field::new(item, of, nullable)))
            }
        }
    }
}

/// Whether `found` may stand for `wanted`: equal, but for list item names, and
/// a list item no more nullable than the contract's.
fn compatible(wanted: &DataType, found: &DataType) -> bool {
    match (wanted, found) {
        (DataType::List(wanted), DataType::List(found)) => {
            (wanted.is_nullable() || !found.is_nullable())
                && compatible(wanted.data_type(), found.data_type())
        }
        _ => wanted == found,
    }
}

fuzz_target!(|edits: Vec<Edit>| {
    let contract = document_changes_arrow_schema();
    let names: Vec<String> = contract
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let mut fields: Vec<Field> = contract
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    let mut metadata: HashMap<String, String> = contract.metadata().clone();
    let major = metadata[VERSION_KEY].split('.').next().unwrap().to_owned();
    let pick = |fields: &Vec<Field>, index: u8| {
        (!fields.is_empty()).then(|| usize::from(index) % fields.len())
    };
    for edit in &edits {
        match *edit {
            Edit::Remove(index) => {
                if let Some(at) = pick(&fields, index) {
                    fields.remove(at);
                }
            }
            Edit::Add {
                ref name,
                kind,
                nullable,
            } => {
                let name = match name {
                    Name::Contract(index) => names[usize::from(*index) % names.len()].clone(),
                    Name::New(index) => format!("added{index}"),
                };
                fields.push(Field::new(name, kind.data_type(), nullable));
            }
            Edit::Duplicate(index) => {
                if let Some(at) = pick(&fields, index) {
                    fields.push(fields[at].clone());
                }
            }
            Edit::SetNullable(index, nullable) => {
                if let Some(at) = pick(&fields, index) {
                    fields[at] = fields[at].clone().with_nullable(nullable);
                }
            }
            Edit::Retype(index, kind) => {
                if let Some(at) = pick(&fields, index) {
                    fields[at] = fields[at].clone().with_data_type(kind.data_type());
                }
            }
            Edit::Swap(a, b) => {
                if let (Some(a), Some(b)) = (pick(&fields, a), pick(&fields, b)) {
                    fields.swap(a, b);
                }
            }
            Edit::Version(major, minor) => {
                metadata.insert(VERSION_KEY.into(), format!("{major}.{minor}"));
            }
            Edit::Contract(keep) => {
                if !keep {
                    metadata.insert(CONTRACT_KEY.into(), "another.contract".into());
                }
            }
        }
    }

    let documented = {
        let mut seen = std::collections::HashSet::new();
        let once = fields
            .iter()
            .all(|field| seen.insert(field.name().as_str()));
        let contract_fields = contract.fields().iter().all(|wanted| {
            fields
                .iter()
                .find(|found| found.name() == wanted.name())
                .is_some_and(|found| {
                    (wanted.is_nullable() || !found.is_nullable())
                        && compatible(wanted.data_type(), found.data_type())
                })
        });
        let additions = fields
            .iter()
            .filter(|found| !names.contains(found.name()))
            .all(Field::is_nullable);
        let version = metadata[VERSION_KEY].split('.').next() == Some(major.as_str());
        once && contract_fields
            && additions
            && version
            && contract.metadata()[CONTRACT_KEY] == metadata[CONTRACT_KEY]
    };
    let schema = Schema::new_with_metadata(fields, metadata);
    let checked = check_document_changes_schema(&schema);
    assert_eq!(checked.is_ok(), documented, "{checked:?} for {edits:?}");
});
