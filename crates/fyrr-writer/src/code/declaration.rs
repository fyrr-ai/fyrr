//! The content of one declaration, for a finding that cites it.
use super::{is_name, language, syntax};
use fyrr_core::limits::{Json, digest, digest_json};
use serde::Serialize;
use std::cell::RefCell;
use std::collections::HashMap;
use tree_sitter::{Language, Node};

/// Why a cited declaration no longer supports a finding. What cannot be checked
/// comes first, so that it also hides the state of every other declaration.
#[derive(Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Lost {
    CannotCheck,
    /// The file itself is gone, and no other one has the declaration.
    #[serde(rename = "cannot_check")]
    NoFile,
    SeveralCopies,
    Removed,
    Changed,
}

/// The name of each declaration, and its content digest if a finding can cite it.
/// None if the names are not certain.
type Declarations = Option<Vec<(String, Option<String>)>>;

thread_local! {
    /// By language and digest of the whole file. Each check still reads the file, but
    /// the same bytes are parsed only once. Holds at most 64 files.
    static PARSED: RefCell<HashMap<(&'static str, String), Declarations>> = RefCell::default();
}

/// Whether a finding can cite a declaration in a file with this extension.
pub(crate) fn supported(path: &str) -> bool {
    language(path).is_some()
}

/// The digest of the only declaration with exactly this qualified name.
pub(crate) fn declaration(path: &str, data: &[u8], name: &str) -> Result<String, Lost> {
    let (language, grammar) = language(path)
        .filter(|_| is_name(name))
        .ok_or(Lost::CannotCheck)?;
    PARSED.with_borrow_mut(|parsed| {
        if parsed.len() >= 64 {
            parsed.clear();
        }
        let all = parsed
            .entry((language, digest(data)))
            .or_insert_with(|| declarations(data, language, &grammar))
            .as_ref()
            .ok_or(Lost::CannotCheck)?;
        // Rust reads `r#brew` as `brew`, and `Cup< u8 >` as `Cup<u8>`.
        let plain = |name: &str| {
            let name: String = name.split_whitespace().collect();
            name.replace("r#", "")
        };
        let same = |name: &str| {
            let name = plain(name);
            all.iter()
                .filter(move |(declared, _)| plain(declared) == name)
        };
        // A later class or function replaces the whole earlier one in these languages.
        let replaced = matches!(language, "python" | "javascript" | "jsx")
            && name
                .match_indices('.')
                .any(|(end, _)| same(&name[..end]).nth(1).is_some());
        let mut found = same(name);
        match (found.next(), found.next()) {
            (None, _) => Err(Lost::Removed),
            (Some((declared, Some(digest))), None) if declared == name && !replaced => {
                Ok(digest.clone())
            }
            _ => Err(Lost::CannotCheck),
        }
    })
}

fn declarations(data: &[u8], language: &str, grammar: &Language) -> Declarations {
    let source = str::from_utf8(data).ok()?;
    let mut all = None;
    // A long signature is an error only for a reply that shows it.
    _ = syntax::definitions(source, grammar, language, |root, names| {
        all = Some(contents(source, language, root, names));
    });
    all.filter(|all| !all.iter().any(|(name, _)| ambiguous(name, language)))
}

/// Whether the language can read this name as another one with different bytes. One
/// such name makes the whole file uncertain. Python and Rust compare names after
/// Unicode normalization (NFKC and NFC), which keeps every character listed here.
/// Python also reads `__brew` in `class Cup` as `_Cup__brew`. JavaScript and TypeScript
/// members can have a quoted, escaped, computed or numeric name.
fn ambiguous(name: &str, language: &str) -> bool {
    let parts: Vec<_> = name.split('.').collect();
    let other = match language {
        "python" => parts.iter().enumerate().any(|(depth, part)| {
            parts[..depth]
                .iter()
                .any(|class| part.starts_with(&format!("_{}__", class.trim_start_matches('_'))))
        }),
        "javascript" | "jsx" | "typescript" | "tsx" => {
            // The only computed name that is certain is `[Symbol.name]`.
            let symbol = |computed: &str| {
                computed
                    .strip_prefix("Symbol.")
                    .and_then(|rest| rest.split_once(']'))
                    .is_some_and(|(name, _)| name.chars().all(|c| c.is_ascii_alphanumeric()))
            };
            name.contains(['"', '\'', '\\'])
                || name.split('[').skip(1).any(|computed| !symbol(computed))
                || parts
                    .iter()
                    .any(|part| part.starts_with(|c: char| c.is_ascii_digit()))
        }
        _ => false,
    };
    other
        || matches!(language, "python" | "rust")
            && !name.chars().all(|c| {
                matches!(c,
                '\0'..='\x7f'
                // Latin
                | 'À'..='ı' | 'Ĵ'..='ľ' | 'Ł'..='ň' | 'Ŋ'..='ž'
                // Greek and Cyrillic
                | 'Α'..='ώ' | 'Ѐ'..='џ'
                // Japanese, Chinese and Korean
                | 'ぁ'..='ゖ' | 'ァ'..='ヺ' | '一'..='\u{9fff}' | '가'..='힣')
            })
}

/// The names that this node declares although a finding cannot cite it. Such a
/// declaration can replace one with the same name. `let` and `const` cannot: next to
/// a function or class the language refuses them, and a TypeScript type is a separate
/// thing. `parent` is the kind of the node around it.
fn uncitable<'s>(source: &'s str, node: Node<'_>, parent: &str) -> Vec<&'s str> {
    let field = match node.kind() {
        "const_item" | "static_item" | "const_spec" | "var_spec" => "name",
        "generator_function_declaration" | "public_field_definition" => "name",
        "variable_declarator" if parent == "variable_declaration" => "name",
        "for_in_statement"
            if node
                .child_by_field_name("kind")
                .is_some_and(|kind| kind.kind() == "var") =>
        {
            "left"
        }
        "field_definition" => "property",
        "type_alias_statement" => "left",
        _ => return Vec::new(),
    };
    let mut names = Vec::new();
    for name in node.children_by_field_name(field, &mut node.walk()) {
        let text = &source[name.byte_range()];
        if name.kind().ends_with("_pattern") {
            // `var {a: [brew = 1]} = b` declares `brew`. The key `a` has another kind.
            // A name in a default value counts too, which only withholds more.
            let mut parts = vec![name];
            while let Some(part) = parts.pop() {
                if matches!(
                    part.kind(),
                    "identifier" | "shorthand_property_identifier_pattern" | "undefined"
                ) {
                    names.push(&source[part.byte_range()]);
                }
                parts.extend(part.named_children(&mut part.walk()));
            }
        } else if name.kind() == "type" {
            // A Python type alias can have parameters, as in `type Cup[T] = list[T]`.
            names.extend(text.split('[').next());
        } else if name.is_named() {
            names.push(text);
        }
    }
    names
}

/// What precedes the current node in one of the nodes around it and applies to it.
struct Level<'s> {
    kind: &'s str,
    /// The qualified name of the closest declaration around the current node.
    scope: Option<&'s str>,
    block: bool,
    /// Only a directive such as `"use strict"` was passed so far.
    start: bool,
    /// Decorators and attributes, or the whole header if this is not a block.
    attached: Vec<&'s str>,
    /// What applies to the rest of the file or block.
    whole: Vec<&'s str>,
}

impl<'s> Level<'s> {
    fn pass(&mut self, source: &'s str, language: &str, node: Node<'_>) {
        let text = &source[node.byte_range()];
        // Go has directives such as `//go:noinline` in place of attributes.
        let directive = language == "go"
            && text
                .strip_prefix("//")
                .is_some_and(|text| text.starts_with(|c: char| c.is_ascii_lowercase()));
        let whole = match node.kind() {
            // JavaScript has directives only at the start of a program or function.
            "expression_statement" => {
                self.start && node.named_child(0).is_some_and(|c| c.kind() == "string")
            }
            "inner_attribute_item" | "future_import_statement" | "package_clause" => true,
            // A Go build constraint in either form.
            "comment" => {
                text.starts_with("//go:build")
                    || text
                        .strip_prefix("//")
                        .is_some_and(|text| text.trim_start().starts_with("+build"))
            }
            _ => false,
        };
        self.start &=
            whole || !node.is_named() || node.is_extra() || node.kind() == "hash_bang_line";
        if whole {
            // An old `// +build` line counts only with an empty line after it.
            let after = &source[node.end_byte()..];
            let space = match node.kind() {
                "comment" => after.len() - after.trim_start().len(),
                _ => 0,
            };
            self.whole
                .push(&source[node.start_byte()..node.end_byte() + space]);
        } else if directive
            || (!self.block && !node.is_extra())
            || matches!(node.kind(), "attribute_item" | "decorator")
        {
            self.attached.push(text);
        } else if !node.is_extra() {
            self.attached.clear();
        }
    }
}

/// The digest of each declaration with everything that applies to it from outside its
/// own node: decorators, attributes and the header of each block around it. Without
/// the headers, the same method of another class or trait could pass for this one.
/// What stands at the top of a file or block and applies to all of it counts too.
/// Neighbors in the same block and other comments do not. An `impl` block is left out,
/// because it adds to a type declared elsewhere.
fn contents(
    source: &str,
    language: &str,
    root: Node<'_>,
    names: &[(String, Node<'_>)],
) -> Vec<(String, Option<String>)> {
    let names: HashMap<_, _> = names
        .iter()
        .map(|(name, node)| (node.id(), name.as_str()))
        .collect();
    let mut all = Vec::with_capacity(names.len());
    let mut levels: Vec<Level<'_>> = Vec::new();
    // One pass over the tree, because a file can have many thousands of siblings.
    let mut cursor = root.walk();
    loop {
        let node = cursor.node();
        let mut scope = levels.last().and_then(|level| level.scope);
        if let Some(name) = names.get(&node.id()) {
            scope = Some(name);
            if node.kind() != "impl_item" {
                let mut parts = vec![&source[node.byte_range()]];
                for level in levels.iter().rev() {
                    parts.extend(level.attached.iter().chain(&level.whole));
                }
                let digest = digest_json(&parts, Json::Compact);
                all.push(((*name).to_owned(), Some(digest)));
            }
        } else {
            let parent = levels.last().map_or("", |level| level.kind);
            for name in uncitable(source, node, parent) {
                let name = scope.map_or_else(|| name.to_owned(), |s| format!("{s}.{name}"));
                all.push((name, None));
            }
        }
        if cursor.goto_first_child() {
            let block = levels.is_empty()
                || matches!(
                    node.kind(),
                    "block"
                        | "class_body"
                        | "declaration_list"
                        | "interface_body"
                        | "interface_type"
                        | "object"
                        | "object_type"
                        | "statement_block"
                        | "statement_list"
                        | "type_declaration"
                );
            levels.push(Level {
                kind: node.kind(),
                scope,
                block,
                start: language != "python",
                attached: Vec::new(),
                whole: Vec::new(),
            });
            continue;
        }
        loop {
            let Some(level) = levels.last_mut() else {
                return all;
            };
            level.pass(source, language, cursor.node());
            if cursor.goto_next_sibling() {
                break;
            }
            cursor.goto_parent();
            levels.pop();
        }
    }
}
