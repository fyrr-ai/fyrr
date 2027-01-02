use fyrr_reader::cli::context::MAX_SOURCE;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::time::{Duration, Instant};
use tree_sitter::{Language, Node, ParseOptions, Parser};

/// Why a file has no complete list of declarations. Never a writer error code.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Reason {
    Binary,
    IncompleteParse,
    InvalidUtf8,
    MetadataLimit,
    ParseLimit,
    /// Depends on the machine and its load, unlike every other reason.
    #[serde(rename = "parse_limit")]
    ParseTimeout,
    SizeLimit,
    SymbolLimit,
    UnsupportedGrammar,
}

fn kind(node: Node<'_>, javascript: bool) -> Option<&'static str> {
    Some(match node.kind() {
        "class_definition" | "class_declaration" | "abstract_class_declaration" => "class",
        "function_item" | "function_definition" | "function_declaration" | "function_signature" => {
            "function"
        }
        // The connector records these two in JavaScript only, never in TypeScript.
        "generator_function_declaration" if javascript => "function",
        "variable_declarator"
            if javascript
                && node.child_by_field_name("name")?.kind() == "identifier"
                && matches!(
                    node.child_by_field_name("value")?.kind(),
                    "arrow_function" | "function_expression" | "generator_function"
                ) =>
        {
            "function"
        }
        "function_signature_item"
        | "method_definition"
        | "method_signature"
        | "abstract_method_signature"
        | "method_declaration"
        | "method_elem" => "method",
        "interface_declaration" => "interface",
        "impl_item" => "impl",
        "struct_item" => "struct",
        "trait_item" => "trait",
        "mod_item" | "internal_module" => "module",
        // Python's root and the anonymous TypeScript keyword are both named "module".
        "module" if node.child_by_field_name("name").is_some() => "module",
        "union_item" => "union",
        "enum_item" | "enum_declaration" => "enum",
        "type_item" | "type_alias_declaration" | "type_spec" | "type_alias" => "type",
        "macro_definition" => "macro",
        _ => return None,
    })
}

/// The Go type inside a pointer or parentheses. A comment can precede it.
fn inner(target: Node<'_>) -> Option<Node<'_>> {
    target
        .named_children(&mut target.walk())
        .find(|child| !child.is_extra())
}

/// The Go type without any parentheses around it.
fn bare(mut target: Node<'_>) -> Option<Node<'_>> {
    while target.kind() == "parenthesized_type" {
        target = inner(target)?;
    }
    Some(target)
}

/// The type that a Go method belongs to, also for `*Cup[T]`. The grammar accepts
/// several receivers, the language only one with at most one name.
fn receiver(method: Node<'_>) -> Option<Node<'_>> {
    let list = method.child_by_field_name("receiver")?;
    let mut cursor = list.walk();
    let mut parameters = list.named_children(&mut cursor).filter(|c| !c.is_extra());
    let parameter = parameters.next()?;
    let names = parameter
        .children_by_field_name("name", &mut parameter.walk())
        .count();
    if parameter.kind() != "parameter_declaration" || names > 1 || parameters.next().is_some() {
        return None;
    }
    let mut target = bare(parameter.child_by_field_name("type")?)?;
    if target.kind() == "pointer_type" {
        target = bare(inner(target)?)?;
    }
    if target.kind() == "generic_type" {
        target = target.child_by_field_name("type")?;
    }
    (target.kind() == "type_identifier" && target.byte_range().len() <= 256).then_some(target)
}

/// Whether a Go file holds only declarations and comments outside its functions.
/// The grammar also accepts statements there, the language does not.
fn only_declarations(file: Node<'_>) -> bool {
    file.named_children(&mut file.walk())
        .filter(|child| !child.is_extra())
        .all(|child| {
            matches!(
                child.kind(),
                "package_clause"
                    | "import_declaration"
                    | "const_declaration"
                    | "type_declaration"
                    | "var_declaration"
                    | "function_declaration"
                    | "method_declaration"
            )
        })
}

pub(super) fn definitions(
    source: &str,
    grammar: &Language,
    language: &str,
) -> Result<Vec<(usize, Value)>, Reason> {
    inspect(source, grammar, language, |_| {})
}

/// The same definitions. Also shows `visit` each node, in source order.
pub(super) fn inspect(
    source: &str,
    grammar: &Language,
    language: &str,
    mut visit: impl FnMut(Node<'_>),
) -> Result<Vec<(usize, Value)>, Reason> {
    if source.len() as u64 > MAX_SOURCE {
        return Err(Reason::ParseLimit);
    }
    let deadline = Instant::now() + Duration::from_millis(250);
    let mut parser = Parser::new();
    parser
        .set_language(grammar)
        .map_err(|_| Reason::UnsupportedGrammar)?;
    let mut progress = |_: &tree_sitter::ParseState| {
        if Instant::now() >= deadline {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    };
    let javascript = matches!(language, "javascript" | "jsx");
    // In Go the end of a file also ends a declaration, but the grammar needs a
    // newline. Only the parser sees the added one, no offset or limit counts it.
    let add_newline = language == "go" && !source.ends_with('\n');
    let options = ParseOptions::new().progress_callback(&mut progress);
    let tree = parser
        .parse_with_options(
            &mut |offset, _| match source.as_bytes().get(offset..) {
                Some([]) if add_newline => b"\n".as_slice(),
                rest => rest.unwrap_or_default(),
            },
            None,
            Some(options),
        )
        .ok_or(Reason::ParseTimeout)?;
    let root = tree.root_node();
    if root.has_error() || (language == "go" && !only_declarations(root)) {
        return Err(Reason::IncompleteParse);
    }

    // Visit each node once in source order. The stock tags can emit the same
    // declaration as both a method and a function. Never recurse on input depth.
    let mut cursor = tree.walk();
    // Match the connector's limit precedence. Count declarations before
    // inspecting individual names so an early long name cannot mask overflow.
    let mut declarations = Vec::new();
    // A standalone Go type includes `type` and any comment after it. One in a
    // group, which opens with a parenthesis, does not.
    let mut standalone = None;
    // The Go types that a declaration names, also in parentheses. The methods of
    // an anonymous interface belong to no name.
    let mut named = HashSet::new();
    // Redirected shell statements by the end of what they redirect.
    let mut redirected = HashMap::new();
    'walk: loop {
        if Instant::now() >= deadline {
            return Err(Reason::ParseTimeout);
        }
        let node = cursor.node();
        visit(node);
        match node.kind() {
            "type_declaration" => standalone = Some(node),
            "(" => standalone = None,
            "type_spec" | "type_alias" => {
                let target = node.child_by_field_name("type").and_then(bare);
                named.extend(target.map(|target| target.id()));
            }
            // The Bash grammar reads the `{` of a group after `time`, `!` or `coproc`
            // as a word, also together with a `[` after it. The `}` of the group then
            // ends the function, without an error. Bats tests open with such a word.
            "command" if language == "shell" => {
                let text = |node: Node| &source[node.byte_range()];
                let opens = |word| {
                    let rest = text(word).strip_prefix('{');
                    rest.is_some_and(|rest| rest.is_empty() || rest.starts_with([' ', '\t']))
                };
                if node.child(0).is_some_and(|name| text(name) != "@test")
                    && node.children(&mut node.walk()).any(opens)
                {
                    return Err(Reason::IncompleteParse);
                }
            }
            "redirected_statement" => {
                let body = node.child_by_field_name("body");
                redirected.extend(body.map(|body| (body.end_byte(), node)));
            }
            _ => {}
        }
        if let Some(kind) = kind(node, javascript)
            && (node.kind() != "method_elem" || {
                let mut owner = cursor.clone();
                owner.goto_parent() && named.contains(&owner.node().id())
            })
        {
            if declarations.len() == 512 {
                return Err(Reason::ParseLimit);
            }
            let whole = match node.kind() {
                "type_spec" | "type_alias" => standalone.take().unwrap_or(node),
                // The grammar leaves all redirects but the first outside the function.
                _ => match redirected.get(&node.end_byte()) {
                    Some(whole) if whole.start_byte() == node.start_byte() => *whole,
                    Some(_) => return Err(Reason::IncompleteParse),
                    None => node,
                },
            };
            declarations.push((node, whole, kind));
        }
        if !cursor.goto_first_child() {
            while !cursor.goto_next_sibling() {
                if !cursor.goto_parent() {
                    break 'walk;
                }
            }
        }
    }

    let mut symbols = Vec::with_capacity(declarations.len());
    let mut scopes: Vec<(usize, String, &str)> = Vec::new();
    for (node, whole, mut kind) in declarations {
        if Instant::now() >= deadline {
            return Err(Reason::ParseTimeout);
        }
        let start = whole.start_byte();
        while scopes.last().is_some_and(|scope| scope.0 <= start) {
            scopes.pop();
        }
        let field = if kind == "impl" { "type" } else { "name" };
        let name = node.child_by_field_name(field).ok_or(Reason::SymbolLimit)?;
        let local = &source[name.byte_range()];
        let mut body = node.child_by_field_name("body");
        let mut parent = scopes.last().map(|(_, qualified, _)| qualified.as_str());
        match node.kind() {
            "method_declaration" => {
                let target = receiver(node).ok_or(Reason::SymbolLimit)?;
                parent = Some(&source[target.byte_range()]);
            }
            "type_spec" | "type_alias" => {
                if let Some(target) = node.child_by_field_name("type").and_then(bare) {
                    match target.kind() {
                        "struct_type" => kind = "struct",
                        "interface_type" => kind = "interface",
                        _ => {}
                    }
                    if kind != "type" {
                        body = target.child(1);
                    }
                }
            }
            "variable_declarator" => {
                // A function assigned to a variable keeps its body in the value.
                body = node
                    .child_by_field_name("value")
                    .and_then(|function| function.child_by_field_name("body"));
            }
            _ => {}
        }
        let stop = body.map_or(whole.end_byte(), |body| body.start_byte());
        let signature = &source[start..stop];
        if local.len() > 256 || signature.len() > 768 || scopes.len() >= 16 {
            return Err(Reason::SymbolLimit);
        }
        if kind == "function"
            && matches!(
                scopes.last(),
                Some((_, _, "impl" | "trait" | "enum" | "class" | "interface"))
            )
        {
            kind = "method";
        }
        let qualified = parent.map_or_else(|| local.to_owned(), |p| format!("{p}.{local}"));
        let end = whole.end_position();
        symbols.push((
            start,
            json!({
                "qualified_name": qualified,
                "kind": kind,
                "signature": signature.trim_end(),
                "enclosing_symbol": parent,
                "source_span": {
                    "start_byte": start, "end_byte": whole.end_byte(),
                    "start_line": whole.start_position().row + 1,
                    "end_line": end.row + usize::from(end.column > 0),
                },
            }),
        ));
        scopes.push((whole.end_byte(), qualified, kind));
    }
    Ok(symbols)
}
