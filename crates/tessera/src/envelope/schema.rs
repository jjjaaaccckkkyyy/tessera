//! A small validator with zod 4 semantics: issue order, abort rules, unions
//! that surface the one non-aborted branch, and English messages. It exists so
//! the Envelope's 400 details match the source daemon's text exactly; the
//! reference table in `tests/fixtures/envelope_cases.json` pins that parity.
//!
//! Abort rule (mirrors zod's `util.aborted`): an issue raised by a type check
//! stops later checks on the same value; issues from refinements, size checks,
//! and unknown keys "continue", so later checks still run.

use serde_json::{Map, Number, Value};

#[derive(Clone, Debug)]
pub(crate) enum Seg {
    Key(String),
    Index(usize),
}

#[derive(Clone, Debug)]
pub(crate) struct Issue {
    pub path: Vec<Seg>,
    pub message: String,
    pub cont: bool,
}

impl Issue {
    pub fn custom(path: Vec<Seg>, message: impl Into<String>) -> Self {
        Self {
            path,
            message: message.into(),
            cont: false,
        }
    }

    fn at(message: impl Into<String>, cont: bool) -> Self {
        Self {
            path: Vec::new(),
            message: message.into(),
            cont,
        }
    }

    /// `<path>: <message>`, with `(root)` for a pathless issue (zod `firstIssueDetail`).
    pub fn detail(&self) -> String {
        if self.path.is_empty() {
            return format!("(root): {}", self.message);
        }
        let at: Vec<String> = self
            .path
            .iter()
            .map(|seg| match seg {
                Seg::Key(k) => k.clone(),
                Seg::Index(i) => i.to_string(),
            })
            .collect();
        format!("{}: {}", at.join("."), self.message)
    }
}

pub(crate) struct Parsed {
    pub value: Value,
    pub issues: Vec<Issue>,
}

impl Parsed {
    fn ok(value: Value) -> Self {
        Self {
            value,
            issues: Vec::new(),
        }
    }

    fn fail(issue: Issue) -> Self {
        Self {
            value: Value::Null,
            issues: vec![issue],
        }
    }

    fn aborted(&self) -> bool {
        self.issues.iter().any(|i| !i.cont)
    }

    fn absorb(&mut self, seg: Seg, child: Parsed) -> Value {
        for mut issue in child.issues {
            issue.path.insert(0, seg.clone());
            self.issues.push(issue);
        }
        child.value
    }
}

pub(crate) enum StrCheck {
    Min(usize, Option<&'static str>),
    Max(usize, Option<&'static str>),
    /// The steering text bound: UTF-8 bytes, naming the live knob.
    MaxBytes(usize),
    Custom(fn(&str) -> bool, String),
}

pub(crate) enum NumCheck {
    Int,
    Min(f64),
    Max(f64),
}

pub(crate) enum SizeCheck {
    Min(usize),
    Max(usize),
}

pub(crate) enum Presence {
    Required,
    Optional,
    Default(Value),
}

pub(crate) enum Keys {
    Strip,
    Strict,
    Loose,
}

pub(crate) type Refine = (fn(&Map<String, Value>) -> bool, &'static str);
pub(crate) type Preprocess = fn(Option<&Value>) -> Vec<Issue>;

pub(crate) enum Schema {
    Str(Vec<StrCheck>),
    Num(Vec<NumCheck>),
    Bool,
    Null,
    Unknown,
    Literal(Value),
    Enum(&'static [&'static str]),
    Array(Box<Schema>, Vec<SizeCheck>),
    Tuple(Vec<Schema>, Option<Box<Schema>>),
    Object(Vec<(&'static str, Presence, Schema)>, Keys, Option<Refine>),
    Record(Box<Schema>, Box<Schema>),
    Union(Vec<Schema>),
    Discriminated(&'static str, Vec<(&'static str, Schema)>),
    /// Issues from the preprocess abort the inner schema (zod `z.preprocess`).
    Pre(Preprocess, Box<Schema>),
    /// Applied only when the inner schema produced no issues.
    Map(Box<Schema>, fn(Value) -> Value),
}

const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

fn received(input: Option<&Value>) -> &'static str {
    match input {
        None => "undefined",
        Some(Value::Null) => "null",
        Some(Value::Bool(_)) => "boolean",
        Some(Value::Number(_)) => "number",
        Some(Value::String(_)) => "string",
        Some(Value::Array(_)) => "array",
        Some(Value::Object(_)) => "object",
    }
}

fn invalid_type(expected: &str, input: Option<&Value>) -> Issue {
    Issue::at(
        format!(
            "Invalid input: expected {expected}, received {}",
            received(input)
        ),
        false,
    )
}

/// JavaScript `Number.prototype.toString` for the bounds this schema uses.
fn js_number(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 1e21 {
        format!("{}", n as i64)
    } else {
        format!("{n}")
    }
}

/// `===` after `JSON.parse`: `1.0` and `1` are the same number.
fn js_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        _ => a == b,
    }
}

fn quoted(values: &[&str]) -> String {
    values
        .iter()
        .map(|v| format!("\"{v}\""))
        .collect::<Vec<_>>()
        .join("|")
}

impl Schema {
    pub fn run(&self, input: Option<&Value>) -> Parsed {
        match self {
            Schema::Str(checks) => run_str(checks, input),
            Schema::Num(checks) => run_num(checks, input),
            Schema::Bool => match input {
                Some(v @ Value::Bool(_)) => Parsed::ok(v.clone()),
                other => Parsed::fail(invalid_type("boolean", other)),
            },
            Schema::Null => match input {
                Some(Value::Null) => Parsed::ok(Value::Null),
                other => Parsed::fail(invalid_type("null", other)),
            },
            Schema::Unknown => Parsed::ok(input.cloned().unwrap_or(Value::Null)),
            Schema::Literal(want) => match input {
                Some(v) if js_equal(v, want) => Parsed::ok(v.clone()),
                _ => Parsed::fail(Issue::at(format!("Invalid input: expected {want}"), false)),
            },
            Schema::Enum(values) => match input {
                Some(Value::String(s)) if values.contains(&s.as_str()) => {
                    Parsed::ok(Value::String(s.clone()))
                }
                _ if values.len() == 1 => Parsed::fail(Issue::at(
                    format!("Invalid input: expected {}", quoted(values)),
                    false,
                )),
                _ => Parsed::fail(Issue::at(
                    format!("Invalid option: expected one of {}", quoted(values)),
                    false,
                )),
            },
            Schema::Array(item, checks) => run_array(item, checks, input),
            Schema::Tuple(items, rest) => run_tuple(items, rest.as_deref(), input),
            Schema::Object(shape, keys, refine) => run_object(shape, keys, refine.as_ref(), input),
            Schema::Record(key, value) => run_record(key, value, input),
            Schema::Union(options) => run_union(options, input),
            Schema::Discriminated(tag, options) => run_discriminated(tag, options, input),
            Schema::Pre(pre, inner) => {
                let issues = pre(input);
                if issues.is_empty() {
                    inner.run(input)
                } else {
                    Parsed {
                        value: Value::Null,
                        issues,
                    }
                }
            }
            Schema::Map(inner, f) => {
                let mut parsed = inner.run(input);
                if parsed.issues.is_empty() {
                    parsed.value = f(parsed.value);
                }
                parsed
            }
        }
    }
}

fn run_str(checks: &[StrCheck], input: Option<&Value>) -> Parsed {
    let Some(Value::String(s)) = input else {
        return Parsed::fail(invalid_type("string", input));
    };
    let mut parsed = Parsed::ok(Value::String(s.clone()));
    // zod measures `.length`, which counts UTF-16 code units.
    let len = s.encode_utf16().count();
    for check in checks {
        if parsed.aborted() {
            break;
        }
        let issue = match check {
            StrCheck::Min(n, msg) if len < *n => {
                Some(msg.map(str::to_owned).unwrap_or_else(|| {
                    format!("Too small: expected string to have >={n} characters")
                }))
            }
            StrCheck::Max(n, msg) if len > *n => {
                Some(msg.map(str::to_owned).unwrap_or_else(|| {
                    format!("Too big: expected string to have <={n} characters")
                }))
            }
            StrCheck::MaxBytes(n) if s.len() > *n => Some(format!(
                "text exceeds the STEERING_MAX_TEXT_BYTES bound of {n} bytes"
            )),
            StrCheck::Custom(ok, msg) if !ok(s) => Some(msg.clone()),
            _ => None,
        };
        if let Some(message) = issue {
            parsed.issues.push(Issue::at(message, true));
        }
    }
    parsed
}

fn run_num(checks: &[NumCheck], input: Option<&Value>) -> Parsed {
    let Some(Value::Number(number)) = input else {
        return Parsed::fail(invalid_type("number", input));
    };
    let n = number.as_f64().unwrap_or(f64::NAN);
    let mut parsed = Parsed::ok(Value::Number(number.clone()));
    for check in checks {
        if parsed.aborted() {
            break;
        }
        match check {
            NumCheck::Int if n.fract() != 0.0 => {
                parsed.issues.push(Issue::at(
                    "Invalid input: expected int, received number",
                    false,
                ));
            }
            NumCheck::Int if n > MAX_SAFE_INTEGER => parsed.issues.push(Issue::at(
                format!(
                    "Too big: expected int to be <={}",
                    js_number(MAX_SAFE_INTEGER)
                ),
                true,
            )),
            NumCheck::Int if n < -MAX_SAFE_INTEGER => parsed.issues.push(Issue::at(
                format!(
                    "Too small: expected int to be >={}",
                    js_number(-MAX_SAFE_INTEGER)
                ),
                true,
            )),
            NumCheck::Min(min) if n < *min => parsed.issues.push(Issue::at(
                format!("Too small: expected number to be >={}", js_number(*min)),
                true,
            )),
            NumCheck::Max(max) if n > *max => parsed.issues.push(Issue::at(
                format!("Too big: expected number to be <={}", js_number(*max)),
                true,
            )),
            _ => {}
        }
    }
    parsed
}

fn run_array(item: &Schema, checks: &[SizeCheck], input: Option<&Value>) -> Parsed {
    let Some(Value::Array(items)) = input else {
        return Parsed::fail(invalid_type("array", input));
    };
    let mut parsed = Parsed::ok(Value::Null);
    let mut out = Vec::with_capacity(items.len());
    for (i, element) in items.iter().enumerate() {
        let child = item.run(Some(element));
        out.push(parsed.absorb(Seg::Index(i), child));
    }
    parsed.value = Value::Array(out);
    for check in checks {
        if parsed.aborted() {
            break;
        }
        match check {
            SizeCheck::Min(n) if items.len() < *n => parsed.issues.push(Issue::at(
                format!("Too small: expected array to have >={n} items"),
                true,
            )),
            SizeCheck::Max(n) if items.len() > *n => parsed.issues.push(Issue::at(
                format!("Too big: expected array to have <={n} items"),
                true,
            )),
            _ => {}
        }
    }
    parsed
}

fn run_tuple(items: &[Schema], rest: Option<&Schema>, input: Option<&Value>) -> Parsed {
    let Some(Value::Array(values)) = input else {
        return Parsed::fail(invalid_type("tuple", input));
    };
    let mut parsed = Parsed::ok(Value::Null);
    let mut out = Vec::with_capacity(values.len());
    for (i, schema) in items.iter().enumerate() {
        let child = schema.run(values.get(i));
        out.push(parsed.absorb(Seg::Index(i), child));
    }
    if let Some(rest) = rest {
        for (i, value) in values.iter().enumerate().skip(items.len()) {
            let child = rest.run(Some(value));
            out.push(parsed.absorb(Seg::Index(i), child));
        }
    }
    parsed.value = Value::Array(out);
    parsed
}

fn run_object(
    shape: &[(&'static str, Presence, Schema)],
    keys: &Keys,
    refine: Option<&Refine>,
    input: Option<&Value>,
) -> Parsed {
    let Some(Value::Object(map)) = input else {
        return Parsed::fail(invalid_type("object", input));
    };
    let mut parsed = Parsed::ok(Value::Null);
    let mut out = Map::new();
    for (key, presence, schema) in shape {
        let value = map.get(*key);
        match (value, presence) {
            (None, Presence::Optional) => continue,
            (None, Presence::Default(default)) => {
                out.insert((*key).to_owned(), default.clone());
                continue;
            }
            _ => {}
        }
        let child = schema.run(value);
        let value = parsed.absorb(Seg::Key((*key).to_owned()), child);
        out.insert((*key).to_owned(), value);
    }
    let unknown: Vec<&String> = map
        .keys()
        .filter(|k| !shape.iter().any(|(s, _, _)| s == k))
        .collect();
    match keys {
        Keys::Strip => {}
        Keys::Strict if !unknown.is_empty() => {
            let names: Vec<String> = unknown.iter().map(|k| format!("\"{k}\"")).collect();
            let plural = if names.len() > 1 { "s" } else { "" };
            parsed.issues.push(Issue::at(
                format!("Unrecognized key{plural}: {}", names.join(", ")),
                true,
            ));
        }
        Keys::Strict => {}
        Keys::Loose => {
            for key in unknown {
                out.insert(key.clone(), map[key].clone());
            }
        }
    }
    if let Some((ok, message)) = refine
        && !parsed.aborted()
        && !ok(&out)
    {
        parsed.issues.push(Issue::at(*message, true));
    }
    parsed.value = Value::Object(out);
    parsed
}

fn run_record(key: &Schema, value: &Schema, input: Option<&Value>) -> Parsed {
    let Some(Value::Object(map)) = input else {
        return Parsed::fail(invalid_type("record", input));
    };
    let mut parsed = Parsed::ok(Value::Null);
    let mut out = Map::new();
    for (k, v) in map {
        if !key.run(Some(&Value::String(k.clone()))).issues.is_empty() {
            parsed.issues.push(Issue {
                path: vec![Seg::Key(k.clone())],
                message: "Invalid key in record".into(),
                cont: false,
            });
            continue;
        }
        let child = value.run(Some(v));
        let v = parsed.absorb(Seg::Key(k.clone()), child);
        out.insert(k.clone(), v);
    }
    parsed.value = Value::Object(out);
    parsed
}

fn run_union(options: &[Schema], input: Option<&Value>) -> Parsed {
    let mut results: Vec<Parsed> = Vec::with_capacity(options.len());
    for option in options {
        let result = option.run(input);
        if result.issues.is_empty() {
            return result;
        }
        results.push(result);
    }
    let mut live: Vec<Parsed> = results.into_iter().filter(|r| !r.aborted()).collect();
    if live.len() == 1 {
        return live.remove(0);
    }
    Parsed::fail(Issue::at("Invalid input", false))
}

fn run_discriminated(
    tag: &str,
    options: &[(&'static str, Schema)],
    input: Option<&Value>,
) -> Parsed {
    let Some(Value::Object(map)) = input else {
        return Parsed::fail(invalid_type("object", input));
    };
    if let Some(Value::String(value)) = map.get(tag)
        && let Some((_, schema)) = options.iter().find(|(name, _)| name == value)
    {
        return schema.run(input);
    }
    let expected: Vec<String> = options
        .iter()
        .map(|(name, _)| format!("'{name}'"))
        .collect();
    Parsed::fail(Issue {
        path: vec![Seg::Key(tag.to_owned())],
        message: format!(
            "Invalid discriminator value. Expected {}",
            expected.join(" | ")
        ),
        cont: false,
    })
}

/// Rewrites numbers the way `JSON.parse` + `JSON.stringify` would: an integral
/// float such as `1.0` or `-0.0` serializes as an integer.
pub(crate) fn canonical_numbers(value: &mut Value) {
    match value {
        Value::Number(n) if n.is_f64() => {
            let f = n.as_f64().unwrap_or_default();
            if f.fract() == 0.0 && f.abs() <= MAX_SAFE_INTEGER {
                *n = Number::from(f as i64);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(canonical_numbers),
        Value::Object(map) => map.values_mut().for_each(canonical_numbers),
        _ => {}
    }
}
