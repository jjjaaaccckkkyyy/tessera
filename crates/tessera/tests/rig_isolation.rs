//! rig is pre-1.0; ADR-0003 confines every rig import to `tessera::generation`
//! so the inference leg can be swapped. This test is the CI gate for that.

use std::path::{Path, PathBuf};

/// Crate names that count as "rig contact", as they appear in Rust paths.
const RIG_CRATES: [&str; 5] = ["rig", "rig_core", "rig_agent", "rig_rmcp", "rmcp"];

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("crate sits at <root>/crates/<name>")
        .to_path_buf()
}

fn generation_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src/generation")
}

/// True when `line` names a rig crate as a path root (`rig_core::x`) or in a
/// `use` / `extern crate` item. String literals and comments are skipped.
fn names_rig(line: &str) -> bool {
    let mut code = strip_strings(line);
    if let Some(comment) = code.find("//") {
        code.truncate(comment);
    }
    let bytes = code.as_bytes();
    let mut prev_word = "";
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &code[start..i];
            let before = code[..start].trim_end();
            let after = code[i..].trim_start();
            let is_path_root = after.starts_with("::") && !before.ends_with("::");
            let is_imported = matches!(prev_word, "use" | "crate");
            if RIG_CRATES.contains(&word) && (is_path_root || is_imported) {
                return true;
            }
            prev_word = word;
        } else {
            i += 1;
        }
    }
    false
}

fn strip_strings(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut in_string = false;
    let mut escaped = false;
    for c in line.chars() {
        if in_string {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            out.push(' ');
        } else if c == '"' {
            in_string = true;
            out.push(' ');
        } else {
            out.push(c);
        }
    }
    out
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        if path.is_dir() {
            if name != "target" && !name.starts_with('.') {
                rust_files(&path, out);
            }
        } else if name.ends_with(".rs") {
            out.push(path);
        }
    }
}

fn rig_lines(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .enumerate()
        .filter(|(_, line)| names_rig(line))
        .map(|(n, line)| format!("{}:{}: {}", path.display(), n + 1, line.trim()))
        .collect()
}

#[test]
fn no_rig_import_exists_outside_the_generation_module() {
    let allowed = generation_dir();
    let mut files = Vec::new();
    rust_files(&workspace_root(), &mut files);
    let offenders: Vec<String> = files
        .iter()
        .filter(|p| !p.starts_with(&allowed))
        .flat_map(|p| rig_lines(p))
        .collect();
    assert!(
        offenders.is_empty(),
        "rig may only be imported under {}:\n{}",
        allowed.display(),
        offenders.join("\n")
    );
}

#[test]
fn the_generation_module_is_where_rig_lives() {
    let mut files = Vec::new();
    rust_files(&generation_dir(), &mut files);
    assert!(
        files.iter().any(|p| !rig_lines(p).is_empty()),
        "the scanner found no rig import under the generation module; it is probably broken"
    );
}

#[test]
fn the_scanner_flags_imports_and_paths_but_not_lookalikes() {
    let core = concat!("rig", "_core");
    for flagged in [
        format!("use {core}::completion::Message;"),
        format!("    let e = {core}::error::ProviderError::Stalled(d);"),
        format!("use {}::{{ServiceExt}};", concat!("rm", "cp")),
        format!("pub use {};", concat!("rig", "_agent")),
        format!("extern crate {};", concat!("ri", "g")),
        format!("use {}::agent::Agent;", concat!("ri", "g")),
    ] {
        assert!(names_rig(&flagged), "missed: {flagged}");
    }
    for clean in [
        "let trigger_core = 1;",
        "use crate::generation::rig;",
        "let s = \"rig_core::x\";",
        "fn rig_lines() {}",
        "self::rig::thing()",
        "/// see `rig_core::completion` for the wire shape",
    ] {
        assert!(!names_rig(clean), "false positive: {clean}");
    }
}
