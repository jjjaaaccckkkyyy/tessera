//! Every served `--flag` is named in `docs/configuration.md` (#27).
//! The reference is generated from the live `--help` of each subcommand;
//! this test fails on any flag the doc does not name.

use clap::CommandFactory;
use tessera::cli::Cli;

const DOC: &str = include_str!("../../../docs/configuration.md");

fn longs(cmd: &clap::Command, out: &mut Vec<String>) {
    for opt in cmd.get_opts() {
        // Retired spellings stay served but hidden; the reference documents
        // the canonical surface only.
        if opt.is_hide_set() {
            continue;
        }
        if let Some(long) = opt.get_long() {
            out.push(format!("--{long}"));
        }
    }
    for sub in cmd.get_subcommands() {
        longs(sub, out);
    }
}

#[test]
fn config_doc_flags_named() {
    let cmd = Cli::command();
    let mut flags = Vec::new();
    longs(&cmd, &mut flags);
    assert!(
        flags.len() > 100,
        "expected the full served flag set, got {}",
        flags.len()
    );
    let missing: Vec<_> = flags
        .iter()
        .filter(|flag| !DOC.contains(flag.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "flags served but not named in docs/configuration.md: {missing:?}"
    );
    let retired_flags = [
        "--keys-json",
        "--callback-url",
        "--callback-secret",
        "--intake-key",
    ];
    let still_documented: Vec<_> = retired_flags
        .iter()
        .filter(|flag| DOC.contains(*flag))
        .collect();
    assert!(
        still_documented.is_empty(),
        "retired flags still named in docs/configuration.md: {still_documented:?}"
    );
}
