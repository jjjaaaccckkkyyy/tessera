use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, bail};

use crate::env::{command_exists, current_uid_gid, env_first_or, env_or, http_get_body};

pub fn run_setup(root: &Path, env_map: &BTreeMap<String, String>) -> Result<()> {
    let status = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["config", "core.hooksPath", ".githooks"])
        .status()
        .context("failed to run git")?;
    if !status.success() {
        bail!("git config failed with {status}");
    }
    run_setup_localstack(root, env_map)
}

pub fn run_setup_localstack(root: &Path, env_map: &BTreeMap<String, String>) -> Result<()> {
    let localstack_port: u16 = env_or(env_map, "TESSERA_LOCALSTACK_PORT", "14566")
        .parse()
        .context("invalid TESSERA_LOCALSTACK_PORT")?;
    let aws_region = env_first_or(env_map, &["AWS_DEFAULT_REGION", "AWS_REGION"], "us-east-1");
    let queue_name = env_or(env_map, "QUEUE_NAME", "tessera-envelopes");
    let claim_bucket = env_first_or(
        env_map,
        &["CLAIM_BUCKET_NAME", "S3_CLAIM_CHECK_BUCKET"],
        "tessera-claim-check",
    );
    let auth_table = env_or(env_map, "AUTH_TABLE_NAME", "tessera-auth");
    let context_table = env_first_or(
        env_map,
        &["CONTEXT_TABLE_NAME", "CONTEXT_TABLE"],
        "tessera-context",
    );

    let tofu_dir = root.join("infra/opentofu");
    let state_dir = root.join(".local/opentofu");
    let data_dir = state_dir.join("data");
    let plugin_cache_dir = state_dir.join("plugin-cache");
    let state_file = state_dir.join("localstack.tfstate");
    let tofu_image = env_or(
        env_map,
        "TESSERA_OPENTOFU_IMAGE",
        "ghcr.io/opentofu/opentofu:1.11",
    );

    http_get_body(
        "127.0.0.1",
        localstack_port,
        "/_localstack/health",
        Duration::from_secs(3),
    )
    .with_context(|| {
        format!(
            "[setup-localstack] LocalStack is not reachable at http://127.0.0.1:{localstack_port}/_localstack/health. Start it with: docker compose up -d --wait"
        )
    })?;

    fs::create_dir_all(&data_dir).context("create OpenTofu data dir")?;
    fs::create_dir_all(&plugin_cache_dir).context("create OpenTofu plugin cache dir")?;

    let has_lock = tofu_dir.join(".terraform.lock.hcl").is_file();
    let mut init_args = vec!["init", "-input=false", "-backend=false"];
    if has_lock {
        init_args.push("-lockfile=readonly");
    }

    let use_local_tofu = command_exists("tofu");
    let default_endpoint = if use_local_tofu {
        format!("http://127.0.0.1:{localstack_port}")
    } else {
        format!("http://host.docker.internal:{localstack_port}")
    };
    let localstack_endpoint = env_or(env_map, "LOCALSTACK_ENDPOINT", &default_endpoint);
    let (uid, gid) = if use_local_tofu {
        (String::new(), String::new())
    } else {
        current_uid_gid()?
    };

    let run_tofu = |sub_args: &[String]| -> Result<()> {
        let mut cmd = if use_local_tofu {
            let mut c = Command::new("tofu");
            c.arg(format!("-chdir={}", tofu_dir.display()))
                .env("TF_DATA_DIR", &data_dir)
                .env("TF_PLUGIN_CACHE_DIR", &plugin_cache_dir);
            c
        } else {
            let work_mount = if has_lock {
                format!("{}:/work:ro", tofu_dir.display())
            } else {
                format!("{}:/work", tofu_dir.display())
            };
            let state_mount = format!("{}:{}", state_dir.display(), state_dir.display());
            let mut c = Command::new("docker");
            c.args([
                "run",
                "--rm",
                "--add-host=host.docker.internal:host-gateway",
                "-u",
                &format!("{uid}:{gid}"),
                "-e",
                &format!("HOME={}", state_dir.display()),
                "-e",
                &format!("TF_DATA_DIR={}", data_dir.display()),
                "-e",
                &format!("TF_PLUGIN_CACHE_DIR={}", plugin_cache_dir.display()),
                "-v",
                &work_mount,
                "-v",
                &state_mount,
                "-w",
                "/work",
                &tofu_image,
            ]);
            c
        };
        let status = cmd.args(sub_args).status().context("failed to run tofu")?;
        if !status.success() {
            bail!("tofu exited with {status}");
        }
        Ok(())
    };

    println!("[setup-localstack] initializing OpenTofu stack...");
    run_tofu(&init_args.into_iter().map(String::from).collect::<Vec<_>>())?;

    println!("[setup-localstack] applying infra/opentofu to LocalStack ({localstack_endpoint})...");
    run_tofu(&[
        "apply".to_string(),
        "-input=false".to_string(),
        "-auto-approve".to_string(),
        format!("-state={}", state_file.display()),
        "-var-file=environments/localstack.tfvars".to_string(),
        format!("-var=aws_region={aws_region}"),
        format!("-var=queue_name={queue_name}"),
        format!("-var=claim_bucket_name={claim_bucket}"),
        format!("-var=auth_table_name={auth_table}"),
        format!("-var=context_table_name={context_table}"),
        format!("-var=localstack_endpoint={localstack_endpoint}"),
    ])?;

    println!(
        "[setup-localstack] OpenTofu apply complete (state: {}).",
        state_file.display()
    );
    Ok(())
}
