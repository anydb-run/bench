//! Explicit `--conf-dir` resolution and container configuration verification.
//!
//! `anydbd` no longer accepts the legacy `-c` single-file template: the
//! `node.nt` and role `.nt` directory passed through `--conf-dir` is the single
//! source of truth. This module resolves that directory from the server command
//! hint or `ANYDB_CONF_DIR` and cross-checks running compose containers against
//! their `/etc/anydb` bind mount, command arguments, `node.nt`, and live
//! `/metrics` worker count.

use std::{env, fs, path::Path, result};

/// Outcome of resolving the explicit `--conf-dir` request for the AnyDB server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfDirOutcome {
  /// Neither the server command hint nor `ANYDB_CONF_DIR` named a directory.
  Absent,
  /// Explicit directory validated together with its declared `worker_core_cnt`.
  Valid {
    /// Canonical configuration directory path.
    dir: String,
    /// Declared `worker_core_cnt` read from `node.nt`.
    worker_core_cnt: usize,
  },
  /// Explicit directory request rejected; the message explains why.
  Invalid(String),
}

/// Validation verdict for the effective server and container configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ConfState {
  /// `Some(true)` when verified, `Some(false)` on failure, `None` when unchecked.
  pub(super) valid: Option<bool>,
  /// Effective canonical `--conf-dir` path.
  pub(super) anydb_conf_dir: Option<String>,
  /// Effective `worker_core_cnt` declared by `node.nt`.
  pub(super) worker_core_cnt: Option<usize>,
  /// Human-readable validation summary or joined failure reasons.
  pub(super) detail: String,
}

/// One `ANYDB_CONTAINER=` probe line captured from a running compose service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AnyDbContainer {
  /// Container name reported by `docker ps`.
  name: String,
  /// Docker mount type of `/etc/anydb`.
  mount_type: String,
  /// Whether `/etc/anydb` is mounted from an existing host directory.
  mount_dir: bool,
  /// Host source path of the `/etc/anydb` mount.
  mount_src: String,
  /// Whether the container command passes `--conf-dir /etc/anydb`.
  conf_dir_arg: bool,
  /// Whether the mounted directory holds a non-empty `node.nt`.
  node_nt_ok: bool,
  /// Raw `worker_core_cnt` scalar read from the mounted `node.nt`.
  worker_raw: String,
  /// Observed `anydb_core_cnt{role="worker"}` from live `/metrics`.
  observed_workers: String,
}

/// Resolves and validates the explicit configuration directory request.
///
/// `server_cmd_hint`, when present, must pass `--conf-dir <dir>` or
/// `--config-dir <dir>`; the removed legacy `-c` / `--config` options are
/// rejected. `env_conf_dir` is consulted only when the command line carries no
/// configuration directory option.
#[must_use]
pub fn resolve_conf_dir_request(
  server_cmd_hint: Option<&str>,
  env_conf_dir: Option<&str>,
) -> ConfDirOutcome {
  let hint_dir = match server_cmd_hint {
    Some(hint) => match conf_dir_from_command(hint) {
      Ok(dir) => dir,
      Err(reason) => return ConfDirOutcome::Invalid(reason),
    },
    None => None,
  };
  let env_dir = env_conf_dir.map(str::trim).filter(|dir| !dir.is_empty());
  let dir = match (hint_dir, env_dir) {
    (Some(dir), _) => dir,
    (None, Some(dir)) => dir.to_owned(),
    (None, None) => match server_cmd_hint {
      Some(hint) => {
        return ConfDirOutcome::Invalid(format!(
          "server command '{hint}' must pass --conf-dir <dir>; ANYDB_CONF_DIR is unset"
        ));
      }
      None => return ConfDirOutcome::Absent,
    },
  };

  match validate_conf_dir(&dir) {
    Ok((canon, worker_core_cnt)) => ConfDirOutcome::Valid {
      dir: canon,
      worker_core_cnt,
    },
    Err(reason) => ConfDirOutcome::Invalid(reason),
  }
}

/// Resolves the explicit configuration directory from the server command hint
/// or the `ANYDB_CONF_DIR` environment variable.
#[must_use]
pub fn validate_explicit_conf_dir(server_cmd_hint: Option<&str>) -> ConfDirOutcome {
  let env_conf_dir = env::var("ANYDB_CONF_DIR").ok();
  resolve_conf_dir_request(server_cmd_hint, env_conf_dir.as_deref())
}

/// Parses one `ANYDB_CONTAINER=` probe line.
pub(super) fn parse_anydb_container_line(raw: &str) -> result::Result<AnyDbContainer, String> {
  let parts: Vec<&str> = raw.split('|').collect();
  if parts.len() < 8 {
    return Err(format!("malformed anydb container check line: {raw}"));
  }
  Ok(AnyDbContainer {
    name: parts[0].to_owned(),
    mount_type: parts[1].to_owned(),
    mount_dir: parts[2] == "1",
    mount_src: parts[3].to_owned(),
    conf_dir_arg: parts[4] == "1",
    node_nt_ok: parts[5] == "1",
    worker_raw: parts[6].to_owned(),
    observed_workers: parts[7].to_owned(),
  })
}

/// Validates the explicit directory request and every running compose service
/// container, returning the effective configuration and failure reasons.
pub(super) fn evaluate_conf(
  explicit: ConfDirOutcome,
  parse_fail_li: &[String],
  container_li: &[AnyDbContainer],
) -> ConfState {
  let mut fail_li: Vec<String> = parse_fail_li.to_vec();
  let mut effective_dir = None;
  let mut explicit_dir = None;
  let mut worker_core_cnt = None;
  let mut source_li = Vec::new();

  match explicit {
    ConfDirOutcome::Absent => {}
    ConfDirOutcome::Invalid(reason) => fail_li.push(reason),
    ConfDirOutcome::Valid {
      dir,
      worker_core_cnt: count,
    } => {
      effective_dir = Some(dir.clone());
      explicit_dir = Some(dir);
      worker_core_cnt = Some(count);
      source_li.push(String::from("server command/env"));
    }
  }

  for container in container_li {
    source_li.push(format!("container {}", container.name));
    if container.mount_type != "bind" || !container.mount_dir || container.mount_src.is_empty() {
      fail_li.push(format!(
        "container {} /etc/anydb mount '{}:{}' is not a bind directory",
        container.name, container.mount_type, container.mount_src
      ));
    } else {
      let mount_canon = canonical_dir_string(Path::new(&container.mount_src));
      if let Some(expected) = &explicit_dir {
        if expected != &mount_canon {
          fail_li.push(format!(
            "container {} mounts '{mount_canon}' instead of expected '{expected}'",
            container.name
          ));
        }
      } else if effective_dir.is_none() {
        effective_dir = Some(mount_canon);
      }
    }
    if !container.conf_dir_arg {
      fail_li.push(format!(
        "container {} command does not pass --conf-dir /etc/anydb",
        container.name
      ));
    }
    if !container.node_nt_ok {
      fail_li.push(format!(
        "container {} configuration directory '{}' has no non-empty node.nt",
        container.name, container.mount_src
      ));
      continue;
    }
    let Some(configured) = parse_worker_core_cnt(&container.worker_raw) else {
      fail_li.push(format!(
        "container {} node.nt worker_core_cnt='{}' is not an integer >= 1",
        container.name, container.worker_raw
      ));
      continue;
    };
    if let Some(expected_workers) = worker_core_cnt {
      if configured != expected_workers {
        fail_li.push(format!(
          "container {} node.nt worker_core_cnt={configured} differs from expected {expected_workers}",
          container.name
        ));
      }
    } else {
      worker_core_cnt = Some(configured);
    }
    if container.observed_workers.is_empty() {
      fail_li.push(format!(
        "container {} live /metrics did not report anydb_core_cnt{{role=\"worker\"}}",
        container.name
      ));
    } else if container.observed_workers != configured.to_string() {
      fail_li.push(format!(
        "container {} live /metrics anydb_core_cnt{{role=\"worker\"}}={} differs from node.nt worker_core_cnt={configured}",
        container.name, container.observed_workers
      ));
    }
  }

  if !fail_li.is_empty() {
    return ConfState {
      valid: Some(false),
      anydb_conf_dir: effective_dir,
      worker_core_cnt,
      detail: fail_li.join("; "),
    };
  }
  match (effective_dir, worker_core_cnt) {
    (Some(dir), Some(count)) => {
      let detail = format!(
        "conf_dir={dir} worker_core_cnt={count} source={}",
        source_li.join(",")
      );
      ConfState {
        valid: Some(true),
        anydb_conf_dir: Some(dir),
        worker_core_cnt: Some(count),
        detail,
      }
    }
    _ => ConfState {
      valid: None,
      anydb_conf_dir: None,
      worker_core_cnt: None,
      detail: String::from("unchecked"),
    },
  }
}

/// Extracts `--conf-dir <dir>` or `--config-dir <dir>` from a server command.
fn conf_dir_from_command(hint: &str) -> result::Result<Option<String>, String> {
  let token_li: Vec<&str> = hint.split_whitespace().collect();
  let mut dir = None;
  let mut idx = 0;

  while idx < token_li.len() {
    let token = token_li[idx];
    if token == "-c" || token == "--config" || token.starts_with("--config=") {
      return Err(format!(
        "server command '{hint}' uses removed legacy option '{token}'; pass --conf-dir <dir>"
      ));
    }
    if token == "--conf-dir" || token == "--config-dir" {
      let Some(value) = token_li.get(idx + 1) else {
        return Err(format!(
          "server command '{hint}' is missing the value for '{token}'"
        ));
      };
      if value.starts_with('-') {
        return Err(format!(
          "server command '{hint}' has an invalid value '{value}' for '{token}'"
        ));
      }
      dir = Some((*value).to_owned());
      idx += 2;
      continue;
    }
    if let Some(value) = token
      .strip_prefix("--conf-dir=")
      .or_else(|| token.strip_prefix("--config-dir="))
    {
      if value.is_empty() {
        return Err(format!(
          "server command '{hint}' has an empty value for '{token}'"
        ));
      }
      dir = Some(value.to_owned());
    }
    idx += 1;
  }
  Ok(dir)
}

/// Validates a `--conf-dir` directory and returns its canonical path and
/// declared `worker_core_cnt`.
fn validate_conf_dir(dir: &str) -> result::Result<(String, usize), String> {
  let path = Path::new(dir);
  if !path.is_dir() {
    return Err(format!("configuration directory '{dir}' does not exist"));
  }
  let node_nt = path.join("node.nt");
  let text = fs::read_to_string(&node_nt)
    .map_err(|err| format!("missing required non-empty node.nt in '{dir}': {err}"))?;
  if text.trim().is_empty() {
    return Err(format!("missing required non-empty node.nt in '{dir}'"));
  }
  let raw = nt_field_value(&text, "worker_core_cnt")
    .ok_or_else(|| format!("node.nt in '{dir}' has no worker_core_cnt"))?;
  let worker_core_cnt = parse_worker_core_cnt(&raw).ok_or_else(|| {
    format!("node.nt in '{dir}' has invalid worker_core_cnt='{raw}' (expected integer >= 1)")
  })?;
  Ok((canonical_dir_string(path), worker_core_cnt))
}

/// Reads a top-level `key: value` scalar from a NestedText document.
fn nt_field_value(text: &str, key: &str) -> Option<String> {
  for raw_line in text.lines() {
    let trimmed_line = raw_line.trim();
    if trimmed_line.is_empty() || trimmed_line.starts_with('#') {
      continue;
    }
    let Some(rest) = raw_line.strip_prefix(key) else {
      continue;
    };
    let Some(value_part) = rest.strip_prefix(':') else {
      continue;
    };
    let without_comment = value_part.split('#').next().unwrap_or("");
    let trimmed = without_comment.trim();
    let unquoted = if trimmed.len() >= 2
      && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
        || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
      &trimmed[1..trimmed.len() - 1]
    } else {
      trimmed
    };
    return Some(unquoted.to_owned());
  }
  None
}

/// Parses a positive `worker_core_cnt` integer without leading zeros.
fn parse_worker_core_cnt(raw: &str) -> Option<usize> {
  let trimmed = raw.trim();
  if trimmed.is_empty()
    || trimmed.starts_with('0')
    || !trimmed.bytes().all(|byte| byte.is_ascii_digit())
  {
    return None;
  }
  trimmed.parse::<usize>().ok().filter(|value| *value >= 1)
}

/// Canonicalizes a directory path, falling back to the literal path when it
/// does not resolve on the host.
fn canonical_dir_string(path: &Path) -> String {
  fs::canonicalize(path)
    .map(|canon| canon.to_string_lossy().into_owned())
    .unwrap_or_else(|_| path.to_string_lossy().into_owned())
}
