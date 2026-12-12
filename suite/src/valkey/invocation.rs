//! Invocation shapes and the deterministic process plan.
//!
//! Every memtier and go-ycsb process of one group shares its workload
//! parameters; only the wire port and the measurement path differ, so the
//! three endpoints are compared under identical conditions.

use std::path::Path;

use crate::{
  error::{Error, Result},
  valkey::{
    plan::{
      DEFAULT_REQUEST_DISTRIBUTION, DEFAULT_TABLE, MEMTIER_PERCENTILE_LI, ValkeyConfig,
      require_fixed_image_tag,
    },
    target::ValkeyTarget,
  },
  ycsb::{Phase, Workload},
};

/// Execution flags that a published baseline must satisfy.
#[derive(Debug, Clone, Copy, Default)]
pub struct BaselineOption {
  /// Whether the smoke sizing was requested.
  pub is_smoke: bool,
  /// Whether the memtier phase was skipped.
  pub skip_memtier: bool,
  /// Whether the go-ycsb phase was skipped.
  pub skip_ycsb: bool,
  /// Whether the container invariants were skipped.
  pub skip_invariant: bool,
  /// Whether the idle RSS sample was skipped.
  pub skip_idle: bool,
  /// Whether the AnyDB daemon is profiled.
  pub flame_anydb: bool,
}

/// One go-ycsb value encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DataKind {
  /// One string value per record.
  Str,
  /// One hash per record.
  Hash,
}

impl DataKind {
  /// Every supported datatype; JSON stays in `valkey_bench` because the
  /// upstream driver still writes the obsolete `.` root path.
  pub const LIST: [Self; 2] = [Self::Str, Self::Hash];

  /// `redis.datatype` property value.
  #[inline]
  pub const fn wire_name(self) -> &'static str {
    match self {
      Self::Str => "string",
      Self::Hash => "hash",
    }
  }

  /// Parses the command-line spelling.
  pub fn parse(text: &str) -> Option<Self> {
    match text {
      "string" | "str" => Some(Self::Str),
      "hash" => Some(Self::Hash),
      _ => None,
    }
  }
}

/// One memtier workload shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum MemtierCase {
  /// Built-in SET:GET 1:10.
  GetSet1To10,
  /// Built-in SET:GET 1:1.
  GetSet1To1,
  /// Arbitrary HSET:HGET 1:10.
  HashSet1To10,
  /// Arbitrary HSET:HGET 1:1.
  HashSet1To1,
  /// Arbitrary ZADD write stream.
  ZAdd,
}

impl MemtierCase {
  /// Canonical execution order.
  pub const LIST: [Self; 5] = [
    Self::GetSet1To10,
    Self::GetSet1To1,
    Self::HashSet1To10,
    Self::HashSet1To1,
    Self::ZAdd,
  ];

  /// Stable report name and file stem.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::GetSet1To10 => "get-set-1-10",
      Self::GetSet1To1 => "get-set-1-1",
      Self::HashSet1To10 => "hset-hget-1-10",
      Self::HashSet1To1 => "hset-hget-1-1",
      Self::ZAdd => "zadd",
    }
  }

  /// One-line operation mix recorded in the report.
  #[inline]
  pub const fn mix(self) -> &'static str {
    match self {
      Self::GetSet1To10 => "SET:GET=1:10",
      Self::GetSet1To1 => "SET:GET=1:1",
      Self::HashSet1To10 => "HSET:HGET=1:10",
      Self::HashSet1To1 => "HSET:HGET=1:1",
      Self::ZAdd => "ZADD only",
    }
  }

  /// Built-in `--ratio` value, when the case uses one.
  #[inline]
  pub const fn ratio(self) -> Option<&'static str> {
    match self {
      Self::GetSet1To10 => Some("1:10"),
      Self::GetSet1To1 => Some("1:1"),
      Self::HashSet1To10 | Self::HashSet1To1 | Self::ZAdd => None,
    }
  }

  /// Whether the arbitrary command pair is read-heavy.
  #[inline]
  pub const fn is_one_to_ten(self) -> bool {
    matches!(self, Self::GetSet1To10 | Self::HashSet1To10)
  }

  /// Parses the command-line spelling.
  pub fn parse(text: &str) -> Option<Self> {
    match text {
      "get-set-1-10" | "getset1to10" => Some(Self::GetSet1To10),
      "get-set-1-1" | "getset1to1" => Some(Self::GetSet1To1),
      "hset-hget-1-10" | "hashset1to10" => Some(Self::HashSet1To10),
      "hset-hget-1-1" | "hashset1to1" => Some(Self::HashSet1To1),
      "zadd" => Some(Self::ZAdd),
      _ => None,
    }
  }
}

/// One memtier process invocation.
#[derive(Debug, Clone)]
pub struct MemtierInvocation {
  /// Compared endpoint.
  pub target: ValkeyTarget,
  /// Workload shape.
  pub case: MemtierCase,
  /// Concurrent connections.
  pub parallel_cnt: u32,
  /// Deterministic measurement file name.
  pub file_name: String,
  /// Arguments excluding the program path.
  pub arg_li: Vec<String>,
}

impl MemtierInvocation {
  /// Command line with the program path, used in logs and failure messages.
  #[must_use]
  pub fn command_line(&self, program: &Path) -> String {
    let mut out = program.display().to_string();
    for arg in &self.arg_li {
      out.push(' ');
      out.push_str(arg);
    }
    out
  }

  /// Workload parameters that must match across the three endpoints.
  ///
  /// The port and the measurement path are the only permitted differences.
  #[must_use]
  pub fn fingerprint(&self) -> String {
    let mut out = String::new();
    for arg in &self.arg_li {
      if arg.starts_with("--port=") || arg.starts_with("--json-out-file=") {
        continue;
      }
      out.push_str(arg);
      out.push('\n');
    }
    out
  }
}

/// One go-ycsb process invocation.
#[derive(Debug, Clone)]
pub struct YcsbInvocation {
  /// Compared endpoint.
  pub target: ValkeyTarget,
  /// YCSB workload.
  pub workload: Workload,
  /// Value datatype.
  pub data_kind: DataKind,
  /// Load or measured run.
  pub phase: Phase,
  /// Worker count of this process.
  pub thread_cnt: u32,
  /// Deterministic measurement file name.
  pub file_name: String,
  /// Arguments excluding the program path.
  pub arg_li: Vec<String>,
}

impl YcsbInvocation {
  /// Command line with the program path, used in logs and failure messages.
  #[must_use]
  pub fn command_line(&self, program: &Path) -> String {
    let mut out = program.display().to_string();
    for arg in &self.arg_li {
      out.push(' ');
      out.push_str(arg);
    }
    out
  }

  /// Workload parameters that must match across the three endpoints.
  #[must_use]
  pub fn fingerprint(&self) -> String {
    let mut out = String::new();
    let mut idx = 0;
    while idx + 1 < self.arg_li.len() {
      if self.arg_li[idx] == "-p" {
        let prop = &self.arg_li[idx + 1];
        if !prop.starts_with("redis.addr=") && !prop.starts_with("measurement.output_file=") {
          out.push_str(prop);
          out.push('\n');
        }
        idx += 2;
      } else {
        out.push_str(&self.arg_li[idx]);
        out.push('\n');
        idx += 1;
      }
    }
    out
  }
}

/// One go-ycsb invocation shape shared by the three endpoints.
#[derive(Debug, Clone, Copy)]
pub struct YcsbRun {
  /// YCSB workload.
  pub workload: Workload,
  /// Value datatype.
  pub data_kind: DataKind,
  /// Load or measured run.
  pub phase: Phase,
  /// Worker count of this process.
  pub thread_cnt: u32,
}

/// Ordered process plan for one comparison run.
#[derive(Debug, Clone)]
pub struct Plan {
  config: ValkeyConfig,
  method_li: Vec<MemtierCase>,
  workload_li: Vec<Workload>,
  data_li: Vec<DataKind>,
}

impl Plan {
  /// Builds a validated plan.
  ///
  /// # Errors
  ///
  /// Returns an input error for invalid configuration, no method or workload,
  /// or a go-ycsb workload outside A, B and C.
  pub fn new(
    config: ValkeyConfig,
    method_li: Vec<MemtierCase>,
    workload_li: Vec<Workload>,
    data_li: Vec<DataKind>,
  ) -> Result<Self> {
    config.validate()?;
    if method_li.is_empty() {
      return Err(Error::Input(String::from(
        "at least one memtier method is required",
      )));
    }
    if workload_li.is_empty() {
      return Err(Error::Input(String::from(
        "at least one go-ycsb workload is required",
      )));
    }
    for workload in &workload_li {
      if !matches!(workload, Workload::A | Workload::B | Workload::C) {
        return Err(Error::Input(format!(
          "go-ycsb workload {} is outside A, B and C",
          workload.name()
        )));
      }
    }
    if data_li.is_empty() {
      return Err(Error::Input(String::from(
        "at least one go-ycsb datatype is required",
      )));
    }
    let mut method_li = method_li;
    method_li.sort_unstable();
    method_li.dedup();
    let mut workload_li = workload_li;
    workload_li.sort_unstable();
    workload_li.dedup();
    let mut data_li = data_li;
    data_li.sort_unstable();
    data_li.dedup();
    Ok(Self {
      config,
      method_li,
      workload_li,
      data_li,
    })
  }

  /// Requires the plan to cover every full comparison point and fixed image.
  ///
  /// # Errors
  ///
  /// Returns an input error naming the first reduced phase, method, workload,
  /// datatype, sizing field or image tag.
  pub fn baseline_parity(&self, opt: &BaselineOption, pd_tag: &str, tikv_tag: &str) -> Result<()> {
    if opt.is_smoke {
      return Err(Error::Input(String::from(
        "baseline: --smoke sizing cannot publish a baseline",
      )));
    }
    if opt.skip_memtier || opt.skip_ycsb || opt.skip_invariant || opt.skip_idle {
      return Err(Error::Input(String::from(
        "baseline: every measurement phase is mandatory",
      )));
    }
    if !opt.flame_anydb {
      return Err(Error::Input(String::from(
        "baseline: --flamegraph anydbd is mandatory",
      )));
    }
    self.config.full_parity()?;
    if self.method_li != MemtierCase::LIST {
      return Err(Error::Input(String::from(
        "baseline: every memtier method is mandatory",
      )));
    }
    if self.workload_li != [Workload::A, Workload::B, Workload::C] {
      return Err(Error::Input(String::from(
        "baseline: go-ycsb workloads A, B and C are mandatory",
      )));
    }
    if self.data_li != DataKind::LIST {
      return Err(Error::Input(String::from(
        "baseline: every go-ycsb datatype is mandatory",
      )));
    }
    require_fixed_image_tag("PD_TAG", pd_tag)?;
    require_fixed_image_tag("TIKV_TAG", tikv_tag)
  }

  /// Shared configuration.
  #[inline]
  pub fn config(&self) -> &ValkeyConfig {
    &self.config
  }

  /// Canonical memtier method order.
  #[inline]
  pub fn method_li(&self) -> &[MemtierCase] {
    &self.method_li
  }

  /// Canonical go-ycsb workload order.
  #[inline]
  pub fn workload_li(&self) -> &[Workload] {
    &self.workload_li
  }

  /// Canonical go-ycsb datatype order.
  #[inline]
  pub fn data_li(&self) -> &[DataKind] {
    &self.data_li
  }

  /// Every memtier process in execution order.
  #[must_use]
  pub fn memtier_invocation_li(&self, out_dir: &Path) -> Vec<MemtierInvocation> {
    let mut out_li = Vec::with_capacity(
      self.method_li.len() * self.config.parallel_li.len() * ValkeyTarget::LIST.len(),
    );
    for &case in &self.method_li {
      for &parallel_cnt in &self.config.parallel_li {
        for target in ValkeyTarget::LIST {
          out_li.push(self.memtier_invocation(target, case, parallel_cnt, out_dir));
        }
      }
    }
    out_li
  }

  /// Every go-ycsb process in execution order.
  #[must_use]
  pub fn ycsb_invocation_li(&self, out_dir: &Path) -> Vec<YcsbInvocation> {
    let thread_cnt = self.config.ycsb_thread_li.len();
    let target_cnt = ValkeyTarget::LIST.len();
    let mut out_li = Vec::with_capacity(
      self.workload_li.len() * self.data_li.len() * target_cnt * (1 + thread_cnt),
    );
    for &workload in &self.workload_li {
      for &data_kind in &self.data_li {
        for target in ValkeyTarget::LIST {
          out_li.push(self.ycsb_invocation(
            target,
            YcsbRun {
              workload,
              data_kind,
              phase: Phase::Load,
              thread_cnt: self.config.ycsb_load_thread_cnt,
            },
            out_dir,
          ));
        }
        for &thread_cnt in &self.config.ycsb_thread_li {
          for target in ValkeyTarget::LIST {
            out_li.push(self.ycsb_invocation(
              target,
              YcsbRun {
                workload,
                data_kind,
                phase: Phase::Run,
                thread_cnt,
              },
              out_dir,
            ));
          }
        }
      }
    }
    out_li
  }

  /// Verifies that every memtier group shares identical workload parameters.
  ///
  /// # Errors
  ///
  /// Returns an input error when a group is missing an endpoint or differs
  /// beyond the port and measurement path.
  pub fn verify_memtier_parity(&self, out_dir: &Path) -> Result<()> {
    let inv_li = self.memtier_invocation_li(out_dir);
    for (idx, inv) in inv_li.iter().enumerate() {
      if idx % ValkeyTarget::LIST.len() != 0 {
        continue;
      }
      let group = &inv_li[idx..idx + ValkeyTarget::LIST.len()];
      for (offset, member) in group.iter().enumerate() {
        if member.target != ValkeyTarget::LIST[offset]
          || member.case != inv.case
          || member.parallel_cnt != inv.parallel_cnt
        {
          return Err(Error::Input(format!(
            "memtier group order mismatch on {} p{}",
            inv.case.name(),
            inv.parallel_cnt
          )));
        }
        if member.fingerprint() != inv.fingerprint() {
          return Err(Error::Input(format!(
            "memtier parameters differ on {} p{}",
            inv.case.name(),
            inv.parallel_cnt
          )));
        }
      }
    }
    Ok(())
  }

  /// Verifies that every go-ycsb group shares identical workload parameters.
  ///
  /// # Errors
  ///
  /// Returns an input error when a group is missing an endpoint, differs beyond
  /// the address and measurement path, or requests JSON.
  pub fn verify_ycsb_parity(&self, out_dir: &Path) -> Result<()> {
    let inv_li = self.ycsb_invocation_li(out_dir);
    let target_cnt = ValkeyTarget::LIST.len();
    for (idx, inv) in inv_li.iter().enumerate() {
      if idx % target_cnt != 0 {
        continue;
      }
      let group = &inv_li[idx..idx + target_cnt];
      for (offset, member) in group.iter().enumerate() {
        if member.target != ValkeyTarget::LIST[offset]
          || member.workload != inv.workload
          || member.data_kind != inv.data_kind
          || member.phase != inv.phase
          || member.thread_cnt != inv.thread_cnt
        {
          return Err(Error::Input(format!(
            "go-ycsb group order mismatch on {} {} {}",
            inv.workload.name(),
            inv.data_kind.wire_name(),
            inv.phase.name()
          )));
        }
        if member.fingerprint() != inv.fingerprint() {
          return Err(Error::Input(format!(
            "go-ycsb parameters differ on {} {}",
            inv.workload.name(),
            inv.data_kind.wire_name()
          )));
        }
      }
      let datatype = format!("redis.datatype={}", inv.data_kind.wire_name());
      let json = String::from("redis.datatype=json");
      if !inv.arg_li.iter().any(|arg| arg == &datatype) || inv.arg_li.iter().any(|arg| arg == &json)
      {
        return Err(Error::Input(format!(
          "go-ycsb run {} {} does not declare its only datatype",
          inv.workload.name(),
          inv.data_kind.wire_name()
        )));
      }
    }
    Ok(())
  }

  /// Builds one memtier invocation.
  fn memtier_invocation(
    &self,
    target: ValkeyTarget,
    case: MemtierCase,
    parallel_cnt: u32,
    out_dir: &Path,
  ) -> MemtierInvocation {
    let config = &self.config;
    let file_name = memtier_file_name(target, case, parallel_cnt);
    let output = out_dir.join(&file_name);
    let mut arg_li = Vec::with_capacity(24);
    arg_li.push(String::from("--protocol=redis"));
    arg_li.push(format!("--server={}", config.host));
    arg_li.push(format!("--port={}", config.port(target)));
    arg_li.push(format!("--threads={parallel_cnt}"));
    arg_li.push(String::from("--clients=1"));
    arg_li.push(format!("--test-time={}", config.test_time_s));
    arg_li.push(String::from("--key-minimum=1"));
    arg_li.push(format!("--key-maximum={}", config.key_max));
    arg_li.push(format!("--data-size={}", config.data_size));
    arg_li.push(format!("--key-prefix=vk-{}-", case.name()));
    if !config.password.is_empty() {
      arg_li.push(format!("--authenticate={}", config.password));
    }
    arg_li.push(format!("--print-percentiles={MEMTIER_PERCENTILE_LI}"));
    arg_li.push(String::from("--hide-histogram"));
    arg_li.push(format!("--json-out-file={}", output.to_string_lossy()));
    if let Some(ratio) = case.ratio() {
      arg_li.push(format!("--ratio={ratio}"));
      arg_li.push(String::from("--key-pattern=R:R"));
    } else if case == MemtierCase::ZAdd {
      push_command(&mut arg_li, "ZADD __key__ 1 __data__", 1);
    } else {
      push_command(&mut arg_li, "HSET __key__ field __data__", 1);
      push_command(
        &mut arg_li,
        "HGET __key__ field",
        if case.is_one_to_ten() { 10 } else { 1 },
      );
    }
    MemtierInvocation {
      target,
      case,
      parallel_cnt,
      file_name,
      arg_li,
    }
  }

  /// Builds one go-ycsb invocation.
  fn ycsb_invocation(&self, target: ValkeyTarget, run: YcsbRun, out_dir: &Path) -> YcsbInvocation {
    let config = &self.config;
    let YcsbRun {
      workload,
      data_kind,
      phase,
      thread_cnt,
    } = run;
    let file_name = ycsb_file_name(target, workload, data_kind, phase, thread_cnt);
    let output = out_dir.join(&file_name);
    let mut arg_li = Vec::with_capacity(34);
    arg_li.push(String::from(phase.name()));
    arg_li.push(String::from("redis"));
    arg_li.push(String::from("-P"));
    arg_li.push(
      config
        .workload_path(workload)
        .to_string_lossy()
        .into_owned(),
    );
    push_prop(&mut arg_li, "redis.mode", "single");
    push_prop(&mut arg_li, "redis.addr", &config.addr(target));
    push_prop(&mut arg_li, "redis.datatype", data_kind.wire_name());
    push_prop(&mut arg_li, "redis.password", &config.password);
    push_prop(
      &mut arg_li,
      "recordcount",
      &config.ycsb_record_cnt.to_string(),
    );
    push_prop(
      &mut arg_li,
      "operationcount",
      &config.ycsb_op_cnt.to_string(),
    );
    push_prop(&mut arg_li, "fieldcount", &config.field_cnt.to_string());
    push_prop(&mut arg_li, "fieldlength", &config.field_len.to_string());
    push_prop(&mut arg_li, "table", DEFAULT_TABLE);
    push_prop(&mut arg_li, "threadcount", &thread_cnt.to_string());
    push_prop(
      &mut arg_li,
      "requestdistribution",
      DEFAULT_REQUEST_DISTRIBUTION,
    );
    push_prop(&mut arg_li, "measurementtype", "histogram");
    push_prop(&mut arg_li, "outputstyle", "json");
    match phase {
      Phase::Load => push_prop(&mut arg_li, "dropdata", "true"),
      Phase::Run => {
        push_prop(&mut arg_li, "dropdata", "false");
        push_prop(&mut arg_li, "warmuptime", &config.ycsb_warmup_s.to_string());
      }
    }
    push_prop(
      &mut arg_li,
      "measurement.output_file",
      &output.to_string_lossy(),
    );
    YcsbInvocation {
      target,
      workload,
      data_kind,
      phase,
      thread_cnt,
      file_name,
      arg_li,
    }
  }
}

/// Appends one arbitrary `--command` plus its own ratio.
fn push_command(arg_li: &mut Vec<String>, command: &str, ratio: u32) {
  arg_li.push(format!("--command={command}"));
  arg_li.push(format!("--command-ratio={ratio}"));
}

/// Appends one `-p key=value` pair.
fn push_prop(arg_li: &mut Vec<String>, key: &str, value: &str) {
  arg_li.push(String::from("-p"));
  arg_li.push(format!("{key}={value}"));
}

/// Deterministic memtier measurement file name.
#[must_use]
pub fn memtier_file_name(target: ValkeyTarget, case: MemtierCase, parallel_cnt: u32) -> String {
  format!(
    "memtier-{}-{}-p{parallel_cnt}.json",
    target.name(),
    case.name()
  )
}

/// Deterministic go-ycsb measurement file name.
#[must_use]
pub fn ycsb_file_name(
  target: ValkeyTarget,
  workload: Workload,
  data_kind: DataKind,
  phase: Phase,
  thread_cnt: u32,
) -> String {
  format!(
    "ycsb-{}-{}-{}-{}-{thread_cnt}t.json",
    target.name(),
    data_kind.wire_name(),
    workload.name(),
    phase.name()
  )
}
