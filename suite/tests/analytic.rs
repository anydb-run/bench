//! Plan, catalog, checksum, wire-parser and report coverage for the
//! TPC-H and ClickBench comparator.

use std::{
  env::temp_dir,
  fs::{read_to_string, remove_dir_all},
  process::id,
};

use anydb_bench::{
  Error,
  clickbench::{
    self, ClickBenchConfig, ClickBenchSample, ColumnDesc, DIAG_ROW_CNT, QueryOut, ResultDiag,
    checksum::{Checksum, canonical_cell, canonical_cell_display},
    client::{my_type_name, pg_type_name, proto},
    query::{HIGHLIGHT_LI, QUERY_CNT, catalog, query},
    report::ClickBenchReport,
    schema::{self, COLUMN_CNT, COLUMN_KIND_LI, ColumnKind},
  },
  hist::LatSummary,
  target::Target,
  tpch::{
    self, Phase, QUERY_CNT as TPCH_QUERY_CNT, QUERY_LI, TpchConfig, TpchMeasurement, TpchOp,
    TpchParam, TpchPlan, TpchReport, TpchRun, measured_query_csv, query_csv,
  },
};

type TestResult = Result<(), Error>;

/// One ClickBench sample with shared checksum and row count.
fn clickbench_sample(
  target: Target,
  query_index: u8,
  cold_us: f64,
  p50_us: f64,
  checksum: Checksum,
  row_cnt: u64,
) -> ClickBenchSample {
  let highlight = HIGHLIGHT_LI.contains(&query_index);
  ClickBenchSample {
    target,
    query_index,
    highlight,
    cold_us,
    warm: LatSummary {
      count: 1,
      mean_us: p50_us,
      p50_us,
      p95_us: p50_us,
      p99_us: p50_us * 2.0,
      max_us: p50_us * 2.0,
    },
    row_cnt,
    checksum,
    result: ResultDiag::default(),
  }
}

/// Checksum of the canonical single-column result `value`.
fn checksum_of(value: &[u8]) -> Checksum {
  let mut checksum = Checksum::default();
  checksum.push_row(&[Some(value.to_vec())]);
  checksum
}

/// Checksum of a result body.
fn checksum_of_out(out: &QueryOut) -> Checksum {
  let mut checksum = Checksum::default();
  for row in &out.row_li {
    checksum.push_row(row);
  }
  checksum
}

/// One TPC-H measurement with `avg_s` for every query.
fn tpch_measurement(avg_s: f64) -> TpchMeasurement {
  let op_li = QUERY_LI
    .iter()
    .map(|query| TpchOp {
      query_index: query.index,
      avg_s,
    })
    .collect();
  TpchMeasurement { op_li }
}

#[test]
fn clickbench_catalog_has_43_queries() -> TestResult {
  for target in Target::LIST {
    let query_li = catalog(target)?;
    assert_eq!(query_li.len(), QUERY_CNT);
    assert_eq!(query_li.first().map(|query| query.index), Some(1));
    assert_eq!(query_li.last().map(|query| query.index), Some(43));
    for query in &query_li {
      assert!(query.sql.starts_with("SELECT"), "{}", query.sql);
      assert!(!query.sql.ends_with(';'));
    }
    let highlight_li: Vec<u8> = query_li
      .iter()
      .filter(|query| query.highlight)
      .map(|query| query.index)
      .collect();
    assert_eq!(highlight_li, HIGHLIGHT_LI.to_vec());
  }
  Ok(())
}

#[test]
fn clickbench_tied_limits_have_deterministic_order() -> TestResult {
  let tie_li: [(u8, &str); 4] = [
    (9, ", RegionID LIMIT 10"),
    (11, ", MobilePhoneModel LIMIT 10"),
    (12, ", MobilePhone, MobilePhoneModel LIMIT 10"),
    (14, ", SearchPhrase LIMIT 10"),
  ];
  for target in Target::LIST {
    for (index, suffix) in tie_li {
      let query = query(target, index)?;
      assert!(
        query.sql.contains(suffix),
        "{} Q{index} lacks tie-breaker `{suffix}`: {}",
        target.name(),
        query.sql
      );
    }
  }
  Ok(())
}

#[test]
fn clickbench_dialects_differ_only_where_dialect_semantics_require() -> TestResult {
  let pg_li = catalog(Target::AnyDb)?;
  let my_li = catalog(Target::TiDb)?;
  let my_avg_li = [3, 4, 10, 28, 29, 31, 32, 33];
  for (pg, my) in pg_li.iter().zip(my_li.iter()) {
    assert_eq!(pg.index, my.index);
    if my_avg_li.contains(&pg.index) {
      assert_ne!(pg.sql, my.sql, "Q{}", pg.index);
      assert!(my.sql.contains("AS DOUBLE"), "Q{}", pg.index);
    } else if pg.index == 43 {
      assert_ne!(pg.sql, my.sql);
      assert!(pg.sql.contains("DATE_TRUNC"));
      assert!(my.sql.contains("DATE_FORMAT"));
    } else {
      assert_eq!(pg.sql, my.sql, "Q{}", pg.index);
    }
  }
  Ok(())
}

#[test]
fn clickbench_schema_and_seed_are_complete() {
  assert_eq!(COLUMN_KIND_LI.len(), COLUMN_CNT);
  let one_row = schema::insert_sql(0, 1);
  assert_eq!(one_row.matches(',').count(), COLUMN_CNT - 1);
  assert!(one_row.starts_with("INSERT INTO hits VALUES ("));
  assert!(one_row.contains("435090932899640449"));
  assert!(one_row.contains("3594120000172545465"));
  assert!(one_row.contains("2013-07-14"));
  assert!(schema::schema_sql(Target::AnyDb).contains("CREATE TABLE hits"));
  assert!(schema::schema_sql(Target::TiDb).contains("ENGINE = InnoDB"));
  assert_eq!(schema::chunk_cnt(2_000, 500).expect("chunks"), 4);
  assert!(matches!(schema::chunk_cnt(0, 1), Err(Error::Input(_))));
}

#[test]
fn clickbench_seed_hits_special_query_filters() {
  let first = schema::insert_sql(0, 2);
  assert!(first.contains("'Google Search"));
  assert!(first.contains("https://example.com/google/"));
  assert!(first.contains("'model "));
  assert!(first.contains("'phrase "));
  assert!(first.contains("2_868_770_270_353_813_622") || first.contains("2868770270353813622"));
  assert!(matches!(COLUMN_KIND_LI[63], ColumnKind::Char));
  assert!(matches!(COLUMN_KIND_LI[64], ColumnKind::Timestamp));
}

#[test]
fn clickbench_timestamps_advance_calendar() {
  assert!(schema::insert_sql(0, 1).contains("'2013-07-14 00:00:00'"));
  assert!(schema::insert_sql(86_400, 1).contains("'2013-07-15 00:00:00'"));
  assert!(schema::insert_sql(86_400 * 18, 1).contains("'2013-08-01 00:00:00'"));
}

#[test]
fn clickbench_checksum_ignores_order_and_number_format() {
  let integer = checksum_of(b"1");
  let decimal = checksum_of(b"1.0");
  let decimal_long = checksum_of(b"1.000");
  assert!(integer.matches(&decimal));
  assert!(integer.matches(&decimal_long));

  let mut forward = Checksum::default();
  forward.push_row(&[Some(b"a".to_vec())]);
  forward.push_row(&[Some(b"b".to_vec())]);
  let mut reverse = Checksum::default();
  reverse.push_row(&[Some(b"b".to_vec())]);
  reverse.push_row(&[Some(b"a".to_vec())]);
  assert!(forward.matches(&reverse));
  assert_eq!(forward.row_cnt, 2);
  assert!(!forward.matches(&checksum_of(b"a")));

  let mut null = Checksum::default();
  null.push_row(&[None]);
  assert!(!null.matches(&checksum_of(b"")));
  assert!(!checksum_of(b"a").matches(&checksum_of(b"A")));
}

#[test]
fn clickbench_checksum_normalizes_temporal_text() {
  assert_eq!(
    canonical_cell(Some(b"2013-07-14 00:00:00+00")),
    canonical_cell(Some(b"2013-07-14T00:00:00Z"))
  );
  assert_eq!(
    canonical_cell(Some(b"2013-07-14 00:00:00.500")),
    canonical_cell(Some(b"2013-07-14 00:00:00"))
  );
  assert_ne!(
    canonical_cell(Some(b"2013-07-14")),
    canonical_cell(Some(b"2013-07-15"))
  );
}

#[test]
fn clickbench_pg_data_row_parses_nulls() -> TestResult {
  let mut body = Vec::new();
  body.extend_from_slice(&2_i16.to_be_bytes());
  body.extend_from_slice(&3_i32.to_be_bytes());
  body.extend_from_slice(b"abc");
  body.extend_from_slice(&(-1_i32).to_be_bytes());
  let row = proto::pg_data_row(&body)?;
  assert_eq!(row, vec![Some(b"abc".to_vec()), None]);
  assert!(matches!(proto::pg_data_row(&[0, 1]), Err(Error::Wire(_))));
  let mut error_body = vec![b'C'];
  error_body.extend_from_slice(b"42P01\0Mmissing table\0\0");
  assert_eq!(
    proto::pg_error(&error_body),
    (String::from("42P01"), String::from("missing table"))
  );
  Ok(())
}

#[test]
fn clickbench_pg_row_description_parses_types() -> TestResult {
  let mut body = Vec::new();
  body.extend_from_slice(&2_i16.to_be_bytes());
  for (name, type_oid) in [("total", 20_u32), ("avg_res", 1700_u32)] {
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(&0_i32.to_be_bytes());
    body.extend_from_slice(&0_i16.to_be_bytes());
    body.extend_from_slice(&type_oid.to_be_bytes());
    body.extend_from_slice(&(-1_i16).to_be_bytes());
    body.extend_from_slice(&(-1_i32).to_be_bytes());
    body.extend_from_slice(&0_i16.to_be_bytes());
  }
  let column_li = proto::pg_row_description(&body)?;
  assert_eq!(column_li.len(), 2);
  assert_eq!(column_li[0].name, "total");
  assert_eq!(column_li[0].type_oid, 20);
  assert_eq!(column_li[1].name, "avg_res");
  assert_eq!(column_li[1].type_oid, 1700);
  assert_eq!(pg_type_name(20), "int8");
  assert_eq!(pg_type_name(1700), "numeric");
  assert_eq!(pg_type_name(9999), "oid_9999");
  assert!(matches!(
    proto::pg_row_description(&[0, 1]),
    Err(Error::Wire(_))
  ));
  Ok(())
}

#[test]
fn clickbench_mysql_lenenc_and_row_parse() -> TestResult {
  let mut buffer = Vec::new();
  buffer.push(5);
  buffer.extend_from_slice(b"hello");
  let mut pos = 0;
  assert_eq!(
    proto::my_lenenc_bytes(&buffer, &mut pos)?,
    Some(&b"hello"[..])
  );
  assert_eq!(pos, buffer.len());

  let mut null_pos = 0;
  assert_eq!(proto::my_lenenc_int(&[0xfb], &mut null_pos)?, None);

  let mut long = vec![0xfc, 0x34, 0x12];
  let mut long_pos = 0;
  assert_eq!(proto::my_lenenc_int(&long, &mut long_pos)?, Some(0x1234));
  long.clear();

  let row = vec![1, b'a', 0xfb, 1, b'b'];
  assert_eq!(
    proto::my_row(&row, 3)?,
    vec![Some(b"a".to_vec()), None, Some(b"b".to_vec())]
  );

  let mut error = vec![0xff, 0x48, 0x04];
  error.extend_from_slice(b"#42S02no such table");
  let (code, sqlstate, message) = proto::my_error(&error);
  assert_eq!(code, 0x0448);
  assert_eq!(sqlstate, "42S02");
  assert_eq!(message, "no such table");
  Ok(())
}

#[test]
fn clickbench_mysql_column_definition_parses_type() -> TestResult {
  let mut packet = Vec::new();
  for text in ["def", "test", "hits", "hits", "total", "total"] {
    packet.push(text.len() as u8);
    packet.extend_from_slice(text.as_bytes());
  }
  packet.push(12);
  packet.extend_from_slice(&63_u16.to_le_bytes());
  packet.extend_from_slice(&8_u32.to_le_bytes());
  packet.push(0x08);
  packet.extend_from_slice(&0_u16.to_le_bytes());
  packet.push(0);
  packet.extend_from_slice(&[0, 0]);
  let column = proto::my_column_desc(&packet)?;
  assert_eq!(column.name, "total");
  assert_eq!(column.column_type, 0x08);
  assert_eq!(column.charset, 63);
  assert_eq!(my_type_name(0x08), "bigint");
  assert_eq!(my_type_name(0xff), "geometry");
  assert!(matches!(
    proto::my_column_desc(&[1, b'd']),
    Err(Error::Wire(_))
  ));
  Ok(())
}

#[test]
fn clickbench_mysql_handshake_parses_plugin_and_salt() -> TestResult {
  let mut packet = vec![0x0a];
  packet.extend_from_slice(b"8.0.36\0");
  packet.extend_from_slice(&7_u32.to_le_bytes());
  packet.extend_from_slice(b"12345678");
  packet.push(0);
  packet.extend_from_slice(&(proto::MY_CLIENT_PROTOCOL_41 as u16).to_le_bytes());
  packet.push(45);
  packet.extend_from_slice(&2_u16.to_le_bytes());
  packet.extend_from_slice(&((proto::MY_CLIENT_PLUGIN_AUTH >> 16) as u16).to_le_bytes());
  packet.push(21);
  packet.extend_from_slice(&[0_u8; 10]);
  packet.extend_from_slice(b"abcdefghijkl");
  packet.push(0);
  packet.extend_from_slice(b"caching_sha2_password\0");
  let handshake = proto::my_handshake(&packet)?;
  assert_eq!(handshake.server_version, "8.0.36");
  assert_eq!(handshake.connection_id, 7);
  assert_eq!(handshake.charset, 45);
  assert_eq!(handshake.plugin, "caching_sha2_password");
  assert!(handshake.salt.starts_with(b"12345678"));
  Ok(())
}

#[test]
fn clickbench_report_pairs_all_queries() -> TestResult {
  let config = ClickBenchConfig::smoke();
  let mut report = ClickBenchReport::new(&config);
  for query_index in 1..=43_u8 {
    let checksum = checksum_of(b"result");
    let anydb = clickbench_sample(Target::AnyDb, query_index, 10.0, 8.0, checksum, 1);
    let tidb = clickbench_sample(Target::TiDb, query_index, 20.0, 16.0, checksum, 1);
    report.push_pair(anydb, tidb)?;
  }
  report.finish();
  assert!(report.passed(), "{:?}", report.check_li);
  assert_eq!(report.row_li.len(), QUERY_CNT);
  let first = report.row_li.first().expect("first pair");
  assert!((first.cold_ratio - 0.5).abs() < f64::EPSILON);
  assert!(report.to_markdown().contains("Result checksums"));
  assert!(report.to_json()?.contains("\"checksum_match\": true"));
  Ok(())
}

#[test]
fn clickbench_report_records_failed_query_diagnostics() -> TestResult {
  let config = ClickBenchConfig::smoke();
  let mut report = ClickBenchReport::new(&config);
  let anydb_out = QueryOut {
    column_li: vec![
      ColumnDesc {
        name: String::from("total"),
        type_code: 20,
        type_name: String::from("int8"),
      },
      ColumnDesc {
        name: String::from("avg_res"),
        type_code: 1700,
        type_name: String::from("numeric"),
      },
    ],
    row_li: vec![
      vec![Some(b"1".to_vec()), Some(b"2.5".to_vec())],
      vec![Some(b"9".to_vec()), None],
    ],
    tag: String::from("SELECT 2"),
  };
  let tidb_out = QueryOut {
    column_li: vec![
      ColumnDesc {
        name: String::from("total"),
        type_code: 8,
        type_name: String::from("bigint"),
      },
      ColumnDesc {
        name: String::from("avg_res"),
        type_code: 5,
        type_name: String::from("double"),
      },
    ],
    row_li: vec![vec![Some(b"2".to_vec()), None]],
    tag: String::from("SELECT 1"),
  };
  let mut anydb = clickbench_sample(Target::AnyDb, 3, 10.0, 8.0, checksum_of_out(&anydb_out), 2);
  anydb.result = ResultDiag::from_query(&anydb_out);
  let mut tidb = clickbench_sample(Target::TiDb, 3, 20.0, 16.0, checksum_of_out(&tidb_out), 1);
  tidb.result = ResultDiag::from_query(&tidb_out);
  report.push_pair(anydb, tidb)?;

  assert_eq!(report.diag_li.len(), 1);
  let diag = report.diag_li.first().expect("diag");
  assert_eq!(diag.query_index, 3);
  assert_eq!(diag.anydb.column_li.len(), 2);
  assert_eq!(diag.anydb.column_li[1].type_name, "numeric");
  assert_eq!(diag.anydb.row_li.len(), 2);
  let cell = &diag.anydb.row_li[0][1];
  assert_eq!(cell.raw.as_deref(), Some("2.5"));
  assert_eq!(cell.raw_hex, "322e35");
  assert_eq!(cell.canonical, "float:2.500000000e0");
  assert_eq!(diag.tidb.column_li[0].type_name, "bigint");
  assert_eq!(diag.tidb.row_li[0][1].raw, None);
  assert_eq!(diag.tidb.row_li[0][1].canonical, "null");
  assert_eq!(canonical_cell_display(Some(b" 1.0 ")), "int:1");
  assert_eq!(
    canonical_cell_display(Some(b"2013-07-14T00:00:00Z")),
    "temporal:2013-07-14 00:00:00"
  );
  assert_eq!(canonical_cell_display(None), "null");
  assert_eq!(canonical_cell_display(Some(b"")), "empty");

  let json = report.to_json()?;
  assert!(json.contains("\"diag_li\""));
  assert!(json.contains("\"type_name\": \"int8\""));
  assert!(json.contains("\"raw\": \"2.5\""));
  assert!(json.contains("\"canonical\": \"float:2.500000000e0\""));
  let markdown = report.to_markdown();
  assert!(markdown.contains("## Mismatch diagnostics"));
  assert!(markdown.contains("`2.5`"));
  assert!(markdown.contains("int:1"));

  let dir = temp_dir().join(format!("anydb-bench-clickbench-diag-{}", id()));
  let path = dir.join("diag.json");
  report.write_diag_file(&path)?;
  let written = read_to_string(&path)?;
  assert!(written.contains("\"query_index\": 3"));
  assert!(written.contains("\"canonical\": \"int:2\""));
  remove_dir_all(&dir)?;
  Ok(())
}

#[test]
fn clickbench_diagnostic_truncates_to_ten_rows() {
  let out = QueryOut {
    column_li: Vec::new(),
    row_li: (0..12)
      .map(|index| vec![Some(index.to_string().into_bytes())])
      .collect(),
    tag: String::new(),
  };
  let diag = ResultDiag::from_query(&out);
  assert_eq!(diag.row_li.len(), DIAG_ROW_CNT);
  assert_eq!(diag.row_li[9][0].raw.as_deref(), Some("9"));
}

#[test]
fn clickbench_mysql_dialect_avoids_decimal_scale_truncation() -> TestResult {
  for index in [3, 4, 10, 28, 29, 31, 32, 33] {
    let my = clickbench::query(Target::TiDb, index)?;
    assert!(my.sql.contains("AS DOUBLE"), "Q{index}: {}", my.sql);
  }
  let q29 = clickbench::query(Target::TiDb, 29)?.sql;
  assert!(q29.contains(r"'\\1'"), "{q29}");
  assert!(q29.contains("SUM(length(Referer))"));
  let pg29 = clickbench::query(Target::AnyDb, 29)?.sql;
  assert!(pg29.contains(r"'\1'"), "{pg29}");
  Ok(())
}

#[test]
fn tpch_catalog_has_22_queries() {
  assert_eq!(QUERY_LI.len(), TPCH_QUERY_CNT);
  let multi_way_cnt = QUERY_LI.iter().filter(|query| query.multi_way_join).count();
  assert_eq!(multi_way_cnt, 11);
  assert_eq!(
    query_csv(),
    "q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12,q13,q14,q15,q16,q17,q18,q19,q20,q21,q22"
  );
  for (offset, query) in QUERY_LI.iter().enumerate() {
    assert_eq!(query.index as usize, offset + 1);
    assert_eq!(query.name, format!("q{}", offset + 1));
  }
}

#[test]
fn tpch_plan_pairs_both_targets() -> TestResult {
  let plan = TpchPlan::new(TpchConfig::smoke())?;
  plan.verify_pair_parity()?;
  let inv_li = plan.invocation_li();
  assert_eq!(inv_li.len(), 10);
  assert_eq!(inv_li[0].phase, Phase::CleanupBefore);
  assert_eq!(inv_li[2].phase, Phase::Prepare);
  assert_eq!(inv_li[4].phase, Phase::ColdRun);
  assert_eq!(inv_li[4].count, 21);
  assert_eq!(inv_li[6].phase, Phase::WarmRun);
  assert_eq!(inv_li[6].count, 21);
  assert_eq!(inv_li[8].phase, Phase::CleanupAfter);
  for pair in inv_li.as_chunks::<2>().0 {
    assert_eq!(pair[0].target, Target::AnyDb);
    assert_eq!(pair[1].target, Target::TiDb);
    assert_eq!(
      pair[0].workload_fingerprint(),
      pair[1].workload_fingerprint()
    );
  }
  assert!(inv_li[4].arg_li.contains(&String::from("--check=true")));
  assert!(inv_li[2].arg_li.contains(&String::from("--analyze")));
  let query_arg = inv_li[4]
    .arg_li
    .iter()
    .position(|arg| arg == "--queries")
    .and_then(|idx| inv_li[4].arg_li.get(idx + 1))
    .map(String::as_str);
  assert_eq!(
    query_arg,
    Some("q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12,q13,q14,q15,q16,q17,q18,q19,q20,q21,q22")
  );

  let mut no_check = TpchConfig::smoke();
  no_check.check_output = false;
  let plan = TpchPlan::new(no_check)?;
  assert!(
    !plan.invocation_li()[4]
      .arg_li
      .contains(&String::from("--check=true"))
  );

  let mut keep_data = TpchConfig::smoke();
  keep_data.cleanup = false;
  let plan = TpchPlan::new(keep_data)?;
  let inv_li = plan.invocation_li();
  assert_eq!(inv_li.len(), 8);
  assert!(!inv_li.iter().any(|inv| inv.phase == Phase::CleanupAfter));

  let mut reuse = TpchConfig::smoke();
  reuse.reuse_data = true;
  let plan = TpchPlan::new(reuse)?;
  let inv_li = plan.invocation_li();
  assert_eq!(inv_li.len(), 4);
  assert!(!inv_li.iter().any(|inv| matches!(
    inv.phase,
    Phase::CleanupBefore | Phase::Prepare | Phase::CleanupAfter
  )));
  Ok(())
}

#[test]
fn tpch_q1_official_answer_check() -> TestResult {
  assert!(measured_query_csv().starts_with("q2,q3,"));
  assert!(!measured_query_csv().split(',').any(|name| name == "q1"));
  assert!(tpch::q1_query(Target::AnyDb).contains("108"));
  assert!(tpch::q1_query(Target::TiDb).contains("108"));
  let row_li = tpch::q1::Q1_ANSWER_LI
    .iter()
    .map(|row| {
      row
        .iter()
        .map(|cell| Some(cell.as_bytes().to_vec()))
        .collect()
    })
    .collect();
  let out = QueryOut {
    column_li: Vec::new(),
    row_li,
    tag: String::new(),
  };
  tpch::verify_q1_answer(&out)?;
  let mut bad_sum = out.clone();
  bad_sum.row_li[0][2] = Some(b"37734000.00".to_vec());
  assert!(matches!(
    tpch::verify_q1_answer(&bad_sum),
    Err(Error::Input(msg)) if msg.contains("column 2")
  ));
  let mut bad_avg = out.clone();
  bad_avg.row_li[0][6] = Some(b"25.900000".to_vec());
  assert!(matches!(
    tpch::verify_q1_answer(&bad_avg),
    Err(Error::Input(msg)) if msg.contains("column 6")
  ));
  Ok(())
}

#[test]
fn tpch_measurement_parses_summary_only() -> TestResult {
  let text = "\
[{\"Prefix\":\"[Current] \",\"Operation\":\"Q1\",\"Avg(s)\":\"9.99s\"}]\n\
[{\"Prefix\":\"[Summary] \",\"Operation\":\"Q1\",\"Avg(s)\":\"0.12s\"},\
{\"Prefix\":\"[Summary] \",\"Operation\":\"Q2\",\"Avg(s)\":\"1.50s\"}]\n\
Finished\n";
  let mut measurement = TpchMeasurement::parse(text)?;
  assert_eq!(measurement.op_li.len(), 2);
  assert_eq!(measurement.op(1).map(|op| op.avg_s), Some(0.12));
  assert_eq!(measurement.op(2).map(|op| op.avg_s), Some(1.5));
  assert!(matches!(
    TpchMeasurement::parse("no summary"),
    Err(Error::Input(_))
  ));
  assert!(matches!(
    measurement.insert_op(TpchOp {
      query_index: 1,
      avg_s: 0.25,
    }),
    Err(Error::Input(_))
  ));
  measurement.insert_op(TpchOp {
    query_index: 3,
    avg_s: 0.75,
  })?;
  assert_eq!(measurement.op(3).map(|op| op.avg_s), Some(0.75));
  assert_eq!(measurement.op_li.last().map(|op| op.query_index), Some(3));
  Ok(())
}

#[test]
fn tpch_report_pairs_cold_and_warm() -> TestResult {
  let anydb_cold = tpch_measurement(0.5);
  let anydb_warm = tpch_measurement(0.25);
  let tidb_cold = tpch_measurement(0.75);
  let tidb_warm = tpch_measurement(0.5);
  let mut report = TpchReport::new(TpchParam {
    scale_factor: 1,
    warm_repeat_cnt: 1,
    cold_count: 22,
    warm_count: 22,
  });
  report.push_pair(
    TpchRun {
      target: Target::AnyDb,
      cold: &anydb_cold,
      warm: &anydb_warm,
    },
    TpchRun {
      target: Target::TiDb,
      cold: &tidb_cold,
      warm: &tidb_warm,
    },
  )?;
  report.finish();
  report.check_output(true, "checked");
  assert!(report.passed(), "{:?}", report.check_li);
  assert_eq!(report.row_li.len(), TPCH_QUERY_CNT);
  let first = report.row_li.first().expect("first row");
  assert!((first.cold_ratio - (500.0 / 750.0)).abs() < 1e-9);
  assert!((first.warm_ratio - 0.5).abs() < 1e-9);
  let multi_way_cnt = report
    .row_li
    .iter()
    .filter(|row| row.multi_way_join)
    .count();
  assert_eq!(multi_way_cnt, 11);
  assert!(report.to_markdown().contains("multi-way join"));
  assert!(report.to_json()?.contains("\"name\": \"q1\""));
  Ok(())
}

#[test]
fn clickbench_config_rejects_bad_sizes() {
  let mut config = ClickBenchConfig::smoke();
  config.row_cnt = 0;
  assert!(matches!(config.validate(), Err(Error::Input(_))));
  let mut config = ClickBenchConfig::smoke();
  config.chunk_row_cnt = config.row_cnt + 1;
  assert!(matches!(config.validate(), Err(Error::Input(_))));
  let mut config = ClickBenchConfig::smoke();
  config.warm_cnt = 0;
  assert!(matches!(config.validate(), Err(Error::Input(_))));
}

#[test]
fn clickbench_module_reexports_query_helper() -> TestResult {
  let query = clickbench::query(Target::AnyDb, 24)?;
  assert!(query.highlight);
  assert!(query.sql.contains("ORDER BY EventTime"));
  assert!(tpch::query(5)?.multi_way_join);
  Ok(())
}
