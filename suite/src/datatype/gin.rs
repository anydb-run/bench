//! Expression-GIN residual recheck elision benchmark.

use core::{cell::Cell, hint::black_box};
use std::{collections::BTreeMap, ops::Bound, time::Instant};

use anydb_base::{DatabaseId, IndexId, OrgId, TimeoutBudget};
use anydb_fts::{
  KvPair,
  error::{Error as FtsError, Result as FtsResult},
  gin::ShardedGin,
  key::GinConfig,
  store::{GinDocAlloc, GinDocKey, GinStore, GinWriteKey},
};
use anydb_fts_core::{TsConfig, TsVector, parse_or_build_query, parse_or_tokenize_vector};
use anydb_index::Handle;
use anydb_spi_kv::WriteCond;
use hio::MockRuntime;

use super::{DIM, input_err};
use crate::{
  Result,
  report::{AblationSpec, BenchReport},
};

#[derive(Default)]
struct BenchGinStore {
  map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl GinStore for BenchGinStore {
  async fn get(
    &mut self,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> FtsResult<Option<Vec<u8>>> {
    Ok(self.map.get(key).cloned())
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    _budget: TimeoutBudget,
  ) -> FtsResult<Vec<Option<Vec<u8>>>> {
    Ok(key_li.iter().map(|k| self.map.get(k).cloned()).collect())
  }

  async fn put(
    &mut self,
    key: &[u8],
    value: &[u8],
    _budget: TimeoutBudget,
  ) -> FtsResult<()> {
    self.map.insert(key.to_vec(), value.to_vec());
    Ok(())
  }

  async fn put_with_cond(
    &mut self,
    key: &[u8],
    value: &[u8],
    _cond: WriteCond,
    _budget: TimeoutBudget,
  ) -> FtsResult<()> {
    // Single-owner in-memory store: no concurrent writer can invalidate the
    // existence observed before the write, so the precondition always holds.
    self.map.insert(key.to_vec(), value.to_vec());
    Ok(())
  }

  async fn delete(&mut self, key: &[u8], _budget: TimeoutBudget) -> FtsResult<()> {
    self.map.remove(key);
    Ok(())
  }

  async fn delete_with_cond(
    &mut self,
    key: &[u8],
    _cond: WriteCond,
    _budget: TimeoutBudget,
  ) -> FtsResult<()> {
    // Single-owner in-memory store: see `put_with_cond`.
    self.map.remove(key);
    Ok(())
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: Option<&[u8]>,
    limit: u32,
    _budget: TimeoutBudget,
  ) -> FtsResult<Vec<KvPair>> {
    if let Some(end) = end
      && begin >= end
    {
      return Ok(Vec::new());
    }
    let take = limit as usize;
    let row_li = match end {
      Some(end) => self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Excluded(end)))
        .take(take),
      None => self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Unbounded))
        .take(take),
    };
    Ok(row_li.map(|(k, v)| (k.clone(), v.clone())).collect())
  }
}

#[derive(Default)]
struct BenchDocAlloc(Cell<u64>);

impl GinDocAlloc for BenchDocAlloc {
  async fn next_doc_id(
    &self,
    _key: GinDocKey,
    _now_ms: u64,
    _budget: TimeoutBudget,
  ) -> FtsResult<u64> {
    let next = self.0.get().saturating_add(1);
    self.0.set(next);
    Ok(next)
  }
}

/// Measures the end-to-end cost an expression-GIN scan can elide.
///
/// Every variant starts from a real `ShardedGin::search_handle_li` lookup and
/// consumes the returned candidate handles. The elided path stops there; the
/// expression path re-tokenizes each candidate with `parse_or_tokenize_vector`
/// and matches the query; the stored path matches the persisted `tsvector`.
/// Comparing these totals shows the real saving instead of adding the elided
/// time to both sides of the inequality.
pub(super) fn bench_gin_residual_elision(report: &mut BenchReport, iter_cnt: usize) -> Result<()> {
  let rep = (iter_cnt / 16).max(1);
  let doc_cnt = 192_usize;
  let rt = MockRuntime::new().map_err(input_err)?;
  for (cfg, tag, query_text) in [
    (TsConfig::Simple, "simple", "database & search"),
    (TsConfig::Auto, "auto", "数据库 & 查询"),
  ] {
    let write_key = GinWriteKey::new(
      GinDocKey::new(OrgId(1), DatabaseId(1)),
      0,
      TimeoutBudget::empty(),
    );
    let (mut store, gin, query, cand_li, text_li, stored_li) = rt
      .block_on(async {
        let mut store = BenchGinStore::default();
        let gin = ShardedGin::new(
          GinConfig::new(anydb_catalog::FIRST_USER_PHYS_TABLE_ID, IndexId::new(3))
            .with_tokenizer(cfg),
        )?;
        let alloc = BenchDocAlloc::default();
        let mut text_li = Vec::with_capacity(doc_cnt);
        let mut stored_li = Vec::with_capacity(doc_cnt);
        for idx in 0..doc_cnt {
          let text = match idx % 4 {
            0 => "database search engine quick brown fox",
            1 => "数据库 查询 优化 引擎",
            2 => "multilingual 数据库 search with カタカナ",
            _ => "unrelated text about the weather",
          };
          let text = format!("{text} doc {idx}");
          gin
            .insert_text(
              &mut store,
              &alloc,
              write_key,
              &Handle::Int(idx as i64),
              &text,
            )
            .await?;
          stored_li.push(TsVector::from_text(&text, cfg));
          text_li.push(text);
        }
        let query = parse_or_build_query(query_text, cfg)?;
        let handle_li = gin
          .search_handle_li(&mut store, &query, TimeoutBudget::empty())
          .await?;
        let cand_li: Vec<usize> = handle_li
          .iter()
          .filter_map(|handle| match *handle {
            Handle::Int(id) => usize::try_from(id).ok(),
            _ => None,
          })
          .collect();
        Ok::<_, FtsError>((store, gin, query, cand_li, text_li, stored_li))
      })
      .map_err(input_err)?;

    let cand_cnt = cand_li.len().max(1);
    let handle_idx = |handle: &Handle| match *handle {
      Handle::Int(id) => usize::try_from(id).ok(),
      _ => None,
    };
    let (elided_ns, expr_path_ns, stored_path_ns) = rt
      .block_on(async {
        let mut elided_best = f64::INFINITY;
        let mut expr_best = f64::INFINITY;
        let mut stored_best = f64::INFINITY;
        for _ in 0..5 {
          let start = Instant::now();
          for _ in 0..rep {
            let found_li = gin
              .search_handle_li(&mut store, &query, TimeoutBudget::empty())
              .await?;
            for handle in &found_li {
              black_box(handle);
            }
          }
          elided_best =
            elided_best.min(start.elapsed().as_nanos() as f64 / (rep * cand_cnt) as f64);

          let start = Instant::now();
          for _ in 0..rep {
            let found_li = gin
              .search_handle_li(&mut store, &query, TimeoutBudget::empty())
              .await?;
            for handle in &found_li {
              let Some(idx) = handle_idx(handle) else {
                continue;
              };
              if let Some(text) = text_li.get(idx) {
                let vector = parse_or_tokenize_vector(text, cfg);
                black_box(query.matches(&vector));
              }
            }
          }
          expr_best = expr_best.min(start.elapsed().as_nanos() as f64 / (rep * cand_cnt) as f64);

          let start = Instant::now();
          for _ in 0..rep {
            let found_li = gin
              .search_handle_li(&mut store, &query, TimeoutBudget::empty())
              .await?;
            for handle in &found_li {
              let Some(idx) = handle_idx(handle) else {
                continue;
              };
              if let Some(vector) = stored_li.get(idx) {
                black_box(query.matches(vector));
              }
            }
          }
          stored_best =
            stored_best.min(start.elapsed().as_nanos() as f64 / (rep * cand_cnt) as f64);
        }
        Ok::<_, FtsError>((elided_best, expr_best, stored_best))
      })
      .map_err(input_err)?;

    let exact = stored_li.iter().enumerate().all(|(idx, vector)| {
      let expected = query.matches(vector);
      let in_index = cand_li.contains(&idx);
      in_index == expected
    });
    report.check(
      match cfg {
        TsConfig::Simple => "gin_expr_elision_exact_simple",
        _ => "gin_expr_elision_exact_auto",
      },
      exact,
      format!("{tag} candidate set matches expression vector"),
    );
    let expr_ratio = expr_path_ns / elided_ns.max(1.0);
    let stored_ratio = stored_path_ns / elided_ns.max(1.0);
    report.check(
      match cfg {
        TsConfig::Simple => "gin_expr_elision_faster_simple",
        _ => "gin_expr_elision_faster_auto",
      },
      elided_ns < expr_path_ns,
      format!(
        "{tag} elided {elided_ns:.1} ns < expression path {expr_path_ns:.1} ns ({expr_ratio:.2}x)"
      ),
    );
    report.check(
      match cfg {
        TsConfig::Simple => "gin_expr_elision_stored_parity_simple",
        _ => "gin_expr_elision_stored_parity_auto",
      },
      elided_ns < stored_path_ns,
      format!(
        "{tag} elided {elided_ns:.1} ns < stored path {stored_path_ns:.1} ns ({stored_ratio:.2}x)"
      ),
    );

    let (expr_metric, stored_metric, elided_metric, variant, note) = match cfg {
      TsConfig::Simple => (
        "gin_expr_residual_simple",
        "gin_stored_residual_simple",
        "gin_expr_elided_simple",
        "gin_expr_residual_elided_simple",
        "simple mcut+lexf 192-doc expression GIN end-to-end",
      ),
      _ => (
        "gin_expr_residual_auto",
        "gin_stored_residual_auto",
        "gin_expr_elided_auto",
        "gin_expr_residual_elided_auto",
        "auto multilingual mcut+lexf 192-doc expression GIN end-to-end",
      ),
    };
    report.push(DIM, expr_metric, expr_path_ns, "ns/candidate", note);
    report.push(
      DIM,
      stored_metric,
      stored_path_ns,
      "ns/candidate",
      "GIN lookup + stored tsvector residual recheck",
    );
    report.push(
      DIM,
      elided_metric,
      elided_ns,
      "ns/candidate",
      "GIN lookup only, residual elided",
    );
    report.push_ablation(AblationSpec {
      dimension: DIM,
      variant,
      metric: "ns/candidate",
      value: elided_ns,
      unit: "ns/candidate",
      baseline: expr_path_ns,
      note,
    });
  }
  Ok(())
}
