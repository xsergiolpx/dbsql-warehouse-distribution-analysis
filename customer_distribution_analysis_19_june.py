# Databricks notebook source
# =============================================================================
# SQL Warehouse Distribution, Top-Offenders & Table-Optimization Analysis
#   (companion to customer_queue_analysis.py — deeper, distribution-focused)
# =============================================================================
# WHY THIS EXISTS
#   The first analysis reported AVERAGES. Averages hide the truth: an average
#   queue of ~30 s can mean "everyone waits 30 s" OR "almost nobody waits and a
#   small tail waits 20 minutes." This script returns the full DISTRIBUTION
#   (percentiles 1, 5, 10, … 95, 100) so we can separate the harmless many from the
#   heavily-blocked few, identify the users/queries that consume the most capacity,
#   and flag tables whose layout (clustering/partitioning) is forcing oversized scans.
#
# WHAT THIS DOES  (all read-only; per-query it writes one CSV, then a .zip)
#   01  queue-time distribution + threshold counts + tail "lost hours"  (per warehouse)
#   02  percentiles 1,5,10,…,95,100 for queue / exec / total / scan     (per warehouse)
#   03  queue-time band breakdown (none / <5s / 5-30s / … / >15min)     (per warehouse)
#   04  TOP OFFENDERS: per user × warehouse — capacity consumed, scans, percentiles
#   04b TOP WAITERS: top-100 users by queue time lost, with the percentile dist. of their waits
#   05  table-optimization SIGNALS from query history (pruning %, spill, scan-amp)
#   06  most-read tables (from lineage) — the hot tables to inspect
#   07  heaviest individual queries (top scans) with a short SQL preview
#   08  TABLE DETAIL on the hottest tables — managed/external, Liquid Clustering,
#       Z-ORDER (from history), partitioning, file sizes → "optimized vs not"
#
# HOW TO RUN
#   Open as a notebook (Workspace > Import > File) or paste into a Python notebook,
#   attach to Serverless, Run All. CSVs + a .zip are written next to the notebook.
#
# REQUIREMENTS  (account/workspace admin can grant)
#   SELECT on: system.query.history, system.access.table_lineage
#   NO DIRECT system ACCESS? Set QUERY_HISTORY / TABLE_LINEAGE (in CONFIG) to views you can
#   read. If those views expose struct columns (e.g. `compute`) as JSON STRINGS, the script
#   auto-detects the failure and retries with get_json_object() — nothing to change by hand.
#   For step 08: the running identity needs access to DESCRIBE DETAIL the tables
#   (SELECT on them is enough).
#   ACCESS-AWARE: every step is wrapped. Missing grants/permissions produce WARNINGS
#   (printed live, a preflight check up-front, and saved to 00_warnings.csv) and partial
#   output — the run never crashes. The manifest shows NO_ACCESS / PARTIAL per step.
#
# PRIVACY NOTE — read before sharing externally
#   Unlike the first script, this one exports USER IDENTIFIERS (executed_by) and
#   TRUNCATED SQL TEXT (first 200 chars, step 07) — both are required to name the
#   top offenders and locate unoptimized tables. Review the outputs before sending.
# =============================================================================

# COMMAND ----------

# ============================ CONFIG ========================================
OUTPUT_DIR    = "wh_distribution_analysis_outputs"
# Analyze all queries starting from this date (inclusive), instead of a rolling window.
START_DATE    = "2026-06-19"   # queries with start_time/event_time >= this date are included
# Restrict to one workspace; leave "" for all workspaces this identity can see.
WORKSPACE_ID  = ""
# Source tables. If you CANNOT read the `system` catalog directly, point these at views you
# can read (e.g. a view your admin exposes over system.query.history / table_lineage). If such
# a view re-types struct columns (like `compute`) to JSON STRINGS, the script automatically
# falls back to get_json_object() — no further change needed (see run_query() below).
QUERY_HISTORY = "system.query.history"
TABLE_LINEAGE = "system.access.table_lineage"
# Step 08 runs DESCRIBE DETAIL on the N most-read tables found in step 06.
TOP_TABLES_TO_DESCRIBE = 40
# A query scanning more than this is treated as a "heavy" scan in the signals.
HEAVY_SCAN_GB = 10
# ===========================================================================

import os, zipfile
from datetime import datetime, timezone

try:
    spark
except NameError:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()

os.makedirs(OUTPUT_DIR, exist_ok=True)
RUN_TS = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
SINCE  = f"TIMESTAMP '{START_DATE}'"   # inclusive lower bound; replaces the old rolling window
WS     = f"AND workspace_id = '{WORKSPACE_ID}'"   if WORKSPACE_ID else ""   # query.history / lineage
WS_H   = f"AND h.workspace_id = '{WORKSPACE_ID}'" if WORKSPACE_ID else ""   # aliased query.history
# reporting percentiles: 1, 5, 10, 15, ... 95, 100
PCTS = [1] + list(range(5, 100, 5)) + [100]
PCT  = ", ".join(f"{p/100:.2f}" for p in PCTS)   # probabilities for approx_percentile()
PLBL = ", ".join(str(p) for p in PCTS)           # matching percentile labels (array index -> label)

# COMMAND ----------

# ----- access-aware warnings: missing grants WARN (not crash) ----------------
WARNINGS = []
_PERM_MARKERS = ("permission_denied", "insufficient_permission", "does not have", "do not have",
                 "access denied", "not authorized", "requires", "privilege", "no permissions",
                 "is not enabled", "table_or_view_not_found", "schema_not_found", "cannot resolve",
                 "unauthorized", "forbidden", "not granted")
def _is_perm(msg):
    m = (msg or "").lower()
    return any(k in m for k in _PERM_MARKERS)
def warn(context, err):
    msg = str(err).splitlines()[0][:300]
    kind = "PERMISSION/ACCESS" if _is_perm(msg) else "ERROR"
    WARNINGS.append((context, kind, msg))
    print(f"[WARN] {context}: {kind} — {msg}")
    return kind

# ----- struct vs JSON-string handling -----------------------------------------
#   `compute` is a STRUCT in system.query.history (compute.warehouse_id). A view that re-types
#   it to a JSON STRING needs get_json_object() instead. run_query() runs the struct form first
#   and, on any failure, retries the get_json_object form — so the same script works against
#   the system table OR a string-typed view, with no manual edits.
_STRUCT = {"__HWH__": "h.compute.warehouse_id", "__WH__": "compute.warehouse_id"}
_JSON   = {"__HWH__": "get_json_object(h.compute, '$.warehouse_id')",
           "__WH__": "get_json_object(compute, '$.warehouse_id')"}
def _render(sql, m):
    for _k, _v in m.items(): sql = sql.replace(_k, _v)
    return sql
def run_query(sql):
    try:
        return spark.sql(_render(sql, _STRUCT)).toPandas()
    except Exception:
        # view likely exposes the struct column as a JSON string -> extract with get_json_object
        return spark.sql(_render(sql, _JSON)).toPandas()

# ----- preflight: tell the runner up-front what they can / cannot read -------
for _tbl, _grant in [
    (QUERY_HISTORY, "grant SELECT on it (or on system.query.history + enable the `query` schema)"),
    (TABLE_LINEAGE, "grant SELECT on it (or on system.access.table_lineage + enable the `access` schema)"),
]:
    try:
        spark.sql(f"SELECT 1 FROM {_tbl} LIMIT 1").collect()
        print(f"[ok]   preflight: {_tbl} readable")
    except Exception as _e:
        warn(f"preflight {_tbl}", _e)
        print(f"        -> to fix: {_grant}")

# COMMAND ----------

# ----- build the percentile-distribution query (1,5,…,100) for several metrics -
#   queue is measured over ALL queries (incl. the zeros) so the distribution
#   shows what fraction queue at all; exec/total/scan over FINISHED queries.
_PCTL_METRICS = [
    ("queue_s", "waiting_at_capacity_duration_ms/1000.0", ""),
    ("exec_s",  "execution_duration_ms/1000.0",          "AND execution_status='FINISHED'"),
    ("total_s", "total_duration_ms/1000.0",              "AND execution_status='FINISHED'"),
    ("scan_gb", "read_bytes/1e9",                         "AND execution_status='FINISHED'"),
]
_pctl_blocks = [f"""
  SELECT warehouse_id, '{name}' AS metric, array({PLBL})[pos] AS pctile, ROUND(v,3) AS value
  FROM (SELECT __WH__ AS warehouse_id,
               approx_percentile({expr}, array({PCT})) AS a
        FROM {QUERY_HISTORY}
        WHERE start_time >= {SINCE}
          AND __WH__ IS NOT NULL {cond} {WS}
        GROUP BY 1)
  LATERAL VIEW posexplode(a) t AS pos, v""" for (name, expr, cond) in _PCTL_METRICS]
PCTL_FULL_SQL = " UNION ALL ".join(_pctl_blocks) + "\n  ORDER BY warehouse_id, metric, pctile"

# COMMAND ----------

# ============================== QUERIES =====================================
QUERIES = {

# 01 — distribution summary + "% heavily impacted" + tail lost-hours -----------
"01_queue_distribution_summary": f"""
  SELECT __WH__ AS warehouse_id,
         COUNT(*)                                          AS total_queries,
         COUNT_IF(waiting_at_capacity_duration_ms>0)       AS queued,
         ROUND(100.0*COUNT_IF(waiting_at_capacity_duration_ms>0)/COUNT(*),2) AS queued_pct,
         ROUND(AVG(waiting_at_capacity_duration_ms)/1000,2)                  AS avg_queue_s,
         ROUND(percentile_approx(waiting_at_capacity_duration_ms,0.50)/1000,2)  AS p50_queue_s,
         ROUND(percentile_approx(waiting_at_capacity_duration_ms,0.90)/1000,2)  AS p90_queue_s,
         ROUND(percentile_approx(waiting_at_capacity_duration_ms,0.95)/1000,2)  AS p95_queue_s,
         ROUND(percentile_approx(waiting_at_capacity_duration_ms,0.99)/1000,2)  AS p99_queue_s,
         ROUND(percentile_approx(waiting_at_capacity_duration_ms,0.999)/1000,2) AS p999_queue_s,
         ROUND(MAX(waiting_at_capacity_duration_ms)/1000,2)                  AS max_queue_s,
         COUNT_IF(waiting_at_capacity_duration_ms>5000)    AS n_over_5s,
         COUNT_IF(waiting_at_capacity_duration_ms>30000)   AS n_over_30s,
         COUNT_IF(waiting_at_capacity_duration_ms>60000)   AS n_over_60s,
         COUNT_IF(waiting_at_capacity_duration_ms>300000)  AS n_over_5min,
         ROUND(100.0*COUNT_IF(waiting_at_capacity_duration_ms>30000)/COUNT(*),2) AS pct_over_30s,
         ROUND(SUM(CASE WHEN waiting_at_capacity_duration_ms>30000  THEN waiting_at_capacity_duration_ms END)/3.6e6,1) AS lost_hours_tail_over_30s,
         ROUND(SUM(CASE WHEN waiting_at_capacity_duration_ms>300000 THEN waiting_at_capacity_duration_ms END)/3.6e6,1) AS lost_hours_tail_over_5min
  FROM {QUERY_HISTORY}
  WHERE start_time >= {SINCE} AND __WH__ IS NOT NULL {WS}
  GROUP BY 1 ORDER BY queued DESC
""",

# 02 — distribution (p1,5,10,..,95,100) long format; chart any metric ----------
"02_percentiles_distribution": PCTL_FULL_SQL,

# 03 — queue-time bands: separate the harmless many from the blocked few --------
"03_queue_time_bands": f"""
  SELECT __WH__ AS warehouse_id,
         CASE WHEN waiting_at_capacity_duration_ms=0       THEN '0_no_wait'
              WHEN waiting_at_capacity_duration_ms<5000    THEN '1_under_5s'
              WHEN waiting_at_capacity_duration_ms<30000   THEN '2_5_to_30s'
              WHEN waiting_at_capacity_duration_ms<60000   THEN '3_30_to_60s'
              WHEN waiting_at_capacity_duration_ms<300000  THEN '4_1_to_5min'
              WHEN waiting_at_capacity_duration_ms<900000  THEN '5_5_to_15min'
              ELSE '6_over_15min' END                       AS queue_band,
         COUNT(*)                                           AS queries,
         ROUND(100.0*COUNT(*)/SUM(COUNT(*)) OVER (PARTITION BY __WH__),1) AS pct_of_queries,
         ROUND(SUM(waiting_at_capacity_duration_ms)/3.6e6,2) AS queue_hours,
         ROUND(100.0*SUM(waiting_at_capacity_duration_ms)/
               NULLIF(SUM(SUM(waiting_at_capacity_duration_ms)) OVER (PARTITION BY __WH__),0),1) AS pct_of_queue_hours
  FROM {QUERY_HISTORY}
  WHERE start_time >= {SINCE} AND __WH__ IS NOT NULL {WS}
  GROUP BY 1,2 ORDER BY warehouse_id, queue_band
""",

# 04 — TOP OFFENDERS: who consumes the warehouse (and thus blocks others) -------
#   pct_of_wh_task = share of the warehouse's total task-time this user consumed.
#   percentiles describe whether their queries are heavy (without judging correctness).
"04_top_offenders_by_user": f"""
  WITH wh AS (
    SELECT __WH__ AS wid, SUM(total_task_duration_ms) AS wh_task_ms,
           SUM(read_bytes) AS wh_bytes
    FROM {QUERY_HISTORY}
    WHERE start_time >= {SINCE} AND __WH__ IS NOT NULL {WS}
    GROUP BY 1)
  SELECT __HWH__ AS warehouse_id,
         h.executed_by           AS user,
         COUNT(*)                                           AS n_queries,
         ROUND(SUM(h.total_task_duration_ms)/3.6e6,1)       AS task_hours,
         ROUND(100.0*SUM(h.total_task_duration_ms)/MAX(wh.wh_task_ms),1)  AS pct_of_wh_task,
         ROUND(100.0*SUM(h.read_bytes)/MAX(wh.wh_bytes),1)  AS pct_of_wh_scan,
         ROUND(SUM(h.read_bytes)/1e12,2)                    AS scan_tb,
         ROUND(AVG(h.read_bytes)/1e9,2)                     AS avg_scan_gb,
         ROUND(percentile_approx(h.read_bytes,0.50)/1e9,2)  AS p50_scan_gb,
         ROUND(percentile_approx(h.read_bytes,0.95)/1e9,2)  AS p95_scan_gb,
         ROUND(percentile_approx(h.execution_duration_ms,0.50)/1000,1) AS p50_exec_s,
         ROUND(percentile_approx(h.execution_duration_ms,0.95)/1000,1) AS p95_exec_s,
         ROUND(percentile_approx(h.total_task_duration_ms,0.95)/1000,1) AS p95_task_s,
         COUNT_IF(h.waiting_at_capacity_duration_ms>0)      AS times_they_queued
  FROM {QUERY_HISTORY} h JOIN wh ON __HWH__ = wh.wid
  WHERE h.start_time >= {SINCE} AND __HWH__ IS NOT NULL {WS_H}
  GROUP BY 1,2 HAVING n_queries >= 20
  ORDER BY warehouse_id, task_hours DESC
""",

# 04b — TOP WAITERS: users who LOSE the most time to queueing (their own queries) -
#   The "victims" of contention (vs 04 = the consumers). Ranked by total time the user
#   spent waiting in queue; for each, the percentile distribution of their queued-query
#   waits, plus total and average. Percentiles are over their QUEUED queries (wait > 0).
"04b_top_waiting_users": f"""
  WITH u AS (
    SELECT executed_by AS user,
           SUM(waiting_at_capacity_duration_ms)                                   AS total_ms,
           COUNT_IF(waiting_at_capacity_duration_ms>0)                            AS queued_queries,
           COUNT(*)                                                               AS total_queries,
           AVG(CASE WHEN waiting_at_capacity_duration_ms>0
                    THEN waiting_at_capacity_duration_ms END)                      AS avg_q_ms,
           approx_percentile(CASE WHEN waiting_at_capacity_duration_ms>0
                    THEN waiting_at_capacity_duration_ms END, array({PCT}))        AS arr
    FROM {QUERY_HISTORY}
    WHERE start_time >= {SINCE} AND __WH__ IS NOT NULL {WS}
    GROUP BY executed_by),
  top AS (SELECT * FROM u WHERE total_ms > 0 ORDER BY total_ms DESC LIMIT 100)
  SELECT user,
         ROUND(total_ms/3.6e6,2)   AS total_queue_hours,
         ROUND(avg_q_ms/1000,2)    AS avg_queue_s_when_queued,
         queued_queries, total_queries,
         array({PLBL})[pos]        AS pctile,
         ROUND(v/1000,3)           AS queue_wait_s
  FROM top LATERAL VIEW posexplode(arr) t AS pos, v
  ORDER BY total_queue_hours DESC, user, pctile
""",

# 05 — table-optimization SIGNALS from query history (no table names needed) ----
#   low pruned% + big scans + spill + high scan-amplification ⇒ unoptimized layout.
"05_table_optimization_signals": f"""
  SELECT __WH__ AS warehouse_id,
         COUNT_IF(execution_status='FINISHED' AND (read_files+pruned_files)>0) AS scan_queries,
         ROUND(AVG(CASE WHEN (read_files+pruned_files)>0
                        THEN 100.0*pruned_files/(read_files+pruned_files) END),1) AS avg_files_pruned_pct,
         ROUND(percentile_approx(CASE WHEN (read_files+pruned_files)>0
                        THEN 100.0*pruned_files/(read_files+pruned_files) END,0.5),1) AS p50_files_pruned_pct,
         ROUND(AVG(read_io_cache_percent),1)                AS avg_cache_hit_pct,
         COUNT_IF(read_bytes>{HEAVY_SCAN_GB}e9
                  AND (read_files+pruned_files)>0
                  AND pruned_files < 0.3*(read_files+pruned_files)) AS heavy_lowprune_queries,
         ROUND(SUM(CASE WHEN read_bytes>{HEAVY_SCAN_GB}e9
                  AND (read_files+pruned_files)>0
                  AND pruned_files < 0.3*(read_files+pruned_files)
                  THEN read_bytes END)/1e12,2)              AS heavy_lowprune_scan_tb,
         COUNT_IF(spilled_local_bytes>0)                    AS spill_queries,
         ROUND(SUM(spilled_local_bytes)/1e9,1)             AS spill_gb,
         ROUND(percentile_approx(CASE WHEN produced_rows>0
                  THEN read_bytes/produced_rows END,0.95)/1e6,1) AS p95_scan_mb_per_output_row
  FROM {QUERY_HISTORY}
  WHERE start_time >= {SINCE} AND __WH__ IS NOT NULL {WS}
  GROUP BY 1 ORDER BY heavy_lowprune_scan_tb DESC NULLS LAST
""",

# 06 — most-read tables (from lineage) → the hot tables to inspect in step 08 ---
"06_most_read_tables": f"""
  SELECT source_table_full_name              AS table_name,
         COUNT(*)                            AS read_events,
         COUNT(DISTINCT created_by)          AS distinct_users,
         COUNT(DISTINCT date(event_time))    AS active_days
  FROM {TABLE_LINEAGE}
  WHERE event_time >= {SINCE} AND source_table_full_name IS NOT NULL {WS}
  GROUP BY 1 ORDER BY read_events DESC LIMIT 200
""",

# 07 — heaviest individual queries (top scans) with a short SQL preview ---------
"07_heaviest_queries": f"""
  SELECT statement_id,
         __WH__                AS warehouse_id,
         executed_by                         AS user,
         ROUND(read_bytes/1e9,1)             AS scan_gb,
         read_files, pruned_files,
         CASE WHEN (read_files+pruned_files)>0
              THEN ROUND(100.0*pruned_files/(read_files+pruned_files),0) END AS files_pruned_pct,
         ROUND(execution_duration_ms/1000,1) AS exec_s,
         ROUND(waiting_at_capacity_duration_ms/1000,1) AS queue_s,
         ROUND(spilled_local_bytes/1e9,2)    AS spill_gb,
         statement_type,
         LEFT(statement_text,200)            AS sql_preview
  FROM {QUERY_HISTORY}
  WHERE start_time >= {SINCE} AND __WH__ IS NOT NULL
    AND execution_status='FINISHED' {WS}
  ORDER BY read_bytes DESC LIMIT 100
""",
}

# COMMAND ----------

# ============================== RUN & SAVE ==================================
import pandas as pd

summary, written = [], []
for name, sql in QUERIES.items():
    fpath = os.path.join(OUTPUT_DIR, f"{name}.csv")
    try:
        pdf = run_query(sql)
        pdf.to_csv(fpath, index=False)
        written.append(fpath); summary.append((name, "ok", len(pdf), ""))
        print(f"[ok]   {name:34s} {len(pdf):>7} rows")
    except Exception as e:
        kind = warn(name, e)
        summary.append((name, "NO_ACCESS" if kind.startswith("PERMISSION") else "FAILED",
                        0, str(e).splitlines()[0][:300]))

# COMMAND ----------

# 08 — TABLE DETAIL: is each hot table optimized, and how is it stored? ---------
#   Per hot table, captures:
#     - storage type:  managed vs external      (information_schema.table_type)
#     - Liquid Clustering columns               (DESCRIBE DETAIL.clusteringColumns — persistent)
#     - Z-ORDER columns + last run + staleness  (DESCRIBE HISTORY → OPTIMIZE.zOrderBy)
#     - partitioning, size, file count, avg file size
#   IMPORTANT: DESCRIBE DETAIL does NOT expose Z-ORDER (only Liquid Clustering). Z-ORDER is a
#   one-off data operation, so we read it from table HISTORY — which by default retains only
#   ~30 days (delta.logRetentionDuration). So a blank z-order can mean "never z-ordered" OR
#   "z-ordered longer ago than history keeps". zorder_stale=True ⇒ data was written AFTER the
#   last z-order, so the newer data isn't sorted (z-order is not incremental).
import json
detail_rows = []
top_tables_csv = os.path.join(OUTPUT_DIR, "06_most_read_tables.csv")
if os.path.exists(top_tables_csv):
    try:
        tables = pd.read_csv(top_tables_csv)["table_name"].dropna().head(TOP_TABLES_TO_DESCRIBE).tolist()
    except Exception as e:
        warn("08 read most-read-tables csv", e); tables = []
    WRITE_OPS = ["WRITE","MERGE","DELETE","UPDATE","STREAMING UPDATE",
                 "CREATE TABLE AS SELECT","REPLACE TABLE AS SELECT","CREATE OR REPLACE TABLE AS SELECT"]
    no_access_tables = []
    for t in tables:
        q = ".".join(f"`{p}`" for p in str(t).split("."))   # quote each name part
        row = {"table_name": t}
        # --- storage type: managed vs external ---
        parts = str(t).split(".")
        if len(parts) >= 3:
            cat, sch, tbl = parts[0], parts[1], ".".join(parts[2:])
            try:
                r = spark.sql(f"SELECT table_type FROM `{cat}`.information_schema.tables "
                              f"WHERE table_schema='{sch}' AND table_name='{tbl}' LIMIT 1").collect()
                row["table_type"] = r[0]["table_type"] if r else None     # MANAGED / EXTERNAL / VIEW
            except Exception:
                row["table_type"] = None
        # --- layout: size / files / partition / liquid clustering ---
        try:
            d = spark.sql(f"DESCRIBE DETAIL {q}").toPandas().iloc[0]
            size_b = float(d.get("sizeInBytes") or 0); nfiles = int(d.get("numFiles") or 0)
            _cc = d.get("clusteringColumns"); _pc = d.get("partitionColumns")
            clustering = list(_cc) if _cc is not None and not isinstance(_cc, float) else []
            partition  = list(_pc) if _pc is not None and not isinstance(_pc, float) else []
            avg_file_mb = round(size_b/nfiles/1e6, 1) if nfiles else None
            row.update({"format": d.get("format"),
                        "size_gb": round(size_b/1e9, 2), "num_files": nfiles, "avg_file_mb": avg_file_mb,
                        "partition_columns": ",".join(partition),
                        "liquid_clustering_columns": ",".join(clustering),
                        "is_liquid_clustered": bool(clustering), "is_partitioned": bool(partition)})
        except Exception as e:
            m = str(e).splitlines()[0][:160]
            row["format"] = "ERROR"; row["error"] = m
            if _is_perm(m): no_access_tables.append(t)
            detail_rows.append(row); continue
        # --- z-order: from table history (caveat: ~30-day history retention) ---
        zcols, zlast, zstale = "", None, None
        try:
            h = spark.sql(f"DESCRIBE HISTORY {q}").select(
                    "timestamp","operation","operationParameters").toPandas()
            opt = h[h["operation"] == "OPTIMIZE"].copy()
            opt["z"] = opt["operationParameters"].apply(
                lambda p: p.get("zOrderBy") if isinstance(p, dict) else None)
            opt = opt[opt["z"].notna() & ~opt["z"].isin(["[]", ""])]
            if len(opt):
                last = opt.sort_values("timestamp").iloc[-1]
                try: zcols = ",".join(json.loads(last["z"]))
                except Exception: zcols = str(last["z"])
                zlast = str(last["timestamp"])
                w = h[h["operation"].isin(WRITE_OPS)]
                if len(w): zstale = bool(w["timestamp"].max() > last["timestamp"])
        except Exception:
            pass
        row.update({"zorder_columns": zcols, "zorder_last_run": zlast, "zorder_stale": zstale})
        # --- verdict: has effective data-skipping? ---
        has_skipping = row.get("is_liquid_clustered") or row.get("is_partitioned") or bool(zcols and not zstale)
        sz = row.get("size_gb") or 0; af = row.get("avg_file_mb")
        row["likely_unoptimized"] = bool(sz > 50 and not has_skipping) \
                                    or bool(af is not None and af < 32 and row.get("num_files", 0) > 1000)
        detail_rows.append(row)
    if no_access_tables:
        ex = ", ".join(map(str, no_access_tables[:3]))
        WARNINGS.append(("08 table detail", "PERMISSION/ACCESS",
                         f"{len(no_access_tables)}/{len(tables)} hot tables not readable (e.g. {ex})"))
        print(f"[WARN] 08 table detail: {len(no_access_tables)}/{len(tables)} tables not accessible "
              f"(e.g. {ex}) — GRANT SELECT on them or run as an owner.")
    fpath = os.path.join(OUTPUT_DIR, "08_table_optimization_detail.csv")
    pd.DataFrame(detail_rows).to_csv(fpath, index=False)
    written.append(fpath)
    st = "PARTIAL" if no_access_tables else "ok"
    summary.append(("08_table_optimization_detail", st, len(detail_rows),
                    f"{len(no_access_tables)} tables no-access" if no_access_tables else ""))
    print(f"[ok]   {'08_table_optimization_detail':34s} {len(detail_rows):>7} rows"
          + (f"  ({len(no_access_tables)} no-access)" if no_access_tables else ""))
else:
    summary.append(("08_table_optimization_detail", "SKIPPED", 0, "step 06 (lineage) unavailable"))
    print("[skip] 08_table_optimization_detail (step 06 lineage unavailable)")

# COMMAND ----------

# ----- warnings / access-issues summary --------------------------------------
wpath = os.path.join(OUTPUT_DIR, "00_warnings.csv")
pd.DataFrame(WARNINGS, columns=["context", "kind", "message"]).to_csv(wpath, index=False)
written.append(wpath)
if WARNINGS:
    print("\n==== WARNINGS / ACCESS ISSUES (also saved to 00_warnings.csv) ====")
    for ctx, kind, msg in WARNINGS:
        print(f"  - [{kind}] {ctx}: {msg}")
    print("  Outputs may be partial where access was missing — have an admin grant it and re-run.")
else:
    print("\nAll sources were readable — no access warnings.")

# ----- manifest + zip --------------------------------------------------------
manifest = os.path.join(OUTPUT_DIR, "00_run_manifest.csv")
pd.DataFrame([[n,s,r,note,START_DATE,WORKSPACE_ID,RUN_TS] for (n,s,r,note) in summary],
             columns=["query","status","rows","note","start_date","workspace_id","run_utc"]
            ).to_csv(manifest, index=False)
written.append(manifest)

zip_path = os.path.join(OUTPUT_DIR, f"wh_distribution_analysis_{RUN_TS}.zip")
with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
    for f in written:
        z.write(f, os.path.basename(f))
print(f"\nDONE → {zip_path}\nDownload it and send it back.")
