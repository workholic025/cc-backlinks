import csv
import json
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
import duckdb

BASE_DIR = Path("D:/cc-backlinks")
RAW_DIR = BASE_DIR / "raw"
DB_DIR = BASE_DIR / "db"
BUCKET_DIR = DB_DIR / "buckets"
STAGING_DIR = DB_DIR / "buckets_building"
META_FILE = DB_DIR / "meta.json"
TMP_DIR = BASE_DIR / "tmp"
RESULTS_DIR = BASE_DIR / "results"

TMP_DIR.mkdir(parents=True, exist_ok=True)
RESULTS_DIR.mkdir(parents=True, exist_ok=True)

edges_in = RAW_DIR / "edges.txt.gz"
vertices_in = DB_DIR / "vertices.parquet"

if not edges_in.exists() or edges_in.stat().st_size < 7_000_000_000:
    raise RuntimeError(f"Full edges.txt.gz missing or incomplete: {edges_in}")
if not vertices_in.exists() or vertices_in.stat().st_size < 1_000_000:
    raise RuntimeError(f"vertices.parquet missing or incomplete: {vertices_in}")

# Junya temp spill files kadhun taka
for f in TMP_DIR.glob("duckdb_temp_*"):
    try:
        f.unlink()
    except OSError:
        pass

if STAGING_DIR.exists():
    shutil.rmtree(STAGING_DIR)
STAGING_DIR.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()
con.execute("SET memory_limit = '5GB';")
con.execute(f"SET temp_directory = '{TMP_DIR.as_posix()}';")
con.execute("SET preserve_insertion_order = false;")
con.execute("SET enable_progress_bar = true;")

t0 = time.time()
print("[1/3] Splitting full ~1.7B edges into 64 Parquet buckets (no global sort)...")
con.execute(f"""
    COPY (
        SELECT
            to_id,
            from_id,
            (to_id % 64)::INTEGER AS b
        FROM read_csv(
            '{edges_in.as_posix()}',
            delim=E'\\t',
            header=false,
            quote='',
            escape='',
            columns={{'from_id': 'BIGINT', 'to_id': 'BIGINT'}}
        )
        WHERE to_id >= 0 AND from_id >= 0
    ) TO '{STAGING_DIR.as_posix()}' (
        FORMAT PARQUET,
        COMPRESSION ZSTD,
        PARTITION_BY (b)
    );
""")
print(f"Buckets written in {(time.time() - t0) / 60:.1f} min")

print("[2/3] Counting rows from Parquet metadata...")
v_count = con.execute(f"SELECT COUNT(*) FROM '{vertices_in.as_posix()}'").fetchone()[0]
e_count = 0
for i in range(64):
    b_path = STAGING_DIR / f"b={i}"
    if b_path.exists():
        e_count += con.execute(
            f"SELECT COUNT(*) FROM '{b_path.as_posix()}/*.parquet'"
        ).fetchone()[0]

if e_count < 1_000_000_000:
    raise RuntimeError(f"Bucket edge count looks too small ({e_count:,}). Staging kept at {STAGING_DIR}")

# Swap staging -> live buckets
if BUCKET_DIR.exists():
    try:
        shutil.rmtree(BUCKET_DIR)
    except PermissionError as exc:
        raise RuntimeError(
            "Stop uvicorn (Ctrl+C) temporarily and move buckets_building -> buckets manually."
        ) from exc
STAGING_DIR.rename(BUCKET_DIR)

meta = {
    "mode": "buckets",
    "num_buckets": 64,
    "total_domains": int(v_count),
    "total_edges": int(e_count),
    "dataset": "cc-main-2026-sep-oct-nov",
    "built_at": datetime.now(timezone.utc).isoformat(),
}
META_FILE.write_text(json.dumps(meta, indent=2), encoding="utf-8")

# Quick check for rankorra.com from its single bucket
print("[3/3] Quick check for rankorra.com from its single bucket...")
row = con.execute(
    f"SELECT id, COALESCE(num_hosts, 0) FROM '{vertices_in.as_posix()}' WHERE rev_domain = 'com.rankorra' LIMIT 1"
).fetchone()

if row:
    tid = int(row[0])
    bucket = tid % 64
    t1 = time.time()
    rows = con.execute(f"""
        WITH f AS (
            SELECT DISTINCT from_id
            FROM '{BUCKET_DIR.as_posix()}/b={bucket}/*.parquet'
            WHERE to_id = {tid} AND from_id != {tid}
        )
        SELECT v.rev_domain, COALESCE(v.num_hosts, 0) AS num_hosts
        FROM f
        JOIN '{vertices_in.as_posix()}' v ON v.id = f.from_id
        ORDER BY num_hosts DESC, v.rev_domain ASC
    """).fetchall()

    out_csv = RESULTS_DIR / "rankorra_com_full.csv"
    with open(out_csv, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["referring_domain", "url", "num_hosts"])
        for r, h in rows:
            if r:
                d = ".".join(r.split(".")[::-1])
                w.writerow([d, f"https://{d}", int(h)])

    print(f"rankorra.com checked in {time.time() - t1:.2f}s -> {len(rows):,} referring domains")
    if rows:
        print(f"Saved -> {out_csv}")
else:
    print("rankorra.com not found in vertices.parquet")

con.close()
print("\n=== FULL 64-BUCKET ENGINE READY ===")
print(f"Domains : {v_count:,}")
print(f"Edges   : {e_count:,}")