import gzip
import math
import time
from pathlib import Path
import duckdb

RAW_RANKS = Path("D:/cc-backlinks/raw/domain-ranks.txt.gz")
OUT_RANKS = Path("D:/cc-backlinks/db/ranks.parquet")
TMP_DIR = Path("D:/cc-backlinks/tmp")

if not RAW_RANKS.exists():
    raise FileNotFoundError(f"Missing {RAW_RANKS}. Download domain-ranks.txt.gz there first.")

with gzip.open(RAW_RANKS, "rt", encoding="utf-8", errors="replace") as f:
    sample = [f.readline().strip() for _ in range(4)]

print("Sample lines:")
for line in sample:
    print(" ", line)

header_line = sample[0].lstrip("#").strip()
cols = [c.strip().lower() for c in header_line.split("\t")]
if len(cols) < 4 or not any("rev" in c or "host" in c for c in cols):
    raise RuntimeError(
        f"Unexpected header format: {cols}. Paste the printed sample lines to adjust column mapping."
    )

con = duckdb.connect()
con.execute("SET memory_limit = '5GB';")
con.execute(f"SET temp_directory = '{TMP_DIR.as_posix()}';")
con.execute("SET enable_progress_bar = true;")

def find_col(patterns):
    for p in patterns:
        for c in cols:
            if p in c:
                return c
    return None

c_host = find_col(["host_rev", "rev_domain", "host"])
c_pr_pos = find_col(["pr_pos", "pagerank_pos"])
c_pr_val = find_col(["pr_val", "pagerank_val"])
c_hc_pos = find_col(["hc_pos", "harmonicc_pos", "harmonic_pos"])

if not c_host or not c_pr_pos:
    raise RuntimeError(f"Could not detect host/pr_pos columns in: {cols}")

t0 = time.time()
col_sql = ", ".join(f"'{c}': 'VARCHAR'" for c in cols)
print(f"Detected -> host={c_host}, pr_pos={c_pr_pos}, hc_pos={c_hc_pos}")

con.execute(f"""
    CREATE TEMP TABLE raw_r AS
    SELECT
        {c_host} AS rev_domain,
        TRY_CAST({c_pr_pos} AS BIGINT) AS pr_pos,
        {"TRY_CAST(" + c_hc_pos + " AS BIGINT)" if c_hc_pos else "NULL::BIGINT"} AS hc_pos,
        {"TRY_CAST(" + c_pr_val + " AS DOUBLE)" if c_pr_val else "NULL::DOUBLE"} AS pr_val
    FROM read_csv(
        '{RAW_RANKS.as_posix()}',
        delim=E'\\t',
        header=false,
        skip=1,
        quote='',
        escape='',
        columns={{{col_sql}}}
    )
    WHERE {c_host} IS NOT NULL AND TRY_CAST({c_pr_pos} AS BIGINT) > 0
""")

max_pos = con.execute("SELECT MAX(pr_pos) FROM raw_r").fetchone()[0]
log_max = math.log10(max(10, int(max_pos)))

con.execute(f"""
    COPY (
        SELECT
            rev_domain,
            pr_pos,
            hc_pos,
            pr_val,
            GREATEST(1, LEAST(100, CAST(ROUND(100.0 - (LOG10(pr_pos) / {log_max:.6f}) * 100.0) AS INTEGER))) AS as_score
        FROM raw_r
    ) TO '{OUT_RANKS.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);
""")
count = con.execute(f"SELECT COUNT(*) FROM '{OUT_RANKS.as_posix()}'").fetchone()[0]
con.close()
print(f"Done ranks.parquet in {(time.time() - t0)/60:.1f} min -> {count:,} ranked domains")