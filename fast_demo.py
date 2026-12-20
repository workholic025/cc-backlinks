import time
from pathlib import Path
import duckdb

BASE_DIR = Path("D:/cc-backlinks")
RAW_DIR = BASE_DIR / "raw"
DB_DIR = BASE_DIR / "db"
TMP_DIR = BASE_DIR / "tmp"

DB_DIR.mkdir(parents=True, exist_ok=True)
TMP_DIR.mkdir(parents=True, exist_ok=True)

# Junya temp spill files kadhun taka
for f in TMP_DIR.glob("duckdb_temp_*"):
    try:
        f.unlink()
    except OSError:
        pass

vertices_in = (RAW_DIR / "vertices.txt.gz").as_posix()
edges_in = (RAW_DIR / "edges.txt.gz").as_posix()
vertices_out = DB_DIR / "vertices.parquet"
edges_out = DB_DIR / "edges_by_to.parquet"

for old_file in (vertices_out, edges_out):
    if old_file.exists():
        old_file.unlink()

con = duckdb.connect()
con.execute("SET memory_limit = '6GB';")
con.execute(f"SET temp_directory = '{TMP_DIR.as_posix()}';")
con.execute("SET preserve_insertion_order = false;")
con.execute("SET enable_progress_bar = true;")

# 1) Vertices -> ORDER BY kadhla ahe (spill nahi, khup fast!)
t0 = time.time()
print("[1/2] vertices.parquet banavtoy (fast, no sort)...")
con.execute(f"""
    COPY (
        SELECT id, rev_domain, num_hosts
        FROM read_csv(
            '{vertices_in}',
            delim=E'\\t',
            header=false,
            quote='',
            escape='',
            columns={{'id': 'BIGINT', 'rev_domain': 'VARCHAR', 'num_hosts': 'BIGINT'}}
        )
    ) TO '{vertices_out.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);
""")
print(f"Done vertices.parquet in {time.time() - t0:.1f}s")

# 2) Edges -> pahile 10 crore (100M) real edges, ORDER BY shivay (demo sathi fast)
EDGE_LIMIT = 100_000_000
t1 = time.time()
print(f"[2/2] edges_by_to.parquet banavtoy (first {EDGE_LIMIT:,} real edges)...")
con.execute(f"""
    COPY (
        SELECT to_id, from_id
        FROM read_csv(
            '{edges_in}',
            delim=E'\\t',
            header=false,
            quote='',
            escape='',
            columns={{'from_id': 'BIGINT', 'to_id': 'BIGINT'}}
        )
        LIMIT {EDGE_LIMIT}
    ) TO '{edges_out.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);
""")
print(f"Done edges_by_to.parquet in {time.time() - t1:.1f}s")

v_count = con.execute(f"SELECT COUNT(*) FROM '{vertices_out.as_posix()}'").fetchone()[0]
e_count = con.execute(f"SELECT COUNT(*) FROM '{edges_out.as_posix()}'").fetchone()[0]
print(f"\nREADY! Domains: {v_count:,} | Edges (demo): {e_count:,}")