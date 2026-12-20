import gzip
import time
from pathlib import Path
import duckdb

BASE_DIR = Path("D:/cc-backlinks")
RAW_DIR = BASE_DIR / "raw"
DB_DIR = BASE_DIR / "db"
TMP_DIR = BASE_DIR / "tmp"

DB_DIR.mkdir(parents=True, exist_ok=True)
TMP_DIR.mkdir(parents=True, exist_ok=True)

edges_file = RAW_DIR / "edges.txt.gz"
vertices_out = DB_DIR / "vertices.parquet"
edges_tmp = DB_DIR / "edges_by_to.building.parquet"
edges_out = DB_DIR / "edges_by_to.parquet"

if not edges_file.exists():
    raise FileNotFoundError(f"Missing: {edges_file}")
edges_size = edges_file.stat().st_size
print(f"edges.txt.gz size: {edges_size:,} bytes ({edges_size / (1024**2):.1f} MiB)")
if edges_size < 7_000_000_000:
    raise RuntimeError(
        "edges.txt.gz looks incomplete (expected ~7.10 billion bytes / ~6,772 MiB). "
        "Finish the curl download first."
    )

con = duckdb.connect()
con.execute("SET memory_limit = '8GB';")
con.execute(f"SET temp_directory = '{TMP_DIR.as_posix()}';")
con.execute("SET max_temp_directory_size = '120GB';")
con.execute("SET preserve_insertion_order = false;")

# 1) Verify existing vertices.parquet
if not vertices_out.exists():
    raise FileNotFoundError("vertices.parquet missing — run python build_db.py instead.")

v_count = con.execute(f"SELECT COUNT(*) FROM '{vertices_out.as_posix()}'").fetchone()[0]
v_mb = vertices_out.stat().st_size / (1024**2)
print(f"vertices.parquet: {v_count:,} rows ({v_mb:.1f} MiB)")
if v_count < 140_000_000:
    raise RuntimeError(
        f"vertices.parquet looks incomplete ({v_count:,} rows; expected ~145.6M). "
        "Run python build_db.py instead."
    )

# 2) Confirm delimiter from sample
with gzip.open(edges_file, "rt", encoding="utf-8", errors="replace") as f:
    sample = [f.readline() for _ in range(3)]
print("Edges raw sample:", sample)
e_delim_sql = "E'\\t'" if "\t" in sample[0] else "' '"

# 3) Build edges_by_to.parquet safely via temp file
if edges_tmp.exists():
    edges_tmp.unlink()

t0 = time.time()
print("\nBuilding edges_by_to.parquet (SSD: ~15-35 min, HDD: ~45-90+ min)...")
con.execute(f"""
    COPY (
        SELECT to_id, from_id
        FROM read_csv(
            '{edges_file.as_posix()}',
            delim={e_delim_sql},
            header=false,
            quote='',
            escape='',
            columns={{'from_id': 'BIGINT', 'to_id': 'BIGINT'}}
        )
        ORDER BY to_id, from_id
    ) TO '{edges_tmp.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);
""")

e_count = con.execute(f"SELECT COUNT(*) FROM '{edges_tmp.as_posix()}'").fetchone()[0]
con.close()
edges_tmp.replace(edges_out)
e_mb = edges_out.stat().st_size / (1024**2)

print("\n=== BUILD COMPLETE ===")
print(f"Total domains : {v_count:,} ({v_mb:.1f} MiB)")
print(f"Total edges   : {e_count:,} ({e_mb:.1f} MiB)")
print(f"Time taken    : {(time.time() - t0) / 60:.1f} min")