import gzip
import os
import time
from pathlib import Path
import duckdb

BASE_DIR = Path("D:/cc-backlinks")
RAW_DIR = BASE_DIR / "raw"
DB_DIR = BASE_DIR / "db"
TMP_DIR = BASE_DIR / "tmp"

DB_DIR.mkdir(parents=True, exist_ok=True)
TMP_DIR.mkdir(parents=True, exist_ok=True)

vertices_file = RAW_DIR / "vertices.txt.gz"
edges_file = RAW_DIR / "edges.txt.gz"

# 1) Files existence & approximate size check (incomplete download protection)
for label, fpath, min_bytes in [
    ("vertices.txt.gz", vertices_file, 900_000_000),   # ~1006 MiB expected
    ("edges.txt.gz", edges_file, 6_500_000_000),       # ~6772 MiB expected
]:
    if not fpath.exists():
        raise FileNotFoundError(f"File sapadli nahi: {fpath}")
    size = fpath.stat().st_size
    print(f"Found {label}: {size / (1024**2):.1f} MiB")
    if size < min_bytes:
        raise RuntimeError(
            f"{label} adhuri (incomplete) vatat ahe ({size / (1024**2):.1f} MiB). "
            "Pahile curl.exe download 100% purna kara."
        )


def peek_lines(path: Path, n: int = 3) -> list[str]:
    with gzip.open(path, "rt", encoding="utf-8", errors="replace") as f:
        return [f.readline() for _ in range(n)]


v_lines = peek_lines(vertices_file)
e_lines = peek_lines(edges_file)

print("\n--- Vertices raw sample ---")
for line in v_lines:
    print(repr(line))

print("\n--- Edges raw sample ---")
for line in e_lines:
    print(repr(line))

if not v_lines[0].strip() or not e_lines[0].strip():
    raise RuntimeError("Raw file sample empty ahe—download check kara.")

v_delim_sql = "E'\\t'" if "\t" in v_lines[0] else "' '"
e_delim_sql = "E'\\t'" if "\t" in e_lines[0] else "' '"

vertices_posix = vertices_file.as_posix()
edges_posix = edges_file.as_posix()
db_posix = DB_DIR.as_posix()
tmp_posix = TMP_DIR.as_posix()

con = duckdb.connect()
con.execute("SET memory_limit = '8GB';")
con.execute(f"SET temp_directory = '{tmp_posix}';")
con.execute("SET max_temp_directory_size = '120GB';")
con.execute("SET preserve_insertion_order = false;")

# 2) Vertices -> Parquet (id nusar sort)
t0 = time.time()
print("\n[1/2] vertices.parquet banavtoy...")
con.execute(f"""
    COPY (
        SELECT id, rev_domain, num_hosts
        FROM read_csv(
            '{vertices_posix}',
            delim={v_delim_sql},
            header=false,
            quote='',
            escape='',
            columns={{'id': 'BIGINT', 'rev_domain': 'VARCHAR', 'num_hosts': 'BIGINT'}}
        )
        ORDER BY id
    ) TO '{db_posix}/vertices.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
""")
print(f"Done vertices.parquet ({time.time() - t0:.1f}s)")

# 3) Edges -> Parquet (to_id nusar sort = fast backlink search)
t1 = time.time()
print("\n[2/2] edges_by_to.parquet banavtoy (SSD var ~15-35 min, HDD var jast lagu shakto)...")
con.execute(f"""
    COPY (
        SELECT to_id, from_id
        FROM read_csv(
            '{edges_posix}',
            delim={e_delim_sql},
            header=false,
            quote='',
            escape='',
            columns={{'from_id': 'BIGINT', 'to_id': 'BIGINT'}}
        )
        ORDER BY to_id, from_id
    ) TO '{db_posix}/edges_by_to.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
""")
print(f"Done edges_by_to.parquet ({time.time() - t1:.1f}s)")

# 4) Verify counts & final sizes
v_count = con.execute(f"SELECT COUNT(*) FROM '{db_posix}/vertices.parquet'").fetchone()[0]
e_count = con.execute(f"SELECT COUNT(*) FROM '{db_posix}/edges_by_to.parquet'").fetchone()[0]
v_mb = (DB_DIR / "vertices.parquet").stat().st_size / (1024**2)
e_mb = (DB_DIR / "edges_by_to.parquet").stat().st_size / (1024**2)

print("\n=== BUILD COMPLETE ===")
print(f"Total domains : {v_count:,} ({v_mb:.1f} MiB)")
print(f"Total edges   : {e_count:,} ({e_mb:.1f} MiB)")
print(f"Database path : {DB_DIR}")