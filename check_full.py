import csv
import sys
import time
from pathlib import Path
from urllib.parse import urlparse
import duckdb

BASE_DIR = Path("D:/cc-backlinks")
DB_DIR = BASE_DIR / "db"
RAW_DIR = BASE_DIR / "raw"
TMP_DIR = BASE_DIR / "tmp"
RESULTS_DIR = BASE_DIR / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)


def normalize_domain(raw: str) -> str:
    s = raw.strip().lower()
    if "://" not in s:
        s = "http://" + s
    host = urlparse(s).hostname or raw.strip().lower()
    host = host.strip(".")
    if host.startswith("www."):
        host = host[4:]
    return host


def reverse_domain(domain: str) -> str:
    return ".".join(domain.split(".")[::-1])


domain = normalize_domain(sys.argv[1]) if len(sys.argv) > 1 else "rankorra.com"
rev = reverse_domain(domain)

con = duckdb.connect()
con.execute("SET memory_limit = '6GB';")
con.execute(f"SET temp_directory = '{TMP_DIR.as_posix()}';")
con.execute("SET enable_progress_bar = true;")

vertices_path = (DB_DIR / "vertices.parquet").as_posix()
edges_path = (RAW_DIR / "edges.txt.gz").as_posix()

row = con.execute(
    f"SELECT id, COALESCE(num_hosts, 0) FROM '{vertices_path}' WHERE rev_domain = ? LIMIT 1",
    [rev],
).fetchone()

if not row:
    print(f"'{domain}' ({rev}) not found in vertices.parquet.")
    sys.exit(0)

target_id, target_hosts = row
print(f"Found {domain} -> ID: {int(target_id)}, num_hosts: {int(target_hosts)}")
print("Scanning full edges.txt.gz (~1.7B edges, no sort)...")

t0 = time.time()
con.execute(
    f"""
    CREATE TEMP TABLE found_ids AS
    SELECT DISTINCT from_id
    FROM read_csv(
        '{edges_path}',
        delim=E'\\t',
        header=false,
        quote='',
        escape='',
        columns={{'from_id': 'BIGINT', 'to_id': 'BIGINT'}}
    )
    WHERE to_id = {int(target_id)}
    """
)

rows = con.execute(
    f"""
    SELECT v.rev_domain, COALESCE(v.num_hosts, 0) AS num_hosts
    FROM found_ids f
    JOIN '{vertices_path}' v ON v.id = f.from_id
    ORDER BY num_hosts DESC, v.rev_domain ASC
    """
).fetchall()

out_file = RESULTS_DIR / f"{domain.replace('.', '_')}_full.csv"
with open(out_file, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["referring_domain", "url", "num_hosts"])
    for rev_src, hosts in rows:
        if not rev_src:
            continue
        src = reverse_domain(rev_src)
        writer.writerow([src, f"https://{src}", int(hosts)])

print(f"\nDone in {time.time() - t0:.1f}s")
print(f"Total referring domains (full 1.7B graph): {len(rows):,}")
if rows:
    print(f"Saved CSV -> {out_file}")
    print("\nTop 20:")
    for rev_src, hosts in rows[:20]:
        print(f" - {reverse_domain(rev_src)} (hosts: {int(hosts):,})")