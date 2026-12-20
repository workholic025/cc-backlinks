import csv
import sys
import time
from pathlib import Path
from urllib.parse import urlparse
import duckdb

BASE_DIR = Path("D:/cc-backlinks")
DB_DIR = BASE_DIR / "db"
TMP_DIR = BASE_DIR / "tmp"
RESULTS_DIR = BASE_DIR / "results"

RESULTS_DIR.mkdir(parents=True, exist_ok=True)
TMP_DIR.mkdir(parents=True, exist_ok=True)

VERTICES_PATH = (DB_DIR / "vertices.parquet").as_posix()
EDGES_PATH = (DB_DIR / "edges_by_to.parquet").as_posix()
MAX_SCAN_POOL = 50000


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


def main() -> None:
    if len(sys.argv) < 2:
        print("Use: python search_backlinks.py <domain> [limit]")
        print("Example: python search_backlinks.py wikipedia.org 1500")
        sys.exit(1)

    target_domain = normalize_domain(sys.argv[1])
    limit = max(1, int(sys.argv[2])) if len(sys.argv) >= 3 else 1500
    rev_target = reverse_domain(target_domain)

    t0 = time.perf_counter()
    con = duckdb.connect()
    con.execute("SET memory_limit = '6GB';")
    con.execute(f"SET temp_directory = '{TMP_DIR.as_posix()}';")

    row = con.execute(
        f"SELECT id FROM '{VERTICES_PATH}' WHERE rev_domain = ? LIMIT 1",
        [rev_target],
    ).fetchone()

    if not row:
        print(f"'{target_domain}' ({rev_target}) ya snapshot madhe sapadla nahi.")
        sys.exit(0)

    target_id = row[0]

    total = con.execute(
        f"SELECT COUNT(DISTINCT from_id) FROM '{EDGES_PATH}' WHERE to_id = ?",
        [target_id],
    ).fetchone()[0]

    pool_limit = min(max(limit, 10000), MAX_SCAN_POOL)
    rows = con.execute(
        f"""
        WITH incoming AS (
            SELECT DISTINCT from_id
            FROM '{EDGES_PATH}'
            WHERE to_id = ?
            LIMIT ?
        )
        SELECT v.rev_domain, COALESCE(v.num_hosts, 0) AS num_hosts
        FROM incoming i
        JOIN '{VERTICES_PATH}' v ON v.id = i.from_id
        ORDER BY num_hosts DESC, v.rev_domain ASC
        LIMIT ?
        """,
        [target_id, pool_limit, limit],
    ).fetchall()

    out_file = RESULTS_DIR / f"{target_domain.replace('.', '_')}.csv"
    with open(out_file, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["referring_domain", "url", "num_hosts"])
        for rev_src, num_hosts in rows:
            if not rev_src:
                continue
            src_domain = reverse_domain(rev_src)
            writer.writerow([src_domain, f"https://{src_domain}", int(num_hosts)])

    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    print(f"Target domain : {target_domain} (ID: {target_id})")
    print(f"Total found   : {total:,} referring domains")
    print(f"Exported      : {len(rows):,} rows -> {out_file}")
    print(f"Query time    : {elapsed_ms:,} ms")
    print("\nSample (first 15):")
    for rev_src, num_hosts in rows[:15]:
        print(f" - {reverse_domain(rev_src)} (hosts: {int(num_hosts):,})")


if __name__ == "__main__":
    main()