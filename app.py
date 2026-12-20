import base64
import csv
import io
import ipaddress
import json
import math
import os
import re
import socket
import sqlite3
import time
import urllib.error
import urllib.request
import zlib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Optional
from urllib.parse import urljoin, urlparse

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, Response, StreamingResponse
from pydantic import BaseModel

BASE_DIR = Path("D:/cc-backlinks")
DB_DIR = BASE_DIR / "db"
TMP_DIR = BASE_DIR / "tmp"
STATIC_DIR = BASE_DIR / "static"
ENV_FILE = BASE_DIR / ".env"

VERTICES_FILE = DB_DIR / "vertices.parquet"
EDGES_DEMO_FILE = DB_DIR / "edges_by_to.parquet"
BUCKET_DIR = DB_DIR / "buckets"
RANKS_FILE = DB_DIR / "ranks.parquet"
META_FILE = DB_DIR / "meta.json"
EXPLORER_DB = DB_DIR / "explorer.sqlite"

DB_DIR.mkdir(parents=True, exist_ok=True)
TMP_DIR.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="Backlink Explorer API")

DOMAIN_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$"
)
MULTI_TLDS = {
    "co.in", "org.in", "net.in", "gov.in", "ac.in", "edu.in", "nic.in",
    "co.uk", "org.uk", "ac.uk", "gov.uk", "com.au", "net.au", "org.au",
    "co.jp", "co.nz", "com.br", "co.za", "com.sg", "com.my",
}

POOL_CAP = 50_000
CACHE_TTL_SEC = 7 * 24 * 3600
MAX_IMPORT_ROWS = 25_000
_HEALTH_CACHE = {"key": None, "data": None}


def _load_dotenv() -> None:
    if not ENV_FILE.exists():
        return
    try:
        for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k:
                os.environ.setdefault(k, v)
    except OSError:
        pass


_load_dotenv()


def _get_dfs_creds() -> tuple[str, str]:
    _load_dotenv()
    return (
        os.environ.get("DATAFORSEO_LOGIN", "").strip(),
        os.environ.get("DATAFORSEO_PASSWORD", "").strip(),
    )


def _sqlite() -> sqlite3.Connection:
    con = sqlite3.connect(EXPLORER_DB, timeout=15)
    con.row_factory = sqlite3.Row
    return con


def _init_db() -> None:
    con = _sqlite()
    try:
        con.executescript(
            """
            CREATE TABLE IF NOT EXISTS dfs_cache (
                cache_key TEXT PRIMARY KEY,
                target TEXT NOT NULL,
                source TEXT NOT NULL,
                created_at REAL NOT NULL,
                cost REAL NOT NULL,
                payload_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS csv_imports (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                domain TEXT NOT NULL,
                source_name TEXT NOT NULL,
                filename TEXT NOT NULL,
                uploaded_at TEXT NOT NULL,
                row_count INTEGER NOT NULL,
                ref_domains INTEGER NOT NULL,
                dofollow_pct REAL
            );
            CREATE TABLE IF NOT EXISTS imported_backlinks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                import_id INTEGER NOT NULL,
                domain_from TEXT NOT NULL,
                url_from TEXT NOT NULL,
                page_title TEXT NOT NULL,
                url_to TEXT NOT NULL,
                anchor TEXT NOT NULL,
                link_type TEXT NOT NULL,
                dr INTEGER,
                ur INTEGER,
                http_status INTEGER,
                first_seen TEXT,
                last_seen TEXT,
                tld TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_imp_bl_id ON imported_backlinks(import_id);
            CREATE TABLE IF NOT EXISTS metric_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                domain TEXT NOT NULL,
                provider TEXT NOT NULL,
                recorded_at TEXT NOT NULL,
                dr INTEGER,
                ur INTEGER,
                referring_domains INTEGER,
                total_backlinks INTEGER,
                dofollow_pct REAL,
                notes TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_snap_dom ON metric_snapshots(domain, provider);
            """
        )
        con.commit()
    finally:
        con.close()


_init_db()


def normalize_domain(raw: str) -> str:
    s = (raw or "").strip().lower()
    if not s:
        return ""
    if "://" not in s:
        s = "http://" + s
    host = (urlparse(s).hostname or "").strip(".")
    if host.startswith("www."):
        host = host[4:]
    return host


def reverse_domain(domain: str) -> str:
    return ".".join(domain.split(".")[::-1])


def extract_tld(domain: str) -> str:
    parts = (domain or "").lower().strip(".").split(".")
    if len(parts) >= 3 and ".".join(parts[-2:]) in MULTI_TLDS:
        return ".".join(parts[-2:])
    return parts[-1] if parts else ""


def host_scale_score(num_hosts: int) -> int:
    if num_hosts <= 0:
        return 0
    return max(5, min(100, int(round((math.log10(max(1, num_hosts)) / 5.0) * 100))))


def csv_safe(value) -> str:
    s = str(value if value is not None else "")
    return "'" + s if s and s[0] in ("=", "+", "-", "@", "\t", "\r") else s


def make_con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET memory_limit = '4GB';")
    con.execute(f"SET temp_directory = '{TMP_DIR.as_posix()}';")
    con.execute("SET preserve_insertion_order = false;")
    return con


def detect_storage():
    has_vertices = VERTICES_FILE.exists() and VERTICES_FILE.stat().st_size > 1_000_000
    has_buckets = BUCKET_DIR.exists() and any(BUCKET_DIR.glob("b=*/*.parquet"))
    has_demo = EDGES_DEMO_FILE.exists() and EDGES_DEMO_FILE.stat().st_size > 100_000
    has_ranks = RANKS_FILE.exists() and RANKS_FILE.stat().st_size > 100_000
    mode = "buckets" if (has_vertices and has_buckets) else ("demo" if (has_vertices and has_demo) else "missing")
    return mode, has_ranks


def _pct_delta(curr, prev):
    if curr is None or prev is None or prev <= 0:
        return None
    return round(((curr - prev) / prev) * 100.0, 1)


def _get_domain_meta(domain: str) -> tuple[list[dict], list[dict]]:
    con = _sqlite()
    try:
        imps = [
            dict(r)
            for r in con.execute(
                "SELECT id, source_name, filename, uploaded_at, row_count, ref_domains, dofollow_pct "
                "FROM csv_imports WHERE domain = ? ORDER BY id DESC",
                (domain,),
            ).fetchall()
        ]
        snaps = [
            dict(r)
            for r in con.execute(
                "SELECT id, provider, recorded_at, dr, ur, referring_domains, total_backlinks, dofollow_pct, notes "
                "FROM metric_snapshots WHERE domain = ? ORDER BY recorded_at DESC, id DESC LIMIT 30",
                (domain,),
            ).fetchall()
        ]
        return imps, snaps
    finally:
        con.close()


def _attach_meta(domain: str, res: dict) -> dict:
    imps, snaps = _get_domain_meta(domain)
    res["imports_available"] = imps
    res["snapshots"] = snaps
    s = res.setdefault("summary", {})
    # Attach delta from matching provider snapshots if >= 2 exist
    by_prov = {}
    for sn in snaps:
        by_prov.setdefault(sn["provider"], []).append(sn)
    # Pick latest snapshot provider for reference delta if current response has no delta
    if s.get("ref_delta_pct") is None or s.get("bl_delta_pct") is None:
        preferred = None
        src_l = (res.get("source") or "").lower()
        for p in by_prov:
            if (p.lower() in src_l) or (src_l in p.lower()):
                preferred = p
                break
        if preferred and len(by_prov[preferred]) >= 2:
            latest, prev = by_prov[preferred][0], by_prov[preferred][1]
            if s.get("ref_delta_pct") is None:
                s["ref_delta_pct"] = _pct_delta(latest["referring_domains"], prev["referring_domains"])
            if s.get("bl_delta_pct") is None:
                s["bl_delta_pct"] = _pct_delta(latest["total_backlinks"], prev["total_backlinks"])
    return res


def get_health_info() -> dict:
    mode, has_ranks = detect_storage()
    login, password = _get_dfs_creds()
    dfs_ok = bool(login and password)
    con = _sqlite()
    try:
        saved_imports = int(con.execute("SELECT COUNT(*) FROM csv_imports").fetchone()[0])
        saved_snaps = int(con.execute("SELECT COUNT(*) FROM metric_snapshots").fetchone()[0])
    finally:
        con.close()

    meta_mtime = META_FILE.stat().st_mtime if META_FILE.exists() else 0
    edge_mtime = EDGES_DEMO_FILE.stat().st_mtime if EDGES_DEMO_FILE.exists() else 0
    rank_mtime = RANKS_FILE.stat().st_mtime if has_ranks else 0
    cache_key = (mode, has_ranks, meta_mtime, edge_mtime, rank_mtime)

    if mode == "missing":
        return {
            "ready": dfs_ok or saved_imports > 0,
            "mode": "missing",
            "has_ranks": has_ranks,
            "dataforseo_configured": dfs_ok,
            "saved_imports": saved_imports,
            "saved_snapshots": saved_snaps,
            "total_domains": 0,
            "total_edges": 0,
            "dataset": "cc-main-2026-sep-oct-nov",
            "message": "Local graph missing. Run build_buckets.py, import a CSV, or add DataForSEO keys.",
        }

    if _HEALTH_CACHE["key"] == cache_key and _HEALTH_CACHE["data"]:
        out = dict(_HEALTH_CACHE["data"])
        out.update({"dataforseo_configured": dfs_ok, "saved_imports": saved_imports, "saved_snapshots": saved_snaps})
        return out

    total_domains = 0
    total_edges = 0
    dataset = "cc-main-2026-sep-oct-nov"
    loaded_meta = False

    if mode == "buckets" and META_FILE.exists():
        try:
            meta = json.loads(META_FILE.read_text(encoding="utf-8"))
            total_domains = int(meta.get("total_domains", 0))
            total_edges = int(meta.get("total_edges", 0))
            dataset = meta.get("dataset", dataset)
            loaded_meta = total_domains > 0 and total_edges > 0
        except (OSError, ValueError, TypeError):
            pass

    if not loaded_meta:
        dcon = make_con()
        try:
            total_domains = int(dcon.execute(f"SELECT COUNT(*) FROM '{VERTICES_FILE.as_posix()}'").fetchone()[0])
            if mode == "buckets":
                for i in range(64):
                    bp = BUCKET_DIR / f"b={i}"
                    if bp.exists() and any(bp.glob("*.parquet")):
                        total_edges += int(dcon.execute(f"SELECT COUNT(*) FROM '{bp.as_posix()}/*.parquet'").fetchone()[0])
            else:
                total_edges = int(dcon.execute(f"SELECT COUNT(*) FROM '{EDGES_DEMO_FILE.as_posix()}'").fetchone()[0])
        finally:
            dcon.close()

    data = {
        "ready": True,
        "mode": mode,
        "has_ranks": has_ranks,
        "dataforseo_configured": dfs_ok,
        "saved_imports": saved_imports,
        "saved_snapshots": saved_snaps,
        "total_domains": total_domains,
        "total_edges": total_edges,
        "dataset": dataset,
        "message": "Full 64-bucket graph ready" if mode == "buckets" else "Demo slice active",
    }
    _HEALTH_CACHE["key"] = cache_key
    _HEALTH_CACHE["data"] = data
    return dict(data)


# ---- CSV Auto-Detector & Parser (Ahrefs, Semrush, GSC, Bing, Generic) ----

def _norm_col(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", (name or "").lstrip("\ufeff").lower()).strip()


def _pick_col(headers: dict[str, int], aliases: list[str]) -> Optional[int]:
    for a in aliases:
        if a in headers:
            return headers[a]
    for a in aliases:
        for h, idx in headers.items():
            if a in h:
                return idx
    return None


def _to_int(val: str) -> Optional[int]:
    if val is None:
        return None
    s = str(val).strip().replace(",", "")
    if not s:
        return None
    m = re.search(r"-?\d+", s)
    return int(m.group(0)) if m else None


def _parse_link_type(raw_type: str, raw_nf: str, raw_spons: str, raw_ugc: str, has_attr_cols: bool) -> str:
    t = (raw_type or "").lower()
    nf = (raw_nf or "").lower().strip()
    sp = (raw_spons or "").lower().strip()
    ug = (raw_ugc or "").lower().strip()
    if sp in ("true", "yes", "1") or "sponsored" in t:
        return "sponsored"
    if ug in ("true", "yes", "1") or "ugc" in t:
        return "ugc"
    if nf in ("true", "yes", "1") or "nofollow" in t:
        return "nofollow"
    if "dofollow" in t or "follow" in t or nf in ("false", "no", "0"):
        return "dofollow"
    return "dofollow" if has_attr_cols and raw_nf != "" else "unknown"


def _parse_import_csv(csv_text: str, source_hint: str) -> tuple[str, list[dict]]:
    text = (csv_text or "").lstrip("\ufeff").strip()
    if not text:
        raise HTTPException(status_code=400, detail="CSV content is empty.")

    first_line = text.splitlines()[0]
    if first_line.count("\t") >= first_line.count(",") and first_line.count("\t") >= 1:
        delim = "\t"
    elif first_line.count(";") > first_line.count(","):
        delim = ";"
    else:
        delim = ","

    reader = csv.reader(io.StringIO(text), delimiter=delim)
    try:
        header_row = next(reader)
    except StopIteration:
        raise HTTPException(status_code=400, detail="CSV has no header row.")

    headers = {_norm_col(h): i for i, h in enumerate(header_row) if _norm_col(h)}

    # Detect source name
    detected = (source_hint or "auto").strip().lower()
    if detected == "auto":
        if "referring page url" in headers or "domain rating" in headers or "url rating" in headers:
            detected = "Ahrefs CSV"
        elif "page ascore" in headers or "source title" in headers:
            detected = "Semrush CSV"
        elif "top linking sites" in headers or "linking pages" in headers or "source url" in headers:
            detected = "Search Console / CSV"
        else:
            detected = "Imported CSV"
    else:
        label_map = {
            "ahrefs": "Ahrefs CSV",
            "semrush": "Semrush CSV",
            "gsc": "Google Search Console CSV",
            "bing": "Bing Webmaster CSV",
        }
        detected = label_map.get(detected, source_hint.strip()[:40])

    i_url_from = _pick_col(headers, [
        "referring page url", "source url", "linking page", "referring url", "from url", "page url", "url",
        "top linking sites", "site", "domain", "referring domain", "source domain",
    ])
    if i_url_from is None:
        raise HTTPException(
            status_code=400,
            detail=f"Could not find a source URL / domain column in headers: {list(headers.keys())[:10]}",
        )

    i_title = _pick_col(headers, ["referring page title", "source title", "page title", "title"])
    i_url_to = _pick_col(headers, ["target url", "url to", "link url", "destination url", "to url"])
    i_anchor = _pick_col(headers, ["anchor text", "anchor"])
    i_dr = _pick_col(headers, ["domain rating", "dr", "domain ascore", "domain rank", "authority score", "da"])
    i_ur = _pick_col(headers, ["url rating", "ur", "page ascore", "page rank", "page authority", "pa"])
    i_type = _pick_col(headers, ["link attributes", "attributes", "link type", "type"])
    i_nf = _pick_col(headers, ["nofollow", "is nofollow", "is dofollow"])
    i_spons = _pick_col(headers, ["sponsored"])
    i_ugc = _pick_col(headers, ["ugc"])
    i_code = _pick_col(headers, ["referring page http code", "http code", "response code", "http status", "status code", "status"])
    i_first = _pick_col(headers, ["first seen", "discovered", "date"])
    i_last = _pick_col(headers, ["last seen", "last checked", "lost"])
    is_dofollow_col = i_nf is not None and any("is dofollow" in h for h in headers if headers[h] == i_nf)
    has_attr_cols = any(x is not None for x in (i_type, i_nf, i_spons, i_ugc))

    def cell(row, idx):
        if idx is None or idx >= len(row):
            return ""
        return row[idx].strip()

    items = []
    for row in reader:
        if not row:
            continue
        raw_src = cell(row, i_url_from)
        if not raw_src:
            continue
        dom = normalize_domain(raw_src)
        if not dom or "." not in dom:
            continue
        url_from = raw_src if raw_src.startswith(("http://", "https://")) else f"https://{dom}"
        nf_val = cell(row, i_nf)
        if is_dofollow_col and nf_val.lower() in ("true", "yes", "1"):
            nf_val = "false"
        elif is_dofollow_col and nf_val.lower() in ("false", "no", "0"):
            nf_val = "true"
        ltype = _parse_link_type(cell(row, i_type), nf_val, cell(row, i_spons), cell(row, i_ugc), has_attr_cols)
        items.append({
            "domain_from": dom,
            "url_from": url_from[:500],
            "page_title": cell(row, i_title)[:180],
            "url_to": cell(row, i_url_to)[:500],
            "anchor": cell(row, i_anchor)[:200],
            "link_type": ltype,
            "dr": _to_int(cell(row, i_dr)),
            "ur": _to_int(cell(row, i_ur)),
            "http_status": _to_int(cell(row, i_code)),
            "first_seen": cell(row, i_first)[:10],
            "last_seen": cell(row, i_last)[:10],
            "tld": extract_tld(dom),
        })
        if len(items) >= MAX_IMPORT_ROWS:
            break

    if not items:
        raise HTTPException(status_code=400, detail="No valid URL/domain rows found in CSV.")
    return detected, items


def _build_import_response(domain: str, import_id: Optional[int], limit: int) -> dict:
    t0 = time.time()
    con = _sqlite()
    try:
        if import_id:
            meta = con.execute("SELECT * FROM csv_imports WHERE id = ? AND domain = ?", (import_id, domain)).fetchone()
        else:
            meta = con.execute(
                "SELECT * FROM csv_imports WHERE domain = ? ORDER BY id DESC LIMIT 1", (domain,)
            ).fetchone()
        if not meta:
            raise HTTPException(status_code=404, detail=f"No imported CSV found for {domain}.")
        raw_bl = con.execute(
            "SELECT * FROM imported_backlinks WHERE import_id = ? ORDER BY COALESCE(dr, -1) DESC, COALESCE(ur, -1) DESC, id ASC",
            (meta["id"],),
        ).fetchall()
    finally:
        con.close()

    backlinks = []
    dom_agg = {}
    anchor_agg = {}
    tld_counter = Counter()
    df_count = 0
    nf_count = 0
    attr_known = 0
    max_dr = None
    max_ur = None

    for r in raw_bl:
        lt = r["link_type"]
        if lt == "dofollow":
            df_count += 1
            attr_known += 1
        elif lt in ("nofollow", "ugc", "sponsored"):
            nf_count += 1
            attr_known += 1

        dr = r["dr"]
        ur = r["ur"]
        if dr is not None:
            max_dr = dr if max_dr is None else max(max_dr, dr)
        if ur is not None:
            max_ur = ur if max_ur is None else max(max_ur, ur)

        if len(backlinks) < limit:
            backlinks.append({
                "domain_from": r["domain_from"],
                "url_from": r["url_from"],
                "page_title": r["page_title"],
                "url_to": r["url_to"],
                "anchor": r["anchor"],
                "link_type": lt,
                "dr": dr,
                "ur": ur,
                "http_status": r["http_status"] or 0,
                "first_seen": r["first_seen"] or "",
                "last_seen": r["last_seen"] or "",
                "tld": r["tld"] or extract_tld(r["domain_from"]),
                "source": meta["source_name"],
            })

        dom = r["domain_from"]
        entry = dom_agg.get(dom)
        tld = r["tld"] or extract_tld(dom)
        if not entry:
            dom_agg[dom] = {
                "domain": dom,
                "url": f"https://{dom}",
                "score": dr if dr is not None else 0,
                "score_type": "DR" if "ahrefs" in meta["source_name"].lower() else "AS",
                "ur": ur,
                "num_hosts": 1,
                "tld": tld,
                "backlinks_count": 1,
                "dofollow_count": 1 if lt == "dofollow" else 0,
                "pr_pos": None,
                "hc_pos": None,
            }
            if tld:
                tld_counter[tld] += 1
        else:
            entry["backlinks_count"] += 1
            if lt == "dofollow":
                entry["dofollow_count"] += 1
            if dr is not None and dr > entry["score"]:
                entry["score"] = dr
            if ur is not None and (entry["ur"] is None or ur > entry["ur"]):
                entry["ur"] = ur

        ak = r["anchor"] or "(empty / image)"
        a = anchor_agg.setdefault(ak, {"text": ak, "count": 0, "df": 0, "nf": 0})
        a["count"] += 1
        if lt == "dofollow":
            a["df"] += 1
        elif lt in ("nofollow", "ugc", "sponsored"):
            a["nf"] += 1

    rows = sorted(dom_agg.values(), key=lambda x: (-x["score"], -x["backlinks_count"], x["domain"]))[:limit]
    scale_buckets = {"0-19": 0, "20-39": 0, "40-59": 0, "60-79": 0, "80-100": 0}
    for d in dom_agg.values():
        sc = d["score"] or 0
        if sc < 20:
            scale_buckets["0-19"] += 1
        elif sc < 40:
            scale_buckets["20-39"] += 1
        elif sc < 60:
            scale_buckets["40-59"] += 1
        elif sc < 80:
            scale_buckets["60-79"] += 1
        else:
            scale_buckets["80-100"] += 1

    df_pct = round((df_count / attr_known) * 100, 1) if attr_known > 0 else None
    score_type = "DR" if "ahrefs" in meta["source_name"].lower() else "AS"

    res = {
        "domain": domain,
        "rev_domain": reverse_domain(domain),
        "found_in_graph": True,
        "scope": "imported",
        "mode": "import",
        "source": meta["source_name"],
        "active_import_id": meta["id"],
        "has_ranks": max_dr is not None,
        "query_ms": round((time.time() - t0) * 1000),
        "summary": {
            "score": None,
            "score_type": score_type,
            "ur_score": None,
            "referring_domains": len(dom_agg),
            "ref_delta_pct": None,
            "total_backlinks": len(raw_bl),
            "bl_delta_pct": None,
            "dofollow_pct": df_pct,
            "dofollow_backlinks": df_count,
            "nofollow_backlinks": nf_count,
            "broken_backlinks": 0,
            "spam_score": None,
            "num_hosts": 0,
            "pr_pos": None,
            "note": f"Loaded {meta['filename']} ({meta['uploaded_at'][:10]})",
        },
        "total_referring": len(dom_agg),
        "total_backlinks": len(raw_bl),
        "pool_scanned": len(raw_bl),
        "is_exact_rank": True,
        "limit": limit,
        "scale_buckets": scale_buckets,
        "scale_label": f"Referring Domain {score_type} (0–100)",
        "tld_breakdown": [{"tld": t, "count": c} for t, c in tld_counter.most_common(12)],
        "anchors_summary": sorted(anchor_agg.values(), key=lambda x: -x["count"])[:50],
        "backlinks": backlinks,
        "rows": rows,
    }
    return _attach_meta(domain, res)


# ---- DataForSEO Backlinks API v3 (Optional, Cached) ----

def _dfs_post(base_url: str, endpoint: str, payload: dict, login: str, password: str) -> tuple[dict, float]:
    token = base64.b64encode(f"{login}:{password}".encode("utf-8")).decode("ascii")
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}{endpoint}",
        data=json.dumps([payload]).encode("utf-8"),
        method="POST",
        headers={"Authorization": f"Basic {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as he:
        raise HTTPException(status_code=502, detail=f"DataForSEO HTTP {he.code}: {he.reason}") from he
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"DataForSEO failed: {exc}") from exc

    if int(data.get("status_code") or 0) != 20000 or not data.get("tasks"):
        raise HTTPException(status_code=502, detail=f"DataForSEO error: {data.get('status_message')}")
    task = data["tasks"][0]
    if int(task.get("status_code") or 0) != 20000:
        raise HTTPException(status_code=502, detail=f"DataForSEO task error: {task.get('status_message')}")
    res_list = task.get("result") or []
    return (res_list[0] if res_list else {}), float(data.get("cost") or task.get("cost") or 0.0)


def query_dataforseo_internal(domain: str, limit: int, scope: str, use_sandbox: bool) -> dict:
    login, password = _get_dfs_creds()
    if not login or not password:
        raise HTTPException(
            status_code=400,
            detail="Add DATAFORSEO_LOGIN and DATAFORSEO_PASSWORD in D:\\cc-backlinks\\.env first.",
        )
    api_limit = max(10, min(1000, int(limit)))
    src_label = "DataForSEO Sandbox" if use_sandbox else "DataForSEO Live"
    base_url = "https://sandbox.dataforseo.com" if use_sandbox else "https://api.dataforseo.com"
    cache_key = f"{src_label}|{domain}|{scope}|{api_limit}"

    con = _sqlite()
    try:
        row = con.execute(
            "SELECT created_at, payload_json FROM dfs_cache WHERE cache_key = ?", (cache_key,)
        ).fetchone()
    finally:
        con.close()
    if row and (time.time() - float(row["created_at"])) < CACHE_TTL_SEC:
        cached = json.loads(row["payload_json"])
        cached["cached"] = True
        return _attach_meta(domain, cached)

    t0 = time.time()
    inc_sub = scope == "subdomains"
    sum_obj, c1 = _dfs_post(
        base_url, "/v3/backlinks/summary/live",
        {"target": domain, "include_subdomains": inc_sub, "backlinks_status_type": "live", "rank_scale": "one_hundred"},
        login, password,
    )
    bl_obj, c2 = _dfs_post(
        base_url, "/v3/backlinks/backlinks/live",
        {
            "target": domain, "include_subdomains": inc_sub, "backlinks_status_type": "live",
            "rank_scale": "one_hundred", "mode": "as_is", "limit": api_limit,
            "order_by": ["domain_from_rank,desc"],
        },
        login, password,
    )

    total_bl = int(sum_obj.get("backlinks") or 0)
    ref_doms = int(sum_obj.get("referring_domains") or 0)
    nf_links = int((sum_obj.get("referring_links_attributes") or {}).get("nofollow") or 0)
    df_links = max(0, total_bl - nf_links) if total_bl > 0 else 0
    df_pct = round((df_links / total_bl) * 100, 1) if total_bl > 0 else None

    backlinks, dom_agg, anchor_agg, tld_counter = [], {}, {}, Counter()
    for it in bl_obj.get("items") or []:
        u_from = it.get("url_from") or ""
        dom = normalize_domain(it.get("domain_from") or u_from)
        if not dom:
            continue
        is_df = bool(it.get("dofollow"))
        attrs = it.get("attributes") or []
        ltype = "dofollow" if is_df else ("sponsored" if "sponsored" in attrs else ("ugc" if "ugc" in attrs else "nofollow"))
        dr = int(it.get("domain_from_rank") or 0)
        ur = int(it.get("page_from_rank") or 0)
        tld = str(it.get("tld_from") or extract_tld(dom)).lstrip(".").lower()
        anchor = str(it.get("anchor") or "").strip()[:200]
        backlinks.append({
            "domain_from": dom, "url_from": u_from, "page_title": str(it.get("page_from_title") or "")[:180],
            "url_to": it.get("url_to") or "", "anchor": anchor, "link_type": ltype,
            "dr": dr, "ur": ur, "http_status": int(it.get("page_from_status_code") or 0),
            "first_seen": str(it.get("first_seen") or "")[:10], "last_seen": str(it.get("last_seen") or "")[:10],
            "tld": tld, "source": src_label,
        })
        e = dom_agg.get(dom)
        if not e:
            dom_agg[dom] = {
                "domain": dom, "url": f"https://{dom}", "score": dr, "score_type": "Rank",
                "ur": ur, "num_hosts": 1, "tld": tld, "backlinks_count": 1,
                "dofollow_count": 1 if is_df else 0, "pr_pos": None, "hc_pos": None,
            }
            if tld:
                tld_counter[tld] += 1
        else:
            e["backlinks_count"] += 1
            if is_df:
                e["dofollow_count"] += 1
            e["score"] = max(e["score"], dr)
        ak = anchor or "(empty / image)"
        a = anchor_agg.setdefault(ak, {"text": ak, "count": 0, "df": 0, "nf": 0})
        a["count"] += 1
        a["df" if is_df else "nf"] += 1

    scale_buckets = {"0-19": 0, "20-39": 0, "40-59": 0, "60-79": 0, "80-100": 0}
    for d in dom_agg.values():
        sc = d["score"]
        k = "0-19" if sc < 20 else ("20-39" if sc < 40 else ("40-59" if sc < 60 else ("60-79" if sc < 80 else "80-100")))
        scale_buckets[k] += 1

    payload = {
        "domain": domain, "rev_domain": reverse_domain(domain), "found_in_graph": total_bl > 0 or ref_doms > 0,
        "scope": scope, "mode": "dataforseo", "source": src_label, "has_ranks": True,
        "query_ms": round((time.time() - t0) * 1000), "api_cost_usd": round(c1 + c2, 6), "cached": False,
        "summary": {
            "score": int(sum_obj.get("rank") or 0), "score_type": "Rank", "ur_score": None,
            "referring_domains": ref_doms, "ref_delta_pct": None,
            "total_backlinks": total_bl, "bl_delta_pct": None,
            "dofollow_pct": df_pct, "dofollow_backlinks": df_links, "nofollow_backlinks": nf_links,
            "broken_backlinks": int(sum_obj.get("broken_backlinks") or 0),
            "spam_score": sum_obj.get("backlinks_spam_score"),
            "num_hosts": 0, "pr_pos": None,
            "note": f"Cached locally for 7 days (${c1 + c2:.4f})",
        },
        "total_referring": ref_doms, "total_backlinks": total_bl,
        "pool_scanned": len(backlinks), "is_exact_rank": True, "limit": api_limit,
        "scale_buckets": scale_buckets, "scale_label": "Referring Domain Rank (0–100)",
        "tld_breakdown": [{"tld": t, "count": c} for t, c in tld_counter.most_common(12)],
        "anchors_summary": sorted(anchor_agg.values(), key=lambda x: -x["count"])[:50],
        "backlinks": backlinks,
        "rows": sorted(dom_agg.values(), key=lambda x: (-x["score"], -x["backlinks_count"], x["domain"])),
    }

    con = _sqlite()
    try:
        con.execute(
            "INSERT OR REPLACE INTO dfs_cache (cache_key, target, source, created_at, cost, payload_json) VALUES (?, ?, ?, ?, ?, ?)",
            (cache_key, domain, src_label, time.time(), round(c1 + c2, 6), json.dumps(payload)),
        )
        con.commit()
    finally:
        con.close()
    return _attach_meta(domain, payload)


# ---- Common Crawl Local 1.66B Graph ----

def query_commoncrawl_internal(domain: str, limit: int, scope: str) -> dict:
    mode, has_ranks = detect_storage()
    if mode == "missing":
        raise HTTPException(status_code=503, detail="Parquet database missing. Run build_buckets.py or import a CSV.")

    scope = "subdomains" if scope == "subdomains" else "exact"
    limit = max(50, min(10_000, int(limit)))
    rev = reverse_domain(domain)
    v_path = VERTICES_FILE.as_posix()
    r_path = RANKS_FILE.as_posix()

    t0 = time.time()
    con = make_con()
    try:
        if scope == "exact":
            targets = con.execute(
                f"SELECT id, rev_domain, COALESCE(num_hosts, 0) FROM '{v_path}' WHERE rev_domain = ? LIMIT 1",
                [rev],
            ).fetchall()
        else:
            targets = con.execute(
                f"""
                SELECT id, rev_domain, COALESCE(num_hosts, 0) AS nh
                FROM '{v_path}'
                WHERE rev_domain = ? OR starts_with(rev_domain, ?)
                ORDER BY nh DESC LIMIT 50
                """,
                [rev, rev + "."],
            ).fetchall()

        if not targets:
            res = {
                "domain": domain, "rev_domain": rev, "found_in_graph": False, "scope": scope,
                "mode": mode, "source": "Common Crawl 1.66B", "has_ranks": has_ranks,
                "query_ms": round((time.time() - t0) * 1000),
                "summary": {
                    "score": None, "score_type": "AS" if has_ranks else "HS", "ur_score": None,
                    "referring_domains": 0, "ref_delta_pct": None,
                    "total_backlinks": None, "bl_delta_pct": None,
                    "dofollow_pct": None, "dofollow_backlinks": 0, "nofollow_backlinks": 0,
                    "broken_backlinks": 0, "spam_score": None, "num_hosts": 0, "pr_pos": None,
                    "note": "Domain not found in cc-main-2026-sep-oct-nov snapshot",
                },
                "total_referring": 0, "total_backlinks": None, "pool_scanned": 0,
                "is_exact_rank": True, "limit": limit,
                "scale_buckets": {"1": 0, "2-9": 0, "10-99": 0, "100-999": 0, "1000+": 0},
                "scale_label": "Referring Domain Scale (by num_hosts)",
                "tld_breakdown": [], "anchors_summary": [], "backlinks": [], "rows": [],
            }
            return _attach_meta(domain, res)

        target_ids = [int(r[0]) for r in targets]
        root_row = next((r for r in targets if r[1] == rev), targets[0])
        target_hosts = int(root_row[2]) if scope == "exact" else sum(int(r[2]) for r in targets)

        target_as, target_pr_pos = None, None
        if has_ranks:
            rr = con.execute(f"SELECT as_score, pr_pos FROM '{r_path}' WHERE rev_domain = ? LIMIT 1", [rev]).fetchone()
            if rr:
                target_as = int(rr[0]) if rr[0] is not None else None
                target_pr_pos = int(rr[1]) if rr[1] is not None else None

        id_sql = ",".join(str(x) for x in target_ids)
        if mode == "buckets":
            by_bucket = {}
            for tid in target_ids:
                by_bucket.setdefault(tid % 64, []).append(tid)
            parts = []
            for b, tids in by_bucket.items():
                bp = BUCKET_DIR / f"b={b}"
                if bp.exists() and any(bp.glob("*.parquet")):
                    t_sql = ",".join(str(x) for x in tids)
                    parts.append(
                        f"SELECT DISTINCT from_id FROM '{bp.as_posix()}/*.parquet' "
                        f"WHERE to_id IN ({t_sql}) AND from_id NOT IN ({id_sql})"
                    )
            if parts:
                con.execute(f"CREATE TEMP TABLE inc AS SELECT DISTINCT from_id FROM ({' UNION ALL '.join(parts)})")
            else:
                con.execute("CREATE TEMP TABLE inc (from_id BIGINT)")
        else:
            con.execute(
                f"CREATE TEMP TABLE inc AS SELECT DISTINCT from_id FROM '{EDGES_DEMO_FILE.as_posix()}' "
                f"WHERE to_id IN ({id_sql}) AND from_id NOT IN ({id_sql})"
            )

        total_ref = int(con.execute("SELECT COUNT(*) FROM inc").fetchone()[0])
        is_exact = total_ref <= POOL_CAP
        pool_scanned = min(total_ref, POOL_CAP)
        rows = []

        if total_ref > 0:
            pool_sql = "SELECT from_id FROM inc" if is_exact else f"SELECT from_id FROM inc LIMIT {POOL_CAP}"
            if has_ranks:
                raw_rows = con.execute(
                    f"""
                    WITH p AS ({pool_sql})
                    SELECT v.rev_domain, COALESCE(v.num_hosts, 0) AS nh, r.as_score, r.pr_pos, r.hc_pos
                    FROM p
                    JOIN '{v_path}' v ON v.id = p.from_id
                    LEFT JOIN '{r_path}' r ON r.rev_domain = v.rev_domain
                    ORDER BY r.as_score DESC NULLS LAST, nh DESC, v.rev_domain ASC LIMIT {limit}
                    """
                ).fetchall()
            else:
                raw_rows = con.execute(
                    f"""
                    WITH p AS ({pool_sql})
                    SELECT v.rev_domain, COALESCE(v.num_hosts, 0) AS nh, NULL, NULL, NULL
                    FROM p
                    JOIN '{v_path}' v ON v.id = p.from_id
                    ORDER BY nh DESC, v.rev_domain ASC LIMIT {limit}
                    """
                ).fetchall()

            for rev_src, nh, as_val, pr_pos, hc_pos in raw_rows:
                if not rev_src:
                    continue
                src_dom = reverse_domain(rev_src)
                nh_i = int(nh)
                rows.append({
                    "domain": src_dom, "url": f"https://{src_dom}",
                    "score": int(as_val) if as_val is not None else host_scale_score(nh_i),
                    "score_type": "AS" if as_val is not None else "HS",
                    "ur": None, "num_hosts": nh_i, "tld": extract_tld(src_dom),
                    "backlinks_count": None, "dofollow_count": None,
                    "pr_pos": int(pr_pos) if pr_pos is not None else None,
                    "hc_pos": int(hc_pos) if hc_pos is not None else None,
                })

        scale_buckets = {"1": 0, "2-9": 0, "10-99": 0, "100-999": 0, "1000+": 0}
        tld_counter = Counter()
        for r in rows:
            nh = r["num_hosts"]
            k = "1" if nh <= 1 else ("2-9" if nh <= 9 else ("10-99" if nh <= 99 else ("100-999" if nh <= 999 else "1000+")))
            scale_buckets[k] += 1
            if r["tld"]:
                tld_counter[r["tld"]] += 1

        res = {
            "domain": domain, "rev_domain": rev, "found_in_graph": True, "scope": scope,
            "mode": mode, "source": "Common Crawl 1.66B" if mode == "buckets" else "Common Crawl Demo",
            "has_ranks": has_ranks, "query_ms": round((time.time() - t0) * 1000),
            "summary": {
                "score": target_as if (has_ranks and target_as is not None) else host_scale_score(target_hosts),
                "score_type": "AS" if (has_ranks and target_as is not None) else "HS",
                "ur_score": None,
                "referring_domains": total_ref, "ref_delta_pct": None,
                "total_backlinks": None, "bl_delta_pct": None,
                "dofollow_pct": None, "dofollow_backlinks": 0, "nofollow_backlinks": 0,
                "broken_backlinks": 0, "spam_score": None,
                "num_hosts": target_hosts, "pr_pos": target_pr_pos,
                "note": "Domain-level graph — verify pages live or import Ahrefs/Semrush CSV for page-level Backlinks & UR",
            },
            "total_referring": total_ref, "total_backlinks": None,
            "pool_scanned": pool_scanned, "is_exact_rank": is_exact, "limit": limit,
            "scale_buckets": scale_buckets,
            "scale_label": "Referring Domain Scale (by num_hosts)",
            "tld_breakdown": [{"tld": t, "count": c} for t, c in tld_counter.most_common(12)],
            "anchors_summary": [], "backlinks": [], "rows": rows,
        }
        return _attach_meta(domain, res)
    finally:
        con.close()


# ---- Safe Live HTML Verifier ----

def _is_safe_host(hostname: str) -> bool:
    if not hostname:
        return False
    try:
        infos = socket.getaddrinfo(hostname, None, type=socket.SOCK_STREAM)
    except OSError:
        return False
    if not infos:
        return False
    for info in infos:
        try:
            if not ipaddress.ip_address(info[4][0]).is_global:
                return False
        except ValueError:
            return False
    return True


def _decode_content(raw: bytes, enc: str) -> bytes:
    e = (enc or "").lower()
    if "gzip" in e:
        try:
            return zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(raw)
        except zlib.error:
            return raw
    if "deflate" in e:
        for wb in (zlib.MAX_WBITS, -zlib.MAX_WBITS):
            try:
                return zlib.decompressobj(wb).decompress(raw)
            except zlib.error:
                continue
    return raw


class _SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    max_redirections = 4

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        p = urlparse(newurl)
        if p.scheme not in ("http", "https") or not _is_safe_host(p.hostname or ""):
            raise urllib.error.URLError("Blocked unsafe redirect")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


class _LinkExtractor(HTMLParser):
    def __init__(self, base_url: str, target_domain: str):
        super().__init__(convert_charrefs=True)
        self.base_url = base_url
        self.target = target_domain.lower()
        self.in_title = False
        self.title_parts = []
        self.in_a = False
        self.curr_href = ""
        self.curr_rel = ""
        self.curr_text = []
        self.matches = []

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        if t == "title":
            self.in_title = True
        elif t == "a":
            amap = {k.lower(): (v or "") for k, v in attrs}
            href = amap.get("href", "").strip()
            if href:
                self.in_a, self.curr_href, self.curr_rel, self.curr_text = True, href, amap.get("rel", "").lower(), []

    def handle_data(self, data):
        if self.in_title:
            self.title_parts.append(data)
        if self.in_a:
            self.curr_text.append(data)

    def handle_endtag(self, tag):
        t = tag.lower()
        if t == "title":
            self.in_title = False
        elif t == "a" and self.in_a:
            abs_url = urljoin(self.base_url, self.curr_href)
            host = (urlparse(abs_url).hostname or "").lower().strip(".")
            if host == self.target or host.endswith("." + self.target):
                rel = set(self.curr_rel.split())
                ltype = "sponsored" if "sponsored" in rel else ("ugc" if "ugc" in rel else ("nofollow" if "nofollow" in rel else "dofollow"))
                anchor = re.sub(r"\s+", " ", "".join(self.curr_text)).strip()[:180]
                self.matches.append({"target_url": abs_url[:300], "anchor_text": anchor or "(image / empty)", "link_type": ltype})
            self.in_a = False

    @property
    def title(self) -> str:
        return re.sub(r"\s+", " ", "".join(self.title_parts)).strip()[:140]


def _verify_single_domain(src_domain: str, target_domain: str) -> dict:
    clean_src = normalize_domain(src_domain)
    if not clean_src or not DOMAIN_RE.match(clean_src):
        return {"domain": src_domain, "status": "error", "http_status": 0, "note": "Invalid domain"}
    if not _is_safe_host(clean_src):
        return {"domain": clean_src, "status": "unreachable", "http_status": 0, "note": "Unresolvable host"}

    opener = urllib.request.build_opener(_SafeRedirectHandler)
    headers = {"User-Agent": "Mozilla/5.0 (compatible; BacklinkExplorerLocal/2.0)", "Accept-Encoding": "gzip, deflate"}
    last_err = ""
    for scheme in ("https", "http"):
        url = f"{scheme}://{clean_src}/"
        try:
            with opener.open(urllib.request.Request(url, headers=headers), timeout=6) as resp:
                code = int(resp.getcode() or 200)
                final_url = resp.geturl() or url
                ctype = resp.headers.get("Content-Type", "")
                raw = _decode_content(resp.read(262_144), resp.headers.get("Content-Encoding", ""))
                if "html" not in ctype.lower() and b"<a" not in raw.lower():
                    return {"domain": clean_src, "status": "not_on_homepage", "http_status": code, "verified_url": final_url, "page_title": "", "note": "Non-HTML"}
                m = re.search(r"charset=([\w-]+)", ctype, re.I)
                try:
                    html = raw.decode(m.group(1) if m else "utf-8", errors="replace")
                except LookupError:
                    html = raw.decode("utf-8", errors="replace")
                parser = _LinkExtractor(final_url, target_domain)
                parser.feed(html)
                if parser.matches:
                    best = next((x for x in parser.matches if x["link_type"] == "dofollow"), parser.matches[0])
                    return {
                        "domain": clean_src, "status": "live", "http_status": code,
                        "verified_url": final_url, "page_title": parser.title,
                        "target_url": best["target_url"], "anchor_text": best["anchor_text"],
                        "link_type": best["link_type"], "links_found": len(parser.matches),
                        "note": f"{len(parser.matches)} link(s) on homepage",
                    }
                return {
                    "domain": clean_src, "status": "not_on_homepage", "http_status": code,
                    "verified_url": final_url, "page_title": parser.title,
                    "note": "Link may be on an inner page",
                }
        except urllib.error.HTTPError as he:
            return {"domain": clean_src, "status": "error", "http_status": int(he.code), "verified_url": url, "note": f"HTTP {he.code}"}
        except Exception as exc:
            last_err = str(exc)
    return {"domain": clean_src, "status": "unreachable", "http_status": 0, "note": last_err[:70] or "Connection failed"}


# ---- Pydantic Schemas ----

class VerifyRequest(BaseModel):
    target_domain: str
    domains: list[str]


class ImportRequest(BaseModel):
    domain: str
    source_hint: str = "auto"
    filename: str = "backlinks.csv"
    csv_text: str


class SnapshotRequest(BaseModel):
    domain: str
    provider: str = "Ahrefs"
    recorded_at: Optional[str] = None
    dr: Optional[int] = None
    ur: Optional[int] = None
    referring_domains: Optional[int] = None
    total_backlinks: Optional[int] = None
    dofollow_pct: Optional[float] = None
    notes: str = ""


# ---- API Routes ----

@app.get("/")
def serve_home():
    idx = STATIC_DIR / "index.html"
    if not idx.exists():
        raise HTTPException(status_code=404, detail="static/index.html missing")
    return FileResponse(idx, headers={"Cache-Control": "no-store"})


@app.get("/favicon.ico")
def favicon():
    return Response(status_code=204)


@app.get("/api/health")
def health():
    return get_health_info()


@app.get("/api/backlinks")
def get_backlinks(
    domain: str = Query(..., min_length=1),
    limit: int = Query(1500, ge=50, le=10000),
    scope: str = Query("exact"),
    source: str = Query("auto"),
    import_id: Optional[int] = Query(None),
):
    clean = normalize_domain(domain)
    if not clean or not DOMAIN_RE.match(clean):
        raise HTTPException(status_code=400, detail="Enter a valid domain (e.g. rankorra.com).")

    src = source.lower().strip()
    if src == "import":
        return _build_import_response(clean, import_id, limit)
    if src == "dfs_live":
        return query_dataforseo_internal(clean, limit, scope, use_sandbox=False)
    if src == "dfs_sandbox":
        return query_dataforseo_internal(clean, limit, scope, use_sandbox=True)
    if src == "cc":
        return query_commoncrawl_internal(clean, limit, scope)

    # Auto mode: prefer imported CSV for this domain if present, else free 1.66B Common Crawl
    imps, _ = _get_domain_meta(clean)
    if imps:
        return _build_import_response(clean, imps[0]["id"], limit)
    return query_commoncrawl_internal(clean, limit, scope)


@app.post("/api/import")
def import_csv(payload: ImportRequest):
    clean = normalize_domain(payload.domain)
    if not clean or not DOMAIN_RE.match(clean):
        raise HTTPException(status_code=400, detail="Enter a valid target domain before importing.")
    if len(payload.csv_text) > 15_000_000:
        raise HTTPException(status_code=400, detail="CSV too large (max ~15 MB).")

    source_name, items = _parse_import_csv(payload.csv_text, payload.source_hint)
    uniq_doms = len({x["domain_from"] for x in items})
    df_c = sum(1 for x in items if x["link_type"] == "dofollow")
    known_c = sum(1 for x in items if x["link_type"] in ("dofollow", "nofollow", "ugc", "sponsored"))
    df_pct = round((df_c / known_c) * 100, 1) if known_c > 0 else None
    now_iso = datetime.now(timezone.utc).isoformat()

    con = _sqlite()
    try:
        cur = con.execute(
            "INSERT INTO csv_imports (domain, source_name, filename, uploaded_at, row_count, ref_domains, dofollow_pct) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (clean, source_name, payload.filename[:120], now_iso, len(items), uniq_doms, df_pct),
        )
        imp_id = cur.lastrowid
        con.executemany(
            """
            INSERT INTO imported_backlinks
            (import_id, domain_from, url_from, page_title, url_to, anchor, link_type, dr, ur, http_status, first_seen, last_seen, tld)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (imp_id, x["domain_from"], x["url_from"], x["page_title"], x["url_to"], x["anchor"],
                 x["link_type"], x["dr"], x["ur"], x["http_status"], x["first_seen"], x["last_seen"], x["tld"])
                for x in items
            ],
        )
        # Auto-log a dated metric snapshot for trend delta tracking
        con.execute(
            "INSERT INTO metric_snapshots (domain, provider, recorded_at, referring_domains, total_backlinks, dofollow_pct, notes) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (clean, source_name, now_iso[:10], uniq_doms, len(items), df_pct, f"From {payload.filename[:60]}"),
        )
        con.commit()
    finally:
        con.close()

    return {"ok": True, "import_id": imp_id, "source_name": source_name, "row_count": len(items), "ref_domains": uniq_doms}


@app.delete("/api/imports/{import_id}")
def delete_import(import_id: int):
    con = _sqlite()
    try:
        con.execute("DELETE FROM imported_backlinks WHERE import_id = ?", (import_id,))
        con.execute("DELETE FROM csv_imports WHERE id = ?", (import_id,))
        con.commit()
    finally:
        con.close()
    return {"ok": True}


@app.post("/api/snapshot")
def save_snapshot(payload: SnapshotRequest):
    clean = normalize_domain(payload.domain)
    if not clean or not DOMAIN_RE.match(clean):
        raise HTTPException(status_code=400, detail="Enter a valid target domain.")
    rec_date = (payload.recorded_at or datetime.now(timezone.utc).strftime("%Y-%m-%d"))[:10]
    provider = (payload.provider or "Manual").strip()[:40]
    con = _sqlite()
    try:
        cur = con.execute(
            """
            INSERT INTO metric_snapshots
            (domain, provider, recorded_at, dr, ur, referring_domains, total_backlinks, dofollow_pct, notes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (clean, provider, rec_date, payload.dr, payload.ur, payload.referring_domains,
             payload.total_backlinks, payload.dofollow_pct, (payload.notes or "")[:200]),
        )
        con.commit()
        sid = cur.lastrowid
    finally:
        con.close()
    return {"ok": True, "id": sid}


@app.delete("/api/snapshots/{snap_id}")
def delete_snapshot(snap_id: int):
    con = _sqlite()
    try:
        con.execute("DELETE FROM metric_snapshots WHERE id = ?", (snap_id,))
        con.commit()
    finally:
        con.close()
    return {"ok": True}


@app.get("/api/export")
def export_csv(
    domain: str = Query(..., min_length=1),
    limit: int = Query(1500, ge=50, le=10000),
    scope: str = Query("exact"),
    source: str = Query("auto"),
):
    res = get_backlinks(domain=domain, limit=limit, scope=scope, source=source, import_id=None)
    buf = io.StringIO()
    w = csv.writer(buf)
    if res.get("backlinks"):
        w.writerow(["domain_from", "url_from", "page_title", "url_to", "anchor", "link_type", "dr", "ur", "http_status", "first_seen", "last_seen", "source"])
        for b in res["backlinks"]:
            w.writerow([
                csv_safe(b["domain_from"]), csv_safe(b["url_from"]), csv_safe(b["page_title"]),
                csv_safe(b["url_to"]), csv_safe(b["anchor"]), b["link_type"],
                b["dr"] if b["dr"] is not None else "", b["ur"] if b["ur"] is not None else "",
                b["http_status"] or "", b["first_seen"], b["last_seen"], csv_safe(b["source"]),
            ])
    else:
        w.writerow(["referring_domain", "url", "score", "score_type", "num_hosts", "tld", "pr_pos", "hc_pos"])
        for r in res["rows"]:
            w.writerow([
                csv_safe(r["domain"]), csv_safe(r["url"]), r["score"], r["score_type"],
                r["num_hosts"], csv_safe(r["tld"]), r["pr_pos"] or "", r["hc_pos"] or "",
            ])
    buf.seek(0)
    fname = f"{res['domain'].replace('.', '_')}_backlinks.csv"
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.post("/api/verify")
def verify_links(payload: VerifyRequest):
    target = normalize_domain(payload.target_domain)
    if not target or not DOMAIN_RE.match(target):
        raise HTTPException(status_code=400, detail="Invalid target_domain")
    unique_domains = list(dict.fromkeys([d.strip() for d in payload.domains if d and d.strip()]))[:50]
    if not unique_domains:
        return {"target_domain": target, "results": []}
    results = []
    with ThreadPoolExecutor(max_workers=10) as pool:
        fmap = {pool.submit(_verify_single_domain, d, target): d for d in unique_domains}
        for fut in as_completed(fmap):
            try:
                results.append(fut.result())
            except Exception as exc:
                results.append({"domain": fmap[fut], "status": "error", "http_status": 0, "note": str(exc)[:70]})
    return {"target_domain": target, "results": results}