# CC Backlinks

Free, local-only backlink and referring-domain explorer backed by DuckDB, FastAPI, and a 64-bucket Common Crawl domain graph.

## Setup (Windows / venv)

1. Create and activate the virtual environment, then install packages from `requirements.txt`.
2. Place Common Crawl `vertices.txt.gz` and `edges.txt.gz` under `raw/`.
3. Build the 64-bucket graph:
   ```powershell
   $env:TEMP = "D:\cc-backlinks\tmp"
   python build_buckets.py