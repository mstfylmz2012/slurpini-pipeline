"""Extended Vivino crawler.

Improvements over the original script:
  * async requests with a concurrency limit and a delay between calls (rate limiting)
  * retry with exponential backoff on timeouts, HTTP 429/5xx and invalid JSON
  * safe nested field access (no KeyError), 41 attributes instead of 6
  * record validation: invalid records go to rejects.jsonl instead of crashing the run
  * incremental runs: vintage ids already collected are skipped (state file)
  * raw records are stored untouched (bronze layer) next to a flat curated CSV
  * logging to console and file, run_summary.json for health monitoring
  * all parameters configurable through .env (see config.py)

Run:  python -m crawler.vivino_crawler [--full-refresh] [--max-pages N]
"""
import argparse
import asyncio
import csv
import json
import logging
import math
import sys
from datetime import datetime, timezone
from pathlib import Path

import httpx

from crawler.config import Config

log = logging.getLogger("vivino_crawler")

# flat column name -> path inside one explore record
FIELD_MAP = {
    # identity
    "vintage_id": ("vintage", "id"),
    "name": ("vintage", "name"),
    "wine_id": ("vintage", "wine", "id"),
    "wine_name": ("vintage", "wine", "name"),
    "year": ("vintage", "year"),
    "vintage_type": ("vintage", "wine", "vintage_type"),
    # producer
    "winery_id": ("vintage", "wine", "winery", "id"),
    "winery_name": ("vintage", "wine", "winery", "name"),
    # location
    "region_id": ("vintage", "wine", "region", "id"),
    "region_name": ("vintage", "wine", "region", "name"),
    "region_name_en": ("vintage", "wine", "region", "name_en"),
    "country_code": ("vintage", "wine", "region", "country", "code"),
    "country_name": ("vintage", "wine", "region", "country", "name"),
    # type and style
    "type_id": ("vintage", "wine", "type_id"),
    "style_name": ("vintage", "wine", "style", "name"),
    "style_regional_name": ("vintage", "wine", "style", "regional_name"),
    "style_varietal_name": ("vintage", "wine", "style", "varietal_name"),
    "style_body": ("vintage", "wine", "style", "body"),
    "style_body_description": ("vintage", "wine", "style", "body_description"),
    "style_acidity_description": ("vintage", "wine", "style", "acidity_description"),
    "style_grapes": ("vintage", "wine", "style", "grapes"),        # JSON string
    # ratings
    "ratings_average": ("vintage", "statistics", "ratings_average"),
    "ratings_count": ("vintage", "statistics", "ratings_count"),
    "wine_ratings_average": ("vintage", "statistics", "wine_ratings_average"),
    "wine_ratings_count": ("vintage", "statistics", "wine_ratings_count"),
    "labels_count": ("vintage", "statistics", "labels_count"),
    # price
    "price_amount": ("price", "amount"),
    "price_discounted_from": ("price", "discounted_from"),
    "price_discount_percent": ("price", "discount_percent"),
    "bottle_volume_ml": ("price", "bottle_type", "volume_ml"),
    "bottle_quantity": ("price", "bottle_quantity"),
    "merchant_id": ("price", "merchant_id"),
    # taste
    "taste_acidity": ("vintage", "wine", "taste", "structure", "acidity"),
    "taste_tannin": ("vintage", "wine", "taste", "structure", "tannin"),
    "taste_sweetness": ("vintage", "wine", "taste", "structure", "sweetness"),
    "taste_intensity": ("vintage", "wine", "taste", "structure", "intensity"),
    "taste_fizziness": ("vintage", "wine", "taste", "structure", "fizziness"),
    "taste_structure_count": ("vintage", "wine", "taste", "structure", "user_structure_count"),
    "taste_flavor": ("vintage", "wine", "taste", "flavor"),        # JSON string
    # sustainability
    "is_natural": ("vintage", "wine", "is_natural"),
}
REQUIRED = ("vintage_id", "winery_name", "country_code", "ratings_average", "ratings_count", "price_amount")


class RetryableError(Exception):
    def __init__(self, message: str, retry_after: float = 0.0):
        super().__init__(message)
        self.retry_after = retry_after


def get(d, *keys, default=None):
    """Safe nested lookup: returns default when any step is missing."""
    for k in keys:
        if not isinstance(d, dict):
            return default
        d = d.get(k)
        if d is None:
            return default
    return d


def flatten(record: dict) -> dict:
    out = {}
    for name, path in FIELD_MAP.items():
        value = get(record, *path)
        if isinstance(value, (list, dict)):
            value = json.dumps(value, ensure_ascii=False)
        out[name] = value
    return out


def validate(flat: dict) -> list:
    """Return a list of problems; empty list means the record is valid."""
    problems = [f"missing:{f}" for f in REQUIRED if flat.get(f) in (None, "")]
    for f in ("ratings_average", "ratings_count", "price_amount"):
        v = flat.get(f)
        if v not in (None, "") and not isinstance(v, (int, float)):
            problems.append(f"not_numeric:{f}")
    if isinstance(flat.get("ratings_average"), (int, float)) and not 0 <= flat["ratings_average"] <= 5:
        problems.append("rating_out_of_range")
    if isinstance(flat.get("price_amount"), (int, float)) and flat["price_amount"] <= 0:
        problems.append("price_not_positive")
    return problems


def load_state(path: Path) -> set:
    if path.exists():
        try:
            return set(json.loads(path.read_text(encoding="utf-8")))
        except (json.JSONDecodeError, OSError) as e:
            log.warning("State file unreadable (%s); starting without state", e)
    return set()


def save_state(path: Path, ids: set) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(sorted(ids)), encoding="utf-8")
    tmp.replace(path)   # atomic: a crash never leaves a half-written state file


def build_params(cfg: Config, page: int) -> dict:
    params = {
        "country_code": cfg.market_country,
        "currency_code": cfg.currency,
        "grape_filter": "varietal",
        "min_rating": cfg.min_rating,
        "order_by": cfg.order_by,
        "order": cfg.order,
        "price_range_min": cfg.price_min,
        "price_range_max": cfg.price_max,
        "page": page,
    }
    params.update(cfg.extra_params)
    return params


async def fetch_page(client: httpx.AsyncClient, cfg: Config, sem: asyncio.Semaphore, page: int):
    """Fetch one page with retry/backoff. Returns parsed JSON or None when all attempts fail."""
    for attempt in range(1, cfg.max_retries + 1):
        try:
            async with sem:
                resp = await client.get(cfg.base_url, params=build_params(cfg, page))
                await asyncio.sleep(cfg.request_delay)   # rate limit: slot stays busy
            if resp.status_code == 429 or resp.status_code >= 500:
                raise RetryableError(f"HTTP {resp.status_code}", float(resp.headers.get("Retry-After") or 0))
            resp.raise_for_status()                      # other 4xx: not retried
            return resp.json()                           # ValueError on invalid JSON -> retried
        except httpx.HTTPStatusError as e:
            log.error("Page %s: HTTP %s, not retrying", page, e.response.status_code)
            return None
        except (httpx.TransportError, RetryableError, ValueError) as e:
            wait = max(cfg.backoff_base ** attempt, getattr(e, "retry_after", 0.0))
            log.warning("Page %s attempt %s/%s failed: %s; waiting %.1fs",
                        page, attempt, cfg.max_retries, e, wait)
            if attempt < cfg.max_retries:
                await asyncio.sleep(wait)
    log.error("Page %s: giving up after %s attempts", page, cfg.max_retries)
    return None


def records_of(payload) -> list:
    recs = get(payload or {}, "explore_vintage", "records", default=[])
    return recs if isinstance(recs, list) else []


async def crawl(cfg: Config, full_refresh: bool = False, client: httpx.AsyncClient = None) -> dict:
    started = datetime.now(timezone.utc)
    run_id = started.strftime("%Y%m%dT%H%M%S")
    own_client = client is None
    if own_client:
        client = httpx.AsyncClient(timeout=cfg.timeout, headers={"User-Agent": cfg.user_agent})
    stats = {"run_id": run_id, "pages_requested": 0, "pages_failed": 0, "records_seen": 0,
             "records_new": 0, "records_skipped_known": 0, "records_rejected": 0, "status": "ok",
             "country_counts": {}}
    seen = set() if full_refresh else load_state(cfg.state_file)
    sem = asyncio.Semaphore(cfg.concurrency)
    try:
        first = await fetch_page(client, cfg, sem, 1)
        stats["pages_requested"] = 1
        first_records = records_of(first)
        if not first_records:
            log.error("No records on page 1 (blocked, wrong filter or API change?)")
            stats["pages_failed"] = 1
            stats["status"] = "failed"
            return stats
        matched = get(first, "explore_vintage", "records_matched", default=len(first_records))
        page_size = len(first_records)          # real page size, not assumed
        total_pages = min(math.ceil(matched / page_size), cfg.max_pages)
        log.info("Matched %s wines, page size %s, fetching %s pages", matched, page_size, total_pages)

        results = {1: first}
        if total_pages > 1:
            pages = list(range(2, total_pages + 1))
            fetched = await asyncio.gather(*(fetch_page(client, cfg, sem, p) for p in pages))
            results.update(dict(zip(pages, fetched)))
            stats["pages_requested"] += len(pages)

        out_dir = cfg.raw_dir / f"run_id={run_id}"
        out_dir.mkdir(parents=True, exist_ok=True)
        with open(out_dir / "raw_records.jsonl", "w", encoding="utf-8") as raw_f, \
             open(out_dir / "curated.csv", "w", encoding="utf-8-sig", newline="") as cur_f, \
             open(out_dir / "rejects.jsonl", "w", encoding="utf-8") as rej_f:
            writer = csv.DictWriter(cur_f, fieldnames=list(FIELD_MAP))
            writer.writeheader()
            for page in sorted(results):
                payload = results[page]
                if payload is None:
                    stats["pages_failed"] += 1
                    continue
                recs = records_of(payload)
                if not recs:
                    log.warning("Page %s returned no records", page)
                for rec in recs:
                    stats["records_seen"] += 1
                    flat = flatten(rec)
                    problems = validate(flat)
                    if problems:
                        stats["records_rejected"] += 1
                        rej_f.write(json.dumps({"page": page, "problems": problems, "record": rec},
                                               ensure_ascii=False) + "\n")
                        continue
                    vid = flat["vintage_id"]
                    if vid in seen:
                        stats["records_skipped_known"] += 1
                        continue
                    seen.add(vid)
                    stats["records_new"] += 1
                    cc = flat["country_code"]
                    stats["country_counts"][cc] = stats["country_counts"].get(cc, 0) + 1
                    raw_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    writer.writerow(flat)

        save_state(cfg.state_file, seen)        # only after output is written
        if cfg.extra_params and set(stats["country_counts"]) - {"it"}:
            log.warning("Country filter had no effect, got %s. Set ITALY_ONLY=false and filter Italy later.", stats["country_counts"])
        if stats["pages_failed"]:
            stats["status"] = "partial"
        return stats
    finally:
        stats["finished_at"] = datetime.now(timezone.utc).isoformat()
        stats["started_at"] = started.isoformat()
        run_dir = cfg.raw_dir / f"run_id={run_id}"
        if run_dir.exists():
            (run_dir / "run_summary.json").write_text(json.dumps(stats, indent=2), encoding="utf-8")
        log.info("Run summary: %s", json.dumps(stats))
        if own_client:
            await client.aclose()


def setup_logging(cfg: Config, level: str) -> None:
    cfg.log_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(cfg.log_dir / "crawler.log", encoding="utf-8")],
    )


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Vivino crawler")
    ap.add_argument("--full-refresh", action="store_true", help="ignore state, re-collect everything")
    ap.add_argument("--max-pages", type=int, help="override MAX_PAGES")
    ap.add_argument("--log-level", default="INFO")
    args = ap.parse_args(argv)
    cfg = Config.from_env()
    if args.max_pages:
        cfg = Config(**{**cfg.__dict__, "max_pages": args.max_pages})
    setup_logging(cfg, args.log_level)
    stats = asyncio.run(crawl(cfg, full_refresh=args.full_refresh))
    return 0 if stats["status"] == "ok" else 1     # non-zero exit lets cron/Airflow flag the failure


if __name__ == "__main__":
    sys.exit(main())
