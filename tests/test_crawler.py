"""Offline tests for the crawler: a fake Vivino API (httpx.MockTransport), no internet needed."""
import asyncio
import csv
import json

import httpx

from crawler.config import Config
from crawler.vivino_crawler import FIELD_MAP, crawl

PAGE_SIZE = 100


def make_record(i: int) -> dict:
    """Build a nested explore record using the same paths the crawler reads."""
    rec = {}
    values = {"vintage_id": i, "winery_name": f"Winery {i % 7}", "country_code": "it",
              "ratings_average": 4.0, "ratings_count": 1000 + i, "price_amount": 10.0 + i}
    for name, path in FIELD_MAP.items():
        d = rec
        for key in path[:-1]:
            d = d.setdefault(key, {})
        d[path[-1]] = values.get(name, f"{name}-{i}")
    return rec


def fake_api(total=250, fail_once=None, always_fail=None, records=None):
    calls = {}
    records = records if records is not None else [make_record(i) for i in range(total)]

    def handler(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params["page"])
        calls[page] = calls.get(page, 0) + 1
        if always_fail == page:
            return httpx.Response(500)
        if fail_once == page and calls[page] == 1:
            return httpx.Response(429, headers={"Retry-After": "0"})
        chunk = records[(page - 1) * PAGE_SIZE: page * PAGE_SIZE]
        return httpx.Response(200, json={"explore_vintage": {"records": chunk, "records_matched": len(records)}})

    return handler, calls


def cfg_for(tmp_path, **kw):
    return Config(raw_dir=tmp_path / "raw", state_file=tmp_path / "state.json", log_dir=tmp_path / "logs",
                  request_delay=0, backoff_base=0, max_retries=3, **kw)


def run(cfg, handler, **kw):
    async def _go():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await crawl(cfg, client=client, **kw)
    return asyncio.run(_go())


def read_curated(cfg, stats):
    with open(cfg.raw_dir / f"run_id={stats['run_id']}" / "curated.csv", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def test_collects_all_pages_and_all_attributes(tmp_path):
    cfg = cfg_for(tmp_path)
    handler, _ = fake_api(250)
    stats = run(cfg, handler)
    rows = read_curated(cfg, stats)
    assert stats["status"] == "ok" and stats["records_new"] == 250 and len(rows) == 250
    assert len(rows[0]) == len(FIELD_MAP) >= 40          # far more than the original 6 columns


def test_retry_after_429(tmp_path):
    cfg = cfg_for(tmp_path)
    handler, calls = fake_api(250, fail_once=2)
    stats = run(cfg, handler)
    assert calls[2] == 2 and stats["records_new"] == 250 and stats["pages_failed"] == 0


def test_incremental_second_run_collects_nothing_new(tmp_path):
    cfg = cfg_for(tmp_path)
    handler, _ = fake_api(250)
    run(cfg, handler)
    second = run(cfg, handler)
    assert second["records_new"] == 0 and second["records_skipped_known"] == 250
    third = run(cfg, handler, full_refresh=True)
    assert third["records_new"] == 250


def test_invalid_records_are_rejected_not_fatal(tmp_path):
    cfg = cfg_for(tmp_path)
    recs = [make_record(i) for i in range(10)]
    del recs[3]["price"]                                   # missing price
    recs[4]["vintage"]["statistics"]["ratings_average"] = "n/a"   # wrong type
    handler, _ = fake_api(records=recs)
    stats = run(cfg, handler)
    assert stats["records_rejected"] == 2 and stats["records_new"] == 8


def test_empty_response_does_not_crash(tmp_path):
    cfg = cfg_for(tmp_path)
    handler, _ = fake_api(records=[])
    stats = run(cfg, handler)
    assert stats["status"] == "failed"


def test_failed_page_is_reported_and_recovered_next_run(tmp_path):
    cfg = cfg_for(tmp_path)
    bad, _ = fake_api(250, always_fail=3)
    partial = run(cfg, bad)
    assert partial["status"] == "partial" and partial["records_new"] == 200
    good, _ = fake_api(250)
    recovered = run(cfg, good)
    assert recovered["records_new"] == 50 and recovered["status"] == "ok"
