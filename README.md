# Slurpini Wine Pipeline

Data pipeline that helps Slurpini (importer of Italian wines) pre-select wine producers
using Vivino data: quality, region and consumer preferences.

**Status:** crawler done; transform, validation and `run_pipeline.py` in progress.

## Quick start
```
pip install -r requirements.txt
copy .env.example .env        # Linux/macOS: cp .env.example .env
python -m crawler.vivino_crawler --max-pages 3
```
Output goes to `data/raw/run_id=<timestamp>/` (`curated.csv`, `raw_records.jsonl`, `rejects.jsonl`, `run_summary.json`).

## Tests
```
python -m pytest -q
```
