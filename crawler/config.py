"""Crawler configuration. All values can be overridden via environment variables or a .env file."""
import json
import os
from dataclasses import dataclass, field
from pathlib import Path

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # python-dotenv is optional
    pass


ITALY_ONLY = os.getenv("ITALY_ONLY", "true").lower() in ("1", "true", "yes")


@dataclass(frozen=True)
class Config:
    base_url: str = "https://www.vivino.com/api/explore/explore"
    market_country: str = "NL"          # market the ratings/prices are shown for
    currency: str = "EUR"
    order_by: str = "ratings_count"
    order: str = "desc"
    min_rating: str = "1"
    price_min: str = "1"
    price_max: str = "1000"
    # Extra query params as JSON, e.g. {"country_codes[]": "it"}. UNVERIFIED parameter
    # name: test it and check the country distribution of the output.
    extra_params: dict = field(default_factory=lambda: {"country_codes[]": "it"} if ITALY_ONLY else {})
    max_pages: int = 50
    concurrency: int = 1                # parallel requests (keep low to avoid blocking)
    request_delay: float = 2.0          # seconds each request slot waits after a call
    timeout: float = 30.0
    max_retries: int = 4
    backoff_base: float = 2.0           # wait = backoff_base ** attempt seconds
    raw_dir: Path = Path("data/raw")
    state_file: Path = Path("data/state/seen_vintage_ids.json")
    log_dir: Path = Path("logs")
    user_agent: str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:66.0) Gecko/20100101 Firefox/66.0"

    @classmethod
    def from_env(cls) -> "Config":
        e = os.getenv
        return cls(
            base_url=e("VIVINO_BASE_URL", cls.base_url),
            market_country=e("MARKET_COUNTRY", cls.market_country),
            currency=e("CURRENCY", cls.currency),
            order_by=e("ORDER_BY", cls.order_by),
            order=e("ORDER", cls.order),
            min_rating=e("MIN_RATING", cls.min_rating),
            price_min=e("PRICE_MIN", cls.price_min),
            price_max=e("PRICE_MAX", cls.price_max),
            extra_params=json.loads(e("EXTRA_PARAMS")) if e("EXTRA_PARAMS") else cls().extra_params,
            max_pages=int(e("MAX_PAGES", cls.max_pages)),
            concurrency=int(e("CONCURRENCY", cls.concurrency)),
            request_delay=float(e("REQUEST_DELAY", cls.request_delay)),
            timeout=float(e("REQUEST_TIMEOUT", cls.timeout)),
            max_retries=int(e("MAX_RETRIES", cls.max_retries)),
            backoff_base=float(e("BACKOFF_BASE", cls.backoff_base)),
            raw_dir=Path(e("RAW_DIR", str(cls.raw_dir))),
            state_file=Path(e("STATE_FILE", str(cls.state_file))),
            log_dir=Path(e("LOG_DIR", str(cls.log_dir))),
            user_agent=e("USER_AGENT", cls.user_agent),
        )
