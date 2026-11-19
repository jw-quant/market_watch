# src/prices/polygon_client.py
# Price fetching for market_watch — delegates to src-core's PolygonClient.
#
# This used to be a standalone reimplementation of the same fetch/cache
# logic (its own fetch_initial/fetch_recent_ohlc/fetch_range_ohlc, forward-
# only extend, hardcoded DEFAULT_INIT_START). Migrated to src-core's
# consolidated fetch_range_many so both repos share one implementation,
# including the backfill-aware fetch_range() and the cheaper forward-extend
# that doesn't refetch dividends / recompute adjustment for the whole file
# on every update.

from datetime import date
from typing import Optional, Iterable

from src.market import fetch_range_many
from src.utility.constant import SMF_TICKERS, PRICES_DIR


def save_universe_excel(tickers: Optional[Iterable[str]] = None, market_date: Optional[date] = None):
    """
    For each ticker:
      - If CSV missing or doesn't cover the default lookback: backfill.
      - Else: extend forward to market_date.
    Returns: dict {TICKER: {"mode": "init"|"update"|"noop"|"err", "rows": int, "range": str}}
    """
    tickers = list(tickers) if tickers is not None else list(SMF_TICKERS)
    return fetch_range_many(tickers, data_dir=PRICES_DIR, market_date=market_date)


if __name__ == "__main__":
    save_universe_excel()
