SECTOR_TICKER_NAME_MAP = {
    "SPY": "S&P 500",
    "QQQ": "Nasdaq",
    "GLD": "Gold",
    "USO": "Oil",
    "TLT": "Long Treasuries",
    "LQD": "Investment Grade Credit",
    "HYG": "High Yield Credit",
    "UUP": "US Dollar",
    "IBIT": "Bitcoin",
    "SMH": "Chips",
    "XLF": "Financials",
    "XLE": "Energy",
    "VXX": "VIX"
}

# cfg.py content moved here
import json
from pathlib import Path
import os

from src.util.env import load_env
from src.util.paths import data_path

load_env()  # C:/repos/.secrets/common.env -> market_watch.env -> ./.env

ROOT_DIR = Path(__file__).resolve().parents[2]  # market_watch/ repo root
PROJECT = "market_watch"

# ---- Ticker universe ----
# Curated part (benchmark, core, blocked) is config, kept in git:
UNIVERSE_CONFIG_PATH = ROOT_DIR / "config" / "universe.json"
EXCLUSION_PATH = ROOT_DIR / "config" / "dynamic_exclusions.txt"   # optional, one ticker per line
# Dynamic part (hot, candidates) is state, rewritten daily by src/reddit/wisdomprocess.py:
UNIVERSE_DIR = data_path(PROJECT, "interim", "universe")
UNIVERSE_STATE_PATH = UNIVERSE_DIR / "universe_state.json"
TICKER_STATE_PATH = UNIVERSE_DIR / "ticker_state.csv"


def _read_json(path: Path) -> dict:
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as f:
        out = json.load(f)
    if not isinstance(out, dict):
        raise ValueError(f"Expected a JSON object: {path}")
    return out


def _load_tickers_config() -> dict:
    """Curated config merged with the latest dynamic state."""
    if not UNIVERSE_CONFIG_PATH.exists():
        raise FileNotFoundError(f"Ticker config not found: {UNIVERSE_CONFIG_PATH}")
    config = _read_json(UNIVERSE_CONFIG_PATH)
    state = _read_json(UNIVERSE_STATE_PATH)
    config["hot"] = state.get("hot", [])
    config["candidates"] = state.get("candidates", [])
    return config


TICKERS_CONFIG = _load_tickers_config()

BENCHMARK = TICKERS_CONFIG.get("benchmark", ["SPY"])
# Sector ETFs always come from SECTOR_TICKER_NAME_MAP (the config has no "sector" key);
# without them their prices were never refreshed and the sector overview went stale.
SECTOR_TICKERS = list(SECTOR_TICKER_NAME_MAP.keys())
CORE_TICKERS = TICKERS_CONFIG.get("core", TICKERS_CONFIG.get("static", []))
HOT_TICKERS = TICKERS_CONFIG.get("hot", [])
CANDIDATE_TICKERS = TICKERS_CONFIG.get("candidates", [])

# Final universe (loaded at import time; use get_smf_tickers() for a fresh read after the reddit step)
SMF_TICKERS = list(dict.fromkeys(BENCHMARK + SECTOR_TICKERS + CORE_TICKERS + HOT_TICKERS + CANDIDATE_TICKERS))


def get_smf_tickers() -> list:
    """Re-read config + state from disk and return the current universe (candidates excluded)."""
    config = _load_tickers_config()
    benchmark = config.get("benchmark", ["SPY"])
    sector = list(SECTOR_TICKER_NAME_MAP.keys())
    core = config.get("core", config.get("static", []))
    hot = config.get("hot", [])
    return list(dict.fromkeys(benchmark + sector + core + hot))

def get_sectors() -> list:
    """Return sector ETFs from the single source of truth: SECTOR_TICKER_NAME_MAP."""
    return list(SECTOR_TICKER_NAME_MAP.keys())


# How far back to pull (in calendar days). Using 370 to comfortably cover ~252 trading days.
LOOKBACK_DAYS = 370

# ---- Data directories (single source of truth; see src/util/paths.py in src-core) ----
# Shared with other repos
PRICES_DIR          = str(data_path("shared", "raw", "prices"))
OPTIONS_DIR         = str(data_path("shared", "processed", "atm_iv"))

# market_watch only
NEWS_DIR            = str(data_path(PROJECT, "raw", "news"))
REDDIT_DIR          = str(data_path(PROJECT, "raw", "reddit"))
MACRO_DIR           = str(data_path(PROJECT, "raw", "macro", "liquidity"))
REPORT_CACHE_DIR    = str(data_path(PROJECT, "interim", "report_cache"))
REPORTS_DIR         = str(data_path(PROJECT, "processed", "reports"))
GRAPHS_DIR          = f"{REPORTS_DIR}/graphs"
MORNING_REPORT_DIR  = str(data_path(PROJECT, "processed", "morning_report"))
SECTOR_CSV          = str(data_path(PROJECT, "processed", "sector.csv"))

# Free-tier is ~5 req/min. One request per ticker => ~12s spacing.
RATE_LIMIT_SECS = 12

# Polygon API key
POLYGON_API_KEY = os.getenv("POLYGON_API_KEY", "")

# Email / SMTP settings (used by the daily batch reporter)
# Prefer setting sensitive values via environment variables.

SMTP_HOST = os.getenv("SMF_SMTP_HOST", "smtp.gmail.com")
SMTP_PORT = int(os.getenv("SMF_SMTP_PORT", "587"))
SMTP_USER = os.getenv("SMF_SMTP_USER", "")
SMTP_PASS = os.getenv("SMF_SMTP_PASS", "")
EMAIL_FROM = os.getenv("SMF_EMAIL_FROM", SMTP_USER)
EMAIL_TO = [s.strip() for s in os.getenv("SMF_EMAIL_TO", "tedkou@gmail.com,jw6542@nyu.edu,lemonmilklalala@gmail.com").split(",") if s.strip()]
EMAIL_SUBJECT = os.getenv("SMF_EMAIL_SUBJECT", "SMF Daily Report")