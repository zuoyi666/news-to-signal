"""
preprocess_v2.py

Enhanced preprocessing with multi-source data aggregation.
Phase 1 optimization: expands universe and uses multiple free data sources.
"""

import os
import sys
import time
import warnings
from datetime import datetime, timedelta

import pandas as pd

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
from config import (
    DATA_SOURCE_PRIORITY,
    ENABLE_Finnhub,
    ENABLE_FMP,
    HOLDING_HORIZON,
    LOOKBACK_DAYS,
    MAX_NEWS_PER_TICKER,
    RAW_DATA_PATH,
)
from src.labels.forward import attach_labels, forward_labels
from src.preprocess import aggregate_headlines
from src.data_sources import NewsAggregator, PriceDataAggregator

warnings.filterwarnings("ignore")


def load_universe(universe_path: str = None) -> list[str]:
    """Load ticker universe from CSV."""
    universe_path = universe_path or config.UNIVERSE_PATH
    df = pd.read_csv(universe_path)
    tickers = df["ticker"].tolist()
    print(f"Loaded {len(tickers)} tickers from {universe_path}")
    return tickers


def fetch_news_multi_source(
    tickers: list[str],
    lookback_days: int = LOOKBACK_DAYS,
    max_per_ticker: int = MAX_NEWS_PER_TICKER,
) -> pd.DataFrame:
    """
    Fetch news from multiple sources with fallback logic.

    Strategy:
    1. Try Finnhub for all tickers (best quality, 60 calls/min)
    2. Fill gaps with FMP (250 calls/day)
    3. Use Yahoo RSS as final fallback
    """
    news_agg = NewsAggregator(rate_limit_delay=1.0)

    from_date = (datetime.now() - timedelta(days=lookback_days)).strftime("%Y-%m-%d")
    to_date = datetime.now().strftime("%Y-%m-%d")

    all_news = []

    for i, ticker in enumerate(tickers):
        print(f"[{i+1}/{len(tickers)}] Fetching news for {ticker}...")

        # Fetch from all sources
        df_news = news_agg.fetch_all_sources(ticker, from_date, to_date)

        if len(df_news) > 0:
            # Limit to max per ticker
            df_news = df_news.head(max_per_ticker)
            all_news.append(df_news)
            print(f"  ✓ Got {len(df_news)} items")
        else:
            print(f"  ✗ No news found")

        # Rate limiting - be nice to APIs
        time.sleep(0.5)

    if not all_news:
        print("WARNING: No news data fetched from any source")
        return pd.DataFrame(columns=["ticker", "headline", "published", "source", "date"])

    df = pd.concat(all_news, ignore_index=True)
    print(f"\nTotal news items fetched: {len(df)}")
    print(f"Coverage: {df['ticker'].nunique()}/{len(tickers)} tickers")
    print(f"Date range: {df['date'].min()} to {df['date'].max()}")

    return df


def compute_forward_returns_v2(
    news_df: pd.DataFrame, horizon: int = HOLDING_HORIZON
) -> pd.DataFrame:
    """
    Compute forward returns using multi-source price data.
    """
    if news_df.empty:
        return attach_labels(news_df, lambda _: None, horizon)
    prices = PriceDataAggregator()
    dates = pd.to_datetime(news_df["date"])

    def fetch(ticker):
        frame = prices.fetch_prices(ticker, dates.min() - timedelta(days=10),
                                    dates.max() + timedelta(days=horizon + 10))
        time.sleep(0.1)
        return frame

    return attach_labels(news_df, fetch, horizon)


def compute_single_return(
    news_date: datetime, price_df: pd.DataFrame, horizon: int
) -> float:
    """Compute one log return using the same sessions as batch processing."""
    return forward_labels(pd.Series([news_date]), price_df, horizon)["future_return_5d"].iat[0]


def run_quality_assertions_v2(df: pd.DataFrame) -> pd.DataFrame:
    """
    Enhanced quality checks for Phase 1 expanded dataset.
    """
    print("\nRunning data quality assertions...")

    # Check 1: date column has no nulls
    assert df["date"].isna().sum() == 0, "date column contains null values"
    print("✓ date column has no nulls")

    # Check 2: ticker column has no nulls
    assert df["ticker"].isna().sum() == 0, "ticker column contains null values"
    print("✓ ticker column has no nulls")

    # Check 3: coverage statistics (the label ends HOLDING_HORIZON + 1 trading days after T')
    cutoff_date = (pd.to_datetime(df["date"]).max() - pd.offsets.BDay(HOLDING_HORIZON + 1)).normalize()
    eligible_mask = pd.to_datetime(df["date"]).dt.normalize() <= cutoff_date
    eligible_count = int(eligible_mask.sum())

    if eligible_count == 0:
        print("! Skipping coverage assertion: no eligible rows")
    else:
        non_null_ratio = df.loc[eligible_mask, "future_return_5d"].notna().mean()
        print(f"✓ future_return_5d coverage on eligible rows: {non_null_ratio:.1%} ({eligible_count} rows)")

    # Check 4: cross-sectional statistics
    df_valid = df[df["future_return_5d"].notna()].copy()
    date_counts = df_valid.groupby("date").size()

    print(f"✓ Unique trading days with data: {len(date_counts)}")
    print(f"✓ Average observations per day: {date_counts.mean():.1f}")
    print(f"✓ Max observations on single day: {date_counts.max()}")

    if len(date_counts) > 0:
        low_coverage = date_counts[date_counts < 5]
        if len(low_coverage) > 0:
            print(f"! {len(low_coverage)} dates with <5 observations")

    # Check 5: extreme returns
    extreme_returns = df_valid[df_valid["future_return_5d"].abs() > 0.5]
    print(f"Absolute log labels above 0.5: {len(extreme_returns)}")

    return df


def main_v2() -> pd.DataFrame:
    """
    Phase 1 enhanced preprocessing pipeline.
    """
    print("=" * 70)
    print("News Preprocessing Pipeline v2 - Phase 1 Optimization")
    print("=" * 70)
    print(f"Configuration:")
    print(f"  Universe: {config.UNIVERSE_PATH}")
    print(f"  Lookback: {config.LOOKBACK_DAYS} days")
    print(f"  Sources: {', '.join(DATA_SOURCE_PRIORITY)}")
    print(f"  APIs: Finnhub={ENABLE_Finnhub}, FMP={ENABLE_FMP}")
    print("=" * 70)

    # Step 1: Load universe
    print("\n[1/6] Loading universe...")
    tickers = load_universe()

    # Step 2: Fetch news from multiple sources
    print("\n[2/6] Fetching news from multiple sources...")
    news_df = fetch_news_multi_source(tickers, config.LOOKBACK_DAYS, config.MAX_NEWS_PER_TICKER)

    if news_df.empty:
        print("ERROR: No news data fetched. Check API keys and connectivity.")
        return pd.DataFrame()

    # Step 3: Compute forward returns
    print("\n[3/6] Computing forward returns...")
    news_df = compute_forward_returns_v2(news_df, HOLDING_HORIZON)

    # Step 4: Aggregate
    print("\n[4/6] Aggregating headlines...")
    df = aggregate_headlines(news_df)
    print(f"After aggregation: {len(df)} rows")

    # Step 5: Quality checks
    print("\n[5/6] Running quality checks...")
    df = run_quality_assertions_v2(df)

    # Save
    print("\n[6/6] Saving to CSV...")
    os.makedirs(os.path.dirname(RAW_DATA_PATH), exist_ok=True)
    df.to_csv(RAW_DATA_PATH, index=False)
    print(f"Saved {len(df)} rows to {RAW_DATA_PATH}")

    # Summary
    print("\n" + "=" * 70)
    print("SUMMARY")
    print("=" * 70)
    print(f"Total observations: {len(df)}")
    print(f"Unique dates: {df['date'].nunique()}")
    print(f"Unique tickers: {df['ticker'].nunique()}")
    print(f"Date range: {df['date'].min()} to {df['date'].max()}")
    print(f"Mean forward return: {df['future_return_5d'].mean():.4f}")
    print("=" * 70)

    return df


if __name__ == "__main__":
    main_v2()
