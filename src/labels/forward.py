"""Price-derived outcomes. Day stamps refer to exchange sessions, not release times."""
from __future__ import annotations

from collections.abc import Callable

import numpy as np
import pandas as pd

KEYS = ["date", "ticker"]
LABELS = ["future_return_5d", "label_start", "label_end"]


def forward_labels(dates: pd.Series, prices: pd.DataFrame | None, horizon: int) -> pd.DataFrame:
    """Map each news day to the first observed session on/after it, then +1 and +1+h.

    Missing endpoint prices leave the return unknown. A missing session row can
    lengthen the window in calendar time, so preserve the actual endpoints.
    """
    if horizon < 1:
        raise ValueError("horizon must be positive")
    if prices is None or prices.empty:
        return pd.DataFrame(dict(zip(LABELS, [np.nan, pd.NaT, pd.NaT])), index=dates.index)

    sessions = pd.to_datetime(prices["Date"]).dt.tz_localize(None).dt.normalize()
    if sessions.isna().any() or sessions.duplicated().any():
        raise ValueError("Expected one price row per session")
    values = pd.to_numeric(prices["Close"], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
    close = pd.Series(values, index=sessions).sort_index()
    close = close.where(np.isfinite(close) & (close > 0))
    news = pd.to_datetime(dates).dt.tz_localize(None).dt.normalize()
    if news.isna().any():
        raise ValueError("Missing signal date")
    entry = close.index.searchsorted(news) + 1
    exit_ = entry + horizon
    # Out-of-range positions become missing rather than wrapping at the end.
    rows = close.rename("price").reset_index(drop=True).to_frame()
    rows["session"] = close.index
    start, end = rows.reindex(entry), rows.reindex(exit_)
    return pd.DataFrame({
        "future_return_5d": np.log(end.price.to_numpy()) - np.log(start.price.to_numpy()),
        "label_start": start.session.to_numpy(),
        "label_end": end.session.to_numpy(),
    }, index=dates.index)


def attach_labels(news: pd.DataFrame, fetch: Callable, horizon: int = 5) -> pd.DataFrame:
    """Label one ticker at a time. Never use label availability to select news."""
    if horizon != 5:
        raise ValueError("The future_return_5d schema requires a five-interval horizon")
    out = news.reset_index(drop=True).copy()
    out[LABELS] = [np.nan, pd.NaT, pd.NaT]
    if out.empty:
        out.index = news.index
        return out
    for ticker, group in out.groupby("ticker"):
        labels = forward_labels(group["date"], fetch(ticker), horizon)
        for col in LABELS:
            out.loc[group.index, col] = labels[col]
    out.index = news.index
    return out


def read_daily_cache(path) -> pd.DataFrame:
    """Legacy files discarded unlabelled rows. A read cannot restore them."""
    cached = pd.read_csv(path)
    if not set(KEYS + LABELS).issubset(cached.columns):
        raise ValueError("Stale daily cache. Please rebuild from the original news and prices.")
    for col in ("date", "label_start", "label_end"):
        cached[col] = pd.to_datetime(cached[col])
    return cached
