"""
evaluation.py

This module handles evaluation of signals for the news-to-signal case study.
All evaluation is cross-sectional (per trading date), never pooled across dates.
"""

from typing import Optional

import numpy as np
import pandas as pd
from scipy.stats import norm, spearmanr, ttest_1samp, skew, kurtosis

import config


def get_grouping_config(n_obs: int) -> tuple[int, str]:
    """
    Determine grouping configuration based on number of observations.

    Args:
        n_obs: Number of valid observations for a date.

    Returns:
        Tuple of (n_groups, method) where method is 'tercile' or 'quintile'.
        Returns (0, 'drop') if date should be dropped.
    """
    if n_obs < config.MIN_SAMPLE_DROP:
        return 0, "drop"
    elif n_obs < config.MIN_SAMPLE_TERCILE:
        return 3, "tercile"
    else:
        return 5, "quintile"


def _finite(values: pd.Series) -> pd.Series:
    """Map nullable and nonfinite scores/labels to ordinary numeric NaN."""
    numbers = pd.to_numeric(values).astype(float)
    return numbers.where(np.isfinite(numbers))


def assign_group_labels(
    df_date: pd.DataFrame,
    signal_col: str,
    n_groups: int,
) -> pd.Series:
    """Assign 1 (lowest) through n_groups (highest) using signal ranks only.

    Use the quantile edges for ranks 1..n, even when some signals tie.
    Equal scores share their midrank and the same bin. Exact boundaries
    belong to the lower bin. Large ties can leave an endpoint empty.
    """
    scores = _finite(df_date[signal_col])
    ranks = scores.rank(method="average")
    n = ranks.count()
    if n < n_groups:
        return pd.Series(np.nan, index=df_date.index)
    return pd.cut(
        ranks, bins=np.linspace(1, n, n_groups + 1), include_lowest=True, labels=False
    ) + 1


def compute_grouped_returns(df: pd.DataFrame, signal_col: str) -> pd.DataFrame:
    """Freeze signal groups first, then average the observed forward log labels.

    Dates with fewer than MIN_SAMPLE_DROP finite scores are ineligible. For
    eligible dates keep every group, including those with no observed labels.
    """
    rows = []
    finite_scores = df.loc[_finite(df[signal_col]).notna()]
    for date, eligible in finite_scores.groupby("date"):
        n_groups, _ = get_grouping_config(len(eligible))
        if not n_groups:
            continue
        groups = assign_group_labels(eligible, signal_col, n_groups)
        labels = _finite(eligible["future_return_5d"])
        by_group = labels.groupby(groups).agg(["mean", "size", "count"])
        # Do not substitute an interior group if an endpoint is absent.
        for group in range(1, n_groups + 1):
            values = by_group.loc[group] if group in by_group.index else None
            rows.append({
                "date": date, "group": group,
                "mean_return": values["mean"] if values is not None else np.nan,
                "n_groups": n_groups, "signal": signal_col,
                "n_assigned": int(values["size"]) if values is not None else 0,
                "n_labeled": int(values["count"]) if values is not None else 0,
            })
    return pd.DataFrame(rows, columns=[
        "date", "group", "mean_return", "n_groups", "signal", "n_assigned", "n_labeled"
    ])


def compute_daily_spread(df: pd.DataFrame, signal_col: str) -> pd.Series:
    """High-signal minus low-signal mean label by signal date, never daily P&L."""
    grouped = compute_grouped_returns(df, signal_col)
    if grouped.empty:
        return pd.Series(dtype=float, name="spread")
    means = grouped.set_index("date")
    high = means.loc[means["group"] == means["n_groups"], "mean_return"]
    low = means.loc[means["group"] == 1, "mean_return"]
    spread = (high - low).rename("spread")
    spread.index = pd.to_datetime(spread.index)
    return spread


def compute_daily_ic(df: pd.DataFrame, signal_col: str) -> pd.Series:
    """Spearman rank correlation among observed pairs, by signal date."""
    ics = {}
    pairs = df[[signal_col, "future_return_5d"]].apply(_finite)
    for date, daily in pairs.groupby(df["date"]):
        valid = daily.dropna()
        scores, labels = valid[signal_col], valid["future_return_5d"]
        if len(valid) >= 3 and scores.nunique() > 1 and labels.nunique() > 1:
            ics[pd.Timestamp(date)] = spearmanr(scores, labels)[0]
    return pd.Series(ics, name="ic", dtype=float).rename_axis("date")


def summarize_metrics(spread_series: pd.Series, ic_series: pd.Series) -> dict:
    """Positive fractions use scorable observations only, never trading wins."""
    spreads = spread_series[np.isfinite(spread_series)]
    ics = ic_series[np.isfinite(ic_series)]
    return {
        "spread_days": len(spreads),
        "missing_spread_days": len(spread_series) - len(spreads),
        "mean_spread": spreads.mean(),
        "spread_hit_rate": (spreads > 0).mean(),
        "spread_std": spreads.std(),
        "ic_days": len(ics),
        "mean_ic": ics.mean(),
        "ic_hit_rate": (ics > 0).mean(),
        "ic_std": ics.std(),
    }


def compute_monthly_stability(spread_series: pd.Series) -> pd.Series:
    """
    Resample spread series by month and compute mean spread per month.

    Args:
        spread_series: Series of daily spreads indexed by date.

    Returns:
        Series indexed by month with mean spread values.
    """
    if spread_series.empty:
        return pd.Series(dtype=float)

    spread_series = spread_series.copy()
    spread_series.index = pd.to_datetime(spread_series.index)

    # Resample by month
    monthly = spread_series.resample(pd.offsets.MonthEnd()).mean()

    return monthly


def newey_west_tstat(values, lags: int) -> float:
    """
    t-statistic of the mean using a Newey-West (Bartlett kernel) long-run variance.

    Daily ICs can be serially correlated when labels overlap. Lags count
    observed ICs, not exchange sessions. The default horizon is a heuristic,
    especially on irregular calendars. Zero lags use population variance.
    """
    x = np.asarray(values, dtype=float)
    n = len(x)
    if n < 2:
        return np.nan
    e = x - x.mean()
    long_run_var = e @ e / n
    for k in range(1, min(lags, n - 1) + 1):
        weight = 1.0 - k / (lags + 1.0)
        long_run_var += 2.0 * weight * (e[k:] @ e[:-k]) / n
    if long_run_var <= 0:
        return np.nan
    return float(x.mean() / np.sqrt(long_run_var / n))


def compute_ic_statistics(ic_series: pd.Series, nw_lags: Optional[int] = None) -> dict:
    """
    Compute statistical significance tests for IC series.

    Tests the null hypothesis that the true mean IC is zero. The primary
    t-statistic and p-value are Newey-West (HAC) because consecutive daily
    labels overlap; the plain t-test is kept as `*_naive` for comparison.

    Args:
        ic_series: Series of daily Information Coefficients.
        nw_lags: Newey-West lags; defaults to HOLDING_HORIZON.

    Returns:
        Dictionary with statistical metrics:
            - mean_ic: Mean of daily ICs
            - ic_std: Standard deviation of daily ICs
            - t_statistic: Newey-West t-statistic for the mean IC
            - p_value: Two-tailed normal p-value of the Newey-West t-statistic
            - t_statistic_naive / p_value_naive: plain one-sample t-test
            - nw_lags: Newey-West lags used
            - significant_5pct: Boolean, True if the Newey-West p < 0.05
            - skewness: Skewness of IC distribution
            - kurtosis: Excess kurtosis of IC distribution
            - n_observations: Number of valid IC observations
    """
    lags = config.HOLDING_HORIZON if nw_lags is None else int(nw_lags)
    clean_ic = ic_series[np.isfinite(ic_series)]
    n = len(clean_ic)
    if n < 2 or clean_ic.nunique() < 2:
        return {
            "mean_ic": clean_ic.mean(),
            "ic_std": clean_ic.std(),
            "t_statistic": np.nan,
            "p_value": np.nan,
            "t_statistic_naive": np.nan,
            "p_value_naive": np.nan,
            "nw_lags": lags,
            "significant_5pct": False,
            "skewness": np.nan,
            "kurtosis": np.nan,
            "n_observations": n,
        }

    mean_ic = clean_ic.mean()
    ic_std = clean_ic.std(ddof=1)  # Sample standard deviation

    # Plain t-test, kept for comparison; it ignores the label overlap.
    t_naive, p_naive = ttest_1samp(clean_ic, 0)
    # Primary test: Newey-West t-statistic with a two-sided normal p-value.
    t_stat = newey_west_tstat(clean_ic, lags)
    p_val = float(2.0 * norm.sf(abs(t_stat))) if np.isfinite(t_stat) else np.nan

    return {
        "mean_ic": mean_ic,
        "ic_std": ic_std,
        "t_statistic": t_stat,
        "p_value": p_val,
        "t_statistic_naive": t_naive,
        "p_value_naive": p_naive,
        "nw_lags": lags,
        "significant_5pct": bool(p_val < 0.05) if np.isfinite(p_val) else False,
        "skewness": skew(clean_ic),
        "kurtosis": kurtosis(clean_ic),
        "n_observations": n,
    }


def signal_diagnostics(df: pd.DataFrame, signal_col: str) -> dict:
    """Shared baseline and split diagnostics on overlapping labels.

    A strategy return requires a separately specified position ledger,
    execution prices and costs. Do not compound or annualise label spreads.
    """
    if df.empty or signal_col not in df:
        spreads = pd.Series(dtype=float)
        ics = pd.Series(dtype=float)
    else:
        spreads = compute_daily_spread(df, signal_col)
        ics = compute_daily_ic(df, signal_col)
    stats = compute_ic_statistics(ics)
    metrics = summarize_metrics(spreads, ics)
    return {
        "n_days": df["date"].nunique() if not df.empty else 0,
        **metrics,
        "ic_t_statistic": stats["t_statistic"],
        "ic_p_value": stats["p_value"],
        "significant_5pct": stats["significant_5pct"],
        "ic_skewness": stats["skewness"],
        "ic_kurtosis": stats["kurtosis"],
    }


def run_baseline_comparison(df: pd.DataFrame) -> pd.DataFrame:
    """Return one row of predictive diagnostics per signal, without selection."""
    return pd.DataFrame([
        {"signal": column, **signal_diagnostics(df, column)}
        for column in config.SIGNAL_COLS if column in df
    ])


if __name__ == "__main__":
    from src.labels.forward import read_daily_cache

    print(run_baseline_comparison(read_daily_cache(config.PROCESSED_PATH)))
