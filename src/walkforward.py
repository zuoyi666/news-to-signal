"""
walkforward.py

Walk-forward validation framework for signal evaluation.
Implements time-series cross-validation to test signal robustness
across different market regimes.
"""

from typing import Optional

import numpy as np
import pandas as pd

import config
from src.evaluation import signal_diagnostics


def _purge_before(split_df: pd.DataFrame, next_start, purge_bdays: int) -> pd.DataFrame:
    """Keep whole dates whose observed labels were available before next_start.

    The weekday buffer is only an additional embargo. On irregular calendars
    actual exit closes can be later. Purging individual assets would change
    the cross-section, so the latest close determines the fate of the date.
    """
    if next_start is None or split_df.empty:
        return split_df
    if purge_bdays < 0:
        raise ValueError("purge_bdays must be non-negative")
    boundary = pd.Timestamp(next_start)
    dates = pd.to_datetime(split_df["date"])
    keep = (dates < boundary) & (dates <= boundary - pd.offsets.BDay(purge_bdays))
    if "label_end" not in split_df:
        if "future_return_5d" in split_df:
            raise ValueError("Rebuild the panel with actual label_end dates")
        # A calendar-only preview has no outcomes to purge.
        return split_df.loc[keep]
    ends = pd.to_datetime(split_df["label_end"])
    if "future_return_5d" in split_df:
        observed = np.isfinite(pd.to_numeric(split_df["future_return_5d"]))
        if (observed & ends.isna()).any():
            raise ValueError("Observed forward label has no label_end")
    if (ends <= dates).any():
        raise ValueError("label_end must follow the signal date")
    if "label_start" in split_df:
        starts = pd.to_datetime(split_df["label_start"])
        # A recent signal may already have an entry price but no exit yet.
        if (starts.isna() & ends.notna()).any() or (starts <= dates).any() or (ends <= starts).any():
            raise ValueError("Expected date < label_start < label_end")
    unsafe_dates = dates[ends >= boundary]
    return split_df.loc[keep & ~dates.isin(unsafe_dates)]


def split_data_by_date(
    df: pd.DataFrame,
    train_days: int = 180,
    val_days: int = 90,
    test_days: int = 95,
    purge_bdays: Optional[int] = None,
) -> dict[str, pd.DataFrame]:
    """
    Split data into train/validation/test sets by date, purging the boundaries.

    A row dated d carries a label from Close[d'+1] to Close[d'+1+HOLDING_HORIZON]
    (d' = first trading day on or after d), so rows just before the next period
    can share price data with that period's labels. The actual exit close
    must precede the next signal date, in addition to the weekday embargo.
    Close prices are assumed available at that close.

    Args:
        df: DataFrame with 'date' column.
        train_days: Number of days for training period.
        val_days: Number of days for validation period.
        test_days: Number of days for test period.
        purge_bdays: Business days purged before each following period.

    Returns:
        Dictionary with 'train', 'validation', 'test' DataFrames, the number of
        dates kept in each, and the number of dates purged from train/validation.
    """
    if purge_bdays is None:
        purge_bdays = config.HOLDING_HORIZON + 2
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"])

    unique_dates = pd.to_datetime(df["date"].unique())
    unique_dates = sorted(unique_dates)

    n_dates = len(unique_dates)

    if n_dates < train_days + val_days + test_days:
        print(
            f"Warning: Insufficient data ({n_dates} unique dates). "
            f"Required: {train_days + val_days + test_days}"
        )
        # Adjust split proportionally
        total = train_days + val_days + test_days
        train_end = int(n_dates * train_days / total)
        val_end = int(n_dates * (train_days + val_days) / total)
    else:
        train_end = train_days
        val_end = train_days + val_days

    train_dates = unique_dates[:train_end]
    val_dates = unique_dates[train_end:val_end]
    test_dates = unique_dates[val_end:val_end + test_days]

    test_start = test_dates[0] if len(test_dates) else None
    val_start = val_dates[0] if len(val_dates) else test_start
    train_df = _purge_before(df[df["date"].isin(train_dates)], val_start, purge_bdays)
    val_df = _purge_before(df[df["date"].isin(val_dates)], test_start, purge_bdays)
    test_df = df[df["date"].isin(test_dates)]

    return {
        "train": train_df,
        "validation": val_df,
        "test": test_df,
        "train_dates": train_df["date"].nunique(),
        "val_dates": val_df["date"].nunique(),
        "test_dates": test_df["date"].nunique(),
        "purged_train_dates": len(train_dates) - train_df["date"].nunique(),
        "purged_val_dates": len(val_dates) - val_df["date"].nunique(),
    }


def evaluate_on_split(df: pd.DataFrame, signal_col: str) -> dict:
    """Report the same diagnostics as the baseline, retaining the split t-stat key."""
    metrics = signal_diagnostics(df, signal_col)
    metrics["ic_t_stat"] = metrics.pop("ic_t_statistic")
    return metrics


def run_walkforward_analysis(
    df: pd.DataFrame,
    signal_cols: Optional[list] = None,
    train_days: int = 180,
    val_days: int = 90,
    test_days: int = 95,
) -> pd.DataFrame:
    """
    Run walk-forward validation analysis.

    Evaluates signal performance across in-sample (train),
    validation, and out-of-sample (test) periods.

    Args:
        df: Full DataFrame with signals and returns.
        signal_cols: List of signal columns to evaluate.
        train_days: Days for training set.
        val_days: Days for validation set.
        test_days: Days for test set.

    Returns:
        DataFrame with results for each signal and period.
    """
    if signal_cols is None:
        signal_cols = config.SIGNAL_COLS

    # Split data
    splits = split_data_by_date(df, train_days, val_days, test_days)

    print("Data split:")
    print(f"  Training:   {splits['train_dates']} days")
    print(f"  Validation: {splits['val_dates']} days")
    print(f"  Test:       {splits['test_dates']} days")

    results = []

    for signal_col in signal_cols:
        if signal_col not in df.columns:
            continue

        # Evaluate on each split
        train_metrics = evaluate_on_split(splits["train"], signal_col)
        val_metrics = evaluate_on_split(splits["validation"], signal_col)
        test_metrics = evaluate_on_split(splits["test"], signal_col)

        # Add to results
        for period, metrics in [
            ("train", train_metrics),
            ("validation", val_metrics),
            ("test", test_metrics),
        ]:
            row = {"signal": signal_col, "period": period}
            row.update(metrics)
            results.append(row)

    result_df = pd.DataFrame(results)

    return result_df


def check_robustness(walkforward_df: pd.DataFrame) -> dict:
    """
    Check signal robustness across periods.

    A robust signal should:
    1. Have consistent sign of IC across periods
    2. Be statistically significant in at least one period

    Deterioration is reported separately. This descriptive flag is not
    a multiple-testing adjustment or evidence of trading performance.

    Args:
        walkforward_df: Output from run_walkforward_analysis.

    Returns:
        Dictionary with robustness assessment.
    """
    assessments = {}

    if walkforward_df.empty:
        return assessments

    for signal in walkforward_df["signal"].unique():
        signal_df = walkforward_df[walkforward_df["signal"] == signal]

        # Get metrics for each period
        train_ic = signal_df[signal_df["period"] == "train"]["mean_ic"].values
        val_ic = signal_df[signal_df["period"] == "validation"]["mean_ic"].values
        test_ic = signal_df[signal_df["period"] == "test"]["mean_ic"].values

        train_sig = signal_df[signal_df["period"] == "train"]["significant_5pct"].values
        val_sig = signal_df[signal_df["period"] == "validation"]["significant_5pct"].values
        test_sig = signal_df[signal_df["period"] == "test"]["significant_5pct"].values

        # Check consistency of sign
        all_ics = []
        if len(train_ic) > 0 and not np.isnan(train_ic[0]):
            all_ics.append(train_ic[0])
        if len(val_ic) > 0 and not np.isnan(val_ic[0]):
            all_ics.append(val_ic[0])
        if len(test_ic) > 0 and not np.isnan(test_ic[0]):
            all_ics.append(test_ic[0])

        sign_consistent = len(all_ics) == 3 and (
            all(ic > 0 for ic in all_ics) or all(ic < 0 for ic in all_ics)
        )

        # Check significance
        any_significant = any([
            len(train_sig) > 0 and train_sig[0],
            len(val_sig) > 0 and val_sig[0],
            len(test_sig) > 0 and test_sig[0],
        ])

        # Check deterioration
        deterioration = None
        if len(val_ic) > 0 and len(test_ic) > 0:
            if not np.isnan(val_ic[0]) and not np.isnan(test_ic[0]) and val_ic[0] != 0:
                deterioration = (val_ic[0] - test_ic[0]) / abs(val_ic[0])

        assessments[signal] = {
            "sign_consistent": sign_consistent,
            "any_significant": any_significant,
            "deterioration": deterioration,
            "robust": sign_consistent and any_significant,
        }

    return assessments


if __name__ == "__main__":
    from src.labels.forward import read_daily_cache

    df = read_daily_cache(config.PROCESSED_PATH)

    print("Running walk-forward analysis...")
    results = run_walkforward_analysis(df)
    print("\nResults:")
    print(results)

    print("\nRobustness check:")
    robustness = check_robustness(results)
    for signal, assessment in robustness.items():
        print(f"\n{signal}:")
        for key, value in assessment.items():
            print(f"  {key}: {value}")
