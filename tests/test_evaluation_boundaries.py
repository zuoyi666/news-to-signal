"""Cross-sectional signal diagnostics. No market data or external services."""
import numpy as np
import pandas as pd
import pytest

from src import evaluation as ev, walkforward as wf


def panel(means, date="2026-03-02"):
    labels = np.repeat(means, 3)
    return pd.DataFrame({
        "date": pd.Timestamp(date),
        "ticker": [f"S{i}" for i in range(len(labels))],
        "signal_full": np.arange(len(labels), dtype=float),
        "future_return_5d": labels,
    })


@pytest.mark.parametrize("means,expected", [
    ([.02, 0, -.01], -.03),
    ([.01, .05, .02], .01),
    ([.02, .01, 0, -.005, -.01], -.03),
    ([.01, -.04, .05, .03, .02], .01),
])
def test_spread_uses_signal_endpoints_not_realised_extrema(means, expected):
    spread = ev.compute_daily_spread(panel(means), "signal_full")
    assert spread.iloc[0] == pytest.approx(expected)


@pytest.mark.parametrize("groups", [3, 5])
@pytest.mark.parametrize("end", [0, -1])
def test_missing_endpoint_cannot_be_replaced_by_an_interior_bucket(groups, end):
    frame = panel(np.arange(groups) / 100)
    start = 0 if end == 0 else len(frame) - 3
    frame.loc[start:start + 2, "future_return_5d"] = [np.nan, np.inf, -np.inf]
    result = ev.compute_grouped_returns(frame, "signal_full")
    assert result.n_groups.tolist() == [groups] * groups
    assert result.n_assigned.tolist() == [3] * groups
    assert result.n_labeled.iloc[end] == 0
    assert np.isnan(ev.compute_daily_spread(frame, "signal_full").iloc[0])


def test_partial_labels_keep_original_quintiles_and_finite_group_members():
    frame = panel([.02, 0, .04, .03, -.01])
    frame.loc[0, "future_return_5d"] = np.inf
    result = ev.compute_grouped_returns(frame, "signal_full")
    assert result.n_assigned.tolist() == [3] * 5
    assert result.n_labeled.tolist() == [2, 3, 3, 3, 3]
    assert ev.compute_daily_spread(frame, "signal_full").iloc[0] == pytest.approx(-.03)


def test_ties_use_midrank_without_splitting_or_inventing_direction():
    frame = panel([.02, 0, -.01])
    frame.loc[2:3, "signal_full"] = 2.
    labels = ev.assign_group_labels(frame, "signal_full", 3)
    assert labels[2] == labels[3]
    shuffled = frame.sample(frac=1, random_state=17)
    pd.testing.assert_series_equal(
        ev.assign_group_labels(shuffled, "signal_full", 3).sort_index(), labels
    )
    for sample in (frame, shuffled):
        tied = sample.assign(signal_full=0.)
        assert np.isnan(ev.compute_daily_spread(tied, "signal_full").iloc[0])
        assert ev.compute_daily_ic(tied, "signal_full").empty


def test_baseline_and_splits_exclude_unscored_dates_without_claiming_pnl():
    df = pd.concat([panel([0, .02, .01]), panel([0, .02, np.nan], "2026-03-03")])
    forbidden = {"sharpe_ratio", "sortino_ratio", "max_drawdown", "win_rate",
                 "annualized_return", "calmar_ratio", "volatility", "annualized_ir"}
    for sample in (df, df.iloc[:0]):
        baseline = ev.run_baseline_comparison(sample).iloc[0].to_dict()
        split = wf.evaluate_on_split(sample, "signal_full")
        for stats in (baseline, split):
            assert not forbidden.intersection(stats)
            assert stats["spread_days"] == stats["missing_spread_days"] == int(len(sample) > 0)
            if not sample.empty:
                assert stats["spread_hit_rate"] == 1
                assert stats["mean_spread"] == pytest.approx(.01)


def test_purge_respects_slowest_asset_across_irregular_price_dates():
    # A missing 4, 6 and 9 March: its sixth subsequent close is 13 March.
    calendar = pd.bdate_range("2026-03-02", periods=20)
    thin = calendar.delete([2, 4, 5])
    next_date = pd.Timestamp("2026-03-11")
    assert thin[6] == pd.Timestamp("2026-03-13")
    train = pd.DataFrame({
        "date": [calendar[0]] * 2, "ticker": ["A", "B"],
        "label_start": [thin[1], calendar[1]], "label_end": [thin[6], calendar[6]],
        "future_return_5d": [.01, .02]
    })
    # The seven-weekday buffer alone would keep both on 2 March.
    assert wf._purge_before(train, next_date, 7).empty
    train["label_end"] = calendar[6]
    assert len(wf._purge_before(train, next_date, 7)) == 2
    train.loc[0, "label_end"] = next_date
    assert wf._purge_before(train, next_date, 0).empty


def test_panels_with_observed_labels_require_timing_even_if_gap_is_large():
    df = panel([.02, 0, -.01])
    for frame in (df, df.assign(label_end=pd.NaT)):
        with pytest.raises(ValueError, match="label_end"):
            wf._purge_before(frame, pd.Timestamp("2026-04-01"), 7)


def test_date_splitting_checks_both_boundaries_using_actual_label_windows():
    days = pd.bdate_range("2026-03-02", periods=55)
    data = pd.DataFrame({"date": days[:45], "future_return_5d": .01,
                         "label_start": days[1:46], "label_end": days[6:51]})
    for i in (8, 23):
        data.loc[i, "label_end"] = days[i+8]
    splits = wf.split_data_by_date(data, 15, 15, 15)
    for left, right in (("train", "validation"), ("validation", "test")):
        assert splits[left].label_end.max() < splits[right].date.min()
        assert len(splits[left]) == 8


def test_unmatured_labels_keep_signal_counts_and_produce_no_performance():
    data = panel([0, .02, .01]).assign(
        future_return_5d=None, label_start=pd.Timestamp("2026-03-03"), label_end=pd.NaT
    )
    retained = wf._purge_before(data, pd.Timestamp("2026-04-01"), 7)
    assert len(retained) == len(data)
    result = wf.evaluate_on_split(retained, "signal_full")
    assert result["missing_spread_days"] == result["n_days"] == 1
    assert result["spread_days"] == result["ic_days"] == 0
    assert np.isnan(result["spread_hit_rate"])
    assert np.isnan(result["mean_ic"])


def test_no_robustness_claim_when_a_split_has_no_valid_ic():
    results = pd.DataFrame({
        "period": ["train", "validation", "test"],
        "signal": "signal_full",
        "mean_ic": [.1, .2, np.nan],
        "significant_5pct": [True, False, False],
    })
    assert not wf.check_robustness(results)["signal_full"]["robust"]
