"""Signal formation uses the news cross-section, including unlabelled names."""
import json

import numpy as np
import pandas as pd
import pytest

import config
from src import feature_engineering, preprocess, preprocess_v2, signal_construction
from src.kaggle_data_loader import merge_with_historical_prices
from src.pipelines import phase1_pipeline as pipeline


@pytest.mark.parametrize("values,expected", [
    ([1, 2, 3], [-1, 0, 1]),
    ([3], [0]),
    ([7, 7], [0, 0]),
])
def test_one_date_is_a_series(values, expected):
    df = pd.DataFrame({"date": "2025-03-03", "value": values}, index=[8, 2, 9][:len(values)])
    result = signal_construction.cross_sectional_zscore(df, "value")
    assert isinstance(result, pd.Series)
    assert result.index.equals(df.index)
    np.testing.assert_allclose(result, expected)


def test_zscores_align_on_shuffled_sparse_indices():
    df = pd.DataFrame({"date": [1, 2, 2, 1], "x": [3, 5, 5, 1]}, index=[3, 8, 1, 5])
    result = signal_construction.cross_sectional_zscore(df, "x")
    assert result.index.equals(df.index)
    np.testing.assert_allclose(result, [np.sqrt(.5), 0, 0, -np.sqrt(.5)])


def _headlines():
    text = [
        "Company beats estimates and raises guidance",
        "Strong growth and record profit",
        "CEO resigns amid fraud probe",
        "Company posts loss after review",
        "Company reports strong sales for quarter",
    ]
    first = pd.DataFrame({"ticker": ["AAA"] * 3 + ["BBB", "CCC"], "date": "2025-03-03",
                          "source": "fixture", "headline": text})
    return pd.concat([first, first.assign(date="2025-03-04")], ignore_index=True)


def _prices():
    return pd.DataFrame({"Date": pd.bdate_range("2025-03-03", periods=8),
                         "Close": np.arange(100., 108.)})


@pytest.mark.parametrize("legacy", [False, True])
def test_missing_label_does_not_change_any_exported_signal(tmp_path, monkeypatch, legacy):
    monkeypatch.setattr(signal_construction, "PROCESSED_PATH", tmp_path / "processed.csv")
    monkeypatch.setattr(config, "PROCESSED_PATH", tmp_path / "processed.csv")
    monkeypatch.setattr(preprocess, "RAW_DATA_PATH", tmp_path / "raw.csv")
    monkeypatch.setattr(preprocess_v2, "RAW_DATA_PATH", tmp_path / "raw.csv")
    monkeypatch.setattr(preprocess, "fetch_news_for_universe", lambda *_: _headlines())
    monkeypatch.setattr(preprocess_v2, "load_universe", lambda: ["AAA", "BBB", "CCC"])
    monkeypatch.setattr(preprocess_v2, "fetch_news_multi_source", lambda *_: _headlines())
    monkeypatch.setattr(preprocess.time, "sleep", lambda _: None)

    def run(missing):
        def prices(ticker, *_):
            result = _prices()
            if missing and ticker == "CCC":
                result.loc[6, "Close"] = np.nan  # first label's exit only
            return result
        monkeypatch.setattr(preprocess, "fetch_prices", prices)
        monkeypatch.setattr(preprocess_v2.PriceDataAggregator, "fetch_prices", staticmethod(prices))
        if legacy:
            monkeypatch.setattr(pipeline, "run_preprocess_v2", lambda: {"dataframe": preprocess.main()})
        result = pipeline.run_experiment(run_name=str(missing), output_root=str(tmp_path))
        path = result["signals"]["signal_file"]
        exported = pd.read_parquet(path) if path.endswith("parquet") else pd.read_csv(path)
        return exported, result

    full, first = run(False)
    partial, second = run(True)
    pd.testing.assert_frame_equal(full, partial)
    assert full.shape == (18, 7)
    before, after = [pd.read_csv(x["evaluation_table"]) for x in (first, second)]
    assert len(before) == len(after) == 6
    assert before.future_return_5d.isna().sum() == 0
    assert after.future_return_5d.isna().sum() == 1
    assert after.iloc[0].signal_sentiment_only == pytest.approx(-0.164957, abs=1e-6)
    assert after.iloc[0].label_start == "2025-03-04"
    assert after.iloc[0].label_end == "2025-03-11"
    assert json.loads((tmp_path / "True/metrics.json").read_text())["missing_labels"] == 1


def test_pre_fix_cache_requires_rebuild(tmp_path, monkeypatch):
    legacy = tmp_path / "old.csv"
    pd.DataFrame({"date": ["2025-03-03"], "ticker": ["AAA"], "headline": ["strong"],
                  "future_return_5d": [.02]}).to_csv(legacy, index=False)
    monkeypatch.setattr(config, "RAW_DATA_PATH", legacy)
    with pytest.raises(ValueError, match="rebuild"):
        feature_engineering.main()


def test_price_csv_tracks_actual_trading_dates(tmp_path):
    prices = _prices().drop(index=3)
    prices.to_csv(tmp_path / "AAA.csv", index=False)
    news = pd.DataFrame({"ticker": ["AAA"], "date": [pd.Timestamp("2025-03-03")]})
    row = merge_with_historical_prices(news, tmp_path).iloc[0]
    assert row.future_return_5d == pytest.approx(np.log(107 / 101))
    assert row.label_start == prices.Date.iloc[1]
    assert row.label_end == prices.Date.iloc[6]


def test_synthetic_groups_duplicates_without_overwriting_raw_data(tmp_path, monkeypatch):
    universe = tmp_path / "test.csv"
    pd.DataFrame({"ticker": ["AAA", "BBB", "CCC"]}).to_csv(universe, index=False)
    monkeypatch.setattr(config, "UNIVERSE_PATH", universe)
    monkeypatch.setattr(config, "RAW_DATA_PATH", tmp_path / "raw.csv")
    monkeypatch.setattr(pipeline, "generate_synthetic_historical_data",
                        lambda **_: _headlines().assign(future_return_5d=np.nan))
    daily = pipeline._run_synthetic("test")
    assert len(daily) == 6
    assert daily.future_return_5d.isna().all()
    assert not config.RAW_DATA_PATH.exists()


def test_synthetic_mode_is_offline_and_cannot_reuse_old_caches(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "generate_synthetic_historical_data",
                        lambda **_: _headlines().assign(future_return_5d=np.nan))
    monkeypatch.setattr(pipeline, "run_preprocess_v2", lambda: pytest.fail("live fetch"))
    monkeypatch.setattr(config, "RAW_DATA_PATH", tmp_path / "old.csv")
    monkeypatch.setattr(config, "PROCESSED_PATH", tmp_path / "processed.csv")
    config.RAW_DATA_PATH.write_text("stale")
    result = pipeline.run_experiment(synthetic=True, run_name="offline", output_root=str(tmp_path))
    assert json.loads((tmp_path / "offline/metrics.json").read_text())["missing_labels"] == 6
    assert "no outcome labels" in (tmp_path / "offline/summary.md").read_text()
    assert pd.read_csv(result["evaluation_table"]).future_return_5d.isna().all()
    assert config.RAW_DATA_PATH.read_text() == "stale"
    assert not config.PROCESSED_PATH.exists()
    with pytest.raises(ValueError, match="rebuild"):
        pipeline.run_experiment(skip_preprocess=True, run_name="stale", output_root=str(tmp_path))


def test_endpoint_prices_and_duplicate_sessions():
    prices = _prices()
    for bad in (0., -5., np.nan, np.inf):
        prices.loc[6, "Close"] = bad
        assert np.isnan(preprocess_v2.compute_single_return(prices.Date.iat[0], prices, 5))
    with pytest.raises(ValueError, match="one price row"):
        preprocess_v2.compute_single_return(prices.Date.iat[0], pd.concat([prices, prices]), 5)


def test_pipeline_rejects_mislabelled_horizons_before_fetch(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "run_preprocess_v2", lambda: pytest.fail("live fetch"))
    monkeypatch.setattr(pipeline, "_run_synthetic", lambda *_: pytest.fail("unexpected generation"))
    with pytest.raises(ValueError, match="future_return_5d"):
        pipeline.run_experiment(synthetic=True, output_root=str(tmp_path),
                                config_overrides={"data": {"holding_horizon": 3}})
