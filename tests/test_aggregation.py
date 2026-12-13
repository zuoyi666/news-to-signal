"""Headline aggregation keeps every headline of a ticker-day for the text features."""
from itertools import permutations

import pandas as pd
import pytest

from src import feature_engineering
from src.preprocess_v2 import aggregate_headlines


def _three_headlines():
    return pd.DataFrame({
        "ticker": ["AAA"] * 3,
        "date": ["2025-03-03"] * 3,
        "source": "test",
        "future_return_5d": 0.01,
        "headline": ["Company beats estimates and raises guidance",
                     "Strong growth and record profit",
                     "CEO resigns amid fraud probe"],
    })


def test_every_headline_reaches_the_features():
    out = aggregate_headlines(_three_headlines())
    assert len(out) == 1
    assert out.loc[0, "headline_count"] == 3
    for text in ("beats estimates", "record profit", "fraud probe"):
        assert text in out.loc[0, "headline"]


@pytest.fixture(scope="module")
def lmd_categories():
    return feature_engineering.parse_lmd_categories(feature_engineering.load_lmd_dictionary())


def test_sentiment_uses_all_headlines_not_only_the_last(lmd_categories):
    positive, negative, _ = lmd_categories
    aggregated = aggregate_headlines(_three_headlines()).loc[0, "headline"]
    last_only = "CEO resigns amid fraud probe"
    score_all = feature_engineering.compute_sentiment_score(aggregated, positive, negative)
    score_last = feature_engineering.compute_sentiment_score(last_only, positive, negative)
    assert score_all > score_last


def _daily_score(news, categories):
    daily = aggregate_headlines(news)
    assert len(daily) == 1
    assert daily.loc[0, "headline_count"] == len(news)
    scored = feature_engineering.add_sentiment_features(daily, *categories)
    return scored.loc[0, "sentiment_score"]


def test_daily_sentiment_is_invariant_to_headline_order(lmd_categories):
    news = _three_headlines()
    scores = {
        order: _daily_score(news.iloc[list(order)], lmd_categories)
        for order in permutations(range(len(news)))
    }
    # The joined text may change order, but the dictionary score must not.
    assert len(set(scores.values())) == 1, scores


def test_daily_sentiment_reacts_to_one_word_in_the_middle_headline(lmd_categories):
    news = _three_headlines()
    before = _daily_score(news, lmd_categories)
    news.loc[1, "headline"] = news.loc[1, "headline"].replace("Strong", "Retail", 1)
    after = _daily_score(news, lmd_categories)

    # Both inputs have 16 tokens. Removing "strong" leaves only "resigns" and "fraud".
    assert after - before == pytest.approx(-1 / 16)
    assert before == pytest.approx(-1 / 16)
