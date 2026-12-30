"""Small offline dictionary-to-snapshot example. Each stock has a distinct score."""

import argparse
from pathlib import Path

import pandas as pd

from config import SIGNAL_COLS
from src.features.engineering import run_feature_engineering
from src.labels.forward import LABELS
from src.models.signal_builder import build_signals
from src.preprocess import aggregate_headlines
from src.utils.signal_schema import write_signal_snapshot


def export_case(directory: Path) -> None:
    news = pd.DataFrame({
        "date": "2026-03-02",
        "ticker": ["AAA", "AAA", "AAA", "BBB", "CCC", "DDD"],
        "source": "synthetic",
        "headline": [
            "Company beats estimates and raises guidance",
            "Strong growth and record profit",
            "CEO resigns amid fraud probe",
            "Company posts loss after review",
            "Company reports strong sales for quarter",
            "Company reports sales for quarter",
        ],
    })
    for name, frame in [("original", news), ("reversed", news.iloc[::-1])]:
        daily = aggregate_headlines(frame).drop(columns=LABELS)
        signals = build_signals(run_feature_engineering(daily), save=False)
        write_signal_snapshot(signals, SIGNAL_COLS, directory / name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=False)
    export_case(args.directory)
