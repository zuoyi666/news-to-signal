"""Write a synthetic handoff for cost-aware-backtest. No fetching or model fitting."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from config import HOLDING_HORIZON, SIGNAL_COLS
from src.preprocess import compute_forward_return
from src.preprocess_v2 import compute_single_return
from src.utils.signal_schema import write_signal_snapshot


def export_case(directory: Path, weekend: bool = False) -> None:
    days = pd.bdate_range("2026-03-02", periods=7)
    signal_date = pd.Timestamp("2026-02-28") if weekend else days[0]
    opens = [99, 100, 110, 101, 97, 102, 103]
    closes = [99, 110, 101, 97, 102, 103, 121]
    names = ["AAA", "BBB", "CCC", "DDD"]
    prices = pd.DataFrame({"Date": days, "Close": closes})
    label = compute_single_return(signal_date, prices, HOLDING_HORIZON)
    legacy = compute_forward_return("AAA", signal_date, prices, HOLDING_HORIZON)
    np.testing.assert_allclose([label, legacy], np.log(121 / 110), rtol=0, atol=1e-12)

    # Construct ranks explicitly to isolate execution timing from the text model.
    wide = pd.DataFrame({
        "date": signal_date, "ticker": names,
        **{col: [2, 1, -1, -2] for col in SIGNAL_COLS},
    })
    write_signal_snapshot(wide, SIGNAL_COLS, directory, horizon=HOLDING_HORIZON)
    quotes = [
        {"timestamp": date, "asset": name,
         "open": opens[i] if name == "AAA" else 100,
         "close": closes[i] if name == "AAA" else 100}
        for i, date in enumerate(days) for name in names
    ]
    pd.DataFrame(quotes).to_csv(directory / "prices.csv", index=False)
    # Keep evaluation data out of the downstream signal schema.
    (directory / "reference.json").write_text(json.dumps({
        "asset": "AAA", "signal_date": str(signal_date.date()),
        "label_start": str(days[1].date()), "label_end": str(days[6].date()),
        "log_return": float(label),
    }, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--weekend", action="store_true")
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=False)
    export_case(args.directory, args.weekend)
