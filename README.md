# News-to-Signal

This repository is the upstream signal-construction layer in the research stack. It builds standardized cross-sectional news signals and exports them for downstream consumption by the implementation-aware backtesting repository [cost-aware-backtest](https://github.com/zuoyi666/cost-aware-backtest).

> **Status:** a finished prototype. It makes no performance claims: the news history available from free APIs is short, and the saved case study was too small to support any conclusion.

## What can be checked offline?

Install the requirements and pytest, then run `python -m pytest -q tests`. The [case study](notebooks/case_study.ipynb) starts with invented headlines. Three checks separate the text model from downstream evaluation.

- [Headline order](tests/test_aggregation.py). Six permutations leave the score unchanged. Replacing a positive word lowers it by 1/16.
- [Signal availability](tests/test_signal_boundaries.py). Remove one future closing price. Both preprocessors retain the same 18 exported signal rows for two days, three assets and three scores. One outcome is now missing.
- [Direction and timing](tests/test_evaluation_boundaries.py). For low, middle and high signal groups with mean log labels +0.02, 0 and −0.01, the signed spread is **−0.03**. The old range was +0.03. Overlapping five-interval labels cannot be compounded as a portfolio return series.

**Migration.** Rebuild raw daily and processed files from the original news and prices in a fresh run directory. Older caches discarded rows before scoring. Adding empty columns cannot recover those rows. Discard old spread, hit-rate and strategy-risk interpretations. Baseline and split reports no longer include portfolio Sharpe, Sortino, Calmar, drawdown, annualised IR or portfolio volatility. Use an execution ledger to evaluate trading assumptions. No historical performance has been re-estimated here.

## Problem

Can textual features from financial news predict short-horizon cross-sectional equity returns?

This project tests the hypothesis that:

- Sentiment and uncertainty features from headlines are informative
- Event-related language improves alpha signal quality
- Cross-sectional standardization allows stock-ranking signals usable in long-short testing

## Why it matters

Market microstructure and sentiment-driven repricing are often short-lived. A standardized research pipeline enables:

- Reproducible signal experiments
- Comparable baselines across runs
- Faster extension to other data sources and models

## End-to-End Workflow

This repository is designed to pair directly with [cost-aware-backtest](https://github.com/zuoyi666/cost-aware-backtest) in a two-repo research stack:

1. Research and construct standardized signals in `news-to-signal`.
2. Export a standardized run artifact under `artifacts/runs/exp_YYYYMMDD_name/`.
3. Consume that artifact in `cost-aware-backtest` for cost-aware validation under explicit execution assumptions.

## Repo structure

```text
news-to-signal/
├─ README.md
├─ pyproject.toml
├─ requirements.txt
├─ cli.py
├─ configs/
│  ├─ data.yaml
│  ├─ features.yaml
│  ├─ baseline.yaml
│  └─ experiment.yaml
├─ data/
│  ├─ raw/
│  ├─ interim/
│  └─ processed/
├─ artifacts/
│  └─ runs/
│     └─ exp_YYYYMMDD_name/
│        ├─ run_config.yaml
│        ├─ metrics.json
│        ├─ summary.md
│        ├─ figures/
│        ├─ tables/
│        ├─ signals.parquet
│        ├─ signals.csv
│        └─ signals_manifest.json
├─ notebooks/
├─ reports/
├─ src/
│  ├─ data/
│  ├─ features/
│  ├─ labels/
│  ├─ models/
│  ├─ validation/
│  ├─ pipelines/
│  └─ utils/
├─ tests/
└─ legacy files
```

### Where the logic lives

The folders under `src/` are thin entry points; most of the logic sits in older top-level modules that they call:

| Step | Entry point | Logic |
|---|---|---|
| Run an experiment | `cli.py`, `src/pipelines/phase1_pipeline.py` | `config.py` for paths and API settings |
| Fetch news and prices, build labels, aggregate per ticker-day | `src/data/preprocess.py` | `src/preprocess_v2.py`, `src/data_sources.py` |
| Text features | `src/features/engineering.py` | `src/feature_engineering.py` |
| Cross-sectional signals | `src/models/signal_builder.py` | `src/signal_construction.py` |
| IC, spreads, walk-forward | `src/validation/evaluation.py` | `src/evaluation.py`, `src/walkforward.py` |
| Export for the backtest | `src/utils/signal_schema.py` | |

Also present: `src/preprocess.py`, the original Yahoo-only path; `src/kaggle_data_loader.py`, which generates the data for `--synthetic` runs; and, from the earlier layout and not used by the pipeline, `src/kaggle_integration.py` (a stand-alone dataset downloader), `src/yahoo_enhanced.py` and `notebook/` (a marker pointing to `notebooks/`).

## Data

- Reference files:
  - `data/reference/universe.csv` (original 50)
  - `data/reference/sp500_universe.csv` (S&P 500)
  - `data/reference/russell1000_universe.csv` (expanded universe)
  - `data/reference/loughran_mcdonald.csv` (sentiment dictionary)
- Raw and processed datasets are configured in `configs/data.yaml` and can be regenerated by pipeline runs.
- Large external datasets are placed under `data/external/` (gitignored unless explicitly tracked).

## Feature / Label construction

### Label

- Forward return label: `future_return_5d = ln(Close[T'+1+5] / Close[T'+1])`, where `T'` is the first trading day on or after the news date
- The label skips one day after the news (entry at `Close[T'+1]`) and then covers exactly 5 trading intervals
- The CLI fixes the horizon at five observed price intervals. The log transform preserves ranks of positive price ratios. Differences in mean log returns are label diagnostics.

### Features

- Sentiment score from Loughran-McDonald dictionary
- Uncertainty score from uncertainty dictionary words
- Event intensity from keyword dictionary
- Cross-sectional signals:
  - `signal_sentiment_only`
  - `signal_sentiment_minus_uncertainty`
  - `signal_full`

## Validation

The CLI computes features without outcomes and writes the signal snapshot first. It left-joins labels one-to-one on date and ticker into `tables/evaluation.csv`. The missing-label count is in `metrics.json`. The synthetic CLI generates unlabelled text for a pipeline check.

- Freeze groups using finite scores only. The defaults use terciles for 9–14 names and quintiles for 15 or more. Smaller dates are ineligible. Equal scores share their midrank. All-equal scores produce no directional spread.
- Average finite log labels within the fixed groups. Subtract the lowest signal group from the highest. A missing endpoint produces a missing spread. A partially labelled group uses the observed members, which can still bias evaluation.
- `n_days` counts signal dates. `spread_days` and `ic_days` count scorable dates separately. `missing_spread_days` counts eligible dates without a spread. Hit rates are positive fractions among scored observations. Rank IC uses available pairs and needs three or more observations with variation in both series.
- For each time split, purge a whole signal date if any observed label ends on or after the next period starts. Assume that closes are available at that close. Also keep a weekday buffer (default seven business days). Use actual endpoints even when price rows are missing. Absent sessions can extend elapsed time. The data do not establish when a vendor delivered each item.
- Report all configured signals. Newey–West uses five lags of observed ICs by default. This is a heuristic on sparse calendars and does not adjust for multiple searches. The split consistency flag is descriptive.

## Results

- Run-level outputs stored in:
  - `artifacts/runs/exp_YYYYMMDD_name/run_config.yaml`
  - `artifacts/runs/exp_YYYYMMDD_name/metrics.json`
  - `artifacts/runs/exp_YYYYMMDD_name/summary.md`
  - `artifacts/runs/exp_YYYYMMDD_name/tables/baseline_comparison.csv`
  - `artifacts/runs/exp_YYYYMMDD_name/tables/walkforward.csv`
  - `artifacts/runs/exp_YYYYMMDD_name/tables/evaluation.csv` (local only)
  - `artifacts/runs/exp_YYYYMMDD_name/signals.parquet` (preferred)
  - `artifacts/runs/exp_YYYYMMDD_name/signals.csv` (fallback when parquet support is unavailable)
  - `artifacts/runs/exp_YYYYMMDD_name/signals_manifest.json`

## Downstream timing check

With both repositories checked out side by side, install both requirements files and pytest in one environment. Run from this repository:

```bash
cd ../cost-aware-backtest
NEWS_TO_SIGNAL_ROOT=../news-to-signal python -m pytest -q integration/news_to_signal.py
```

The consumer invokes [the timing fixture](examples/export_timing_case.py) and [the dictionary example](examples/export_headline_case.py) in a separate Python process. The first uses invented ranks. The second scores six headlines for four names and repeats the run in reverse order. Both use a temporary Parquet export. The horizon identifies the upstream label. To match five close-to-close intervals in the timing fixture, delay entry by one bar and hold six bars inclusive, from the first close through the sixth. The downstream default enters at the open and holds three bars.

## Downstream Usage

This project exports downstream-ready signal artifacts for implementation-aware validation in [cost-aware-backtest](https://github.com/zuoyi666/cost-aware-backtest).

Exported signal outputs:

- `signals.parquet` as the preferred signal delivery format
- `signals.csv` as a fallback export when parquet support is unavailable
- `signals_manifest.json` with file and schema metadata for downstream loaders

Standardized downstream signal schema:

- `timestamp`
- `asset`
- `signal_value`
- `signal_name`
- `signal_version`
- `horizon`
- `source`

Export location:

- `artifacts/runs/exp_YYYYMMDD_name/`

Recommended downstream consumption pattern:

- Prefer passing the completed run directory to downstream loaders.
- If a loader supports manifest-based discovery, pass `signals_manifest.json`.
- If needed, downstream projects may read `signals.parquet` directly and use `signals.csv` only as a compatibility fallback.

## Downstream Signal Export Contract

Each experiment exports a downstream-ready signal file under `artifacts/runs/exp_YYYYMMDD_name/`:

- `signals.parquet`
- `signals.csv` when parquet support is unavailable
- `signals_manifest.json`

Required exported columns:

- `timestamp`
- `asset`
- `signal_value`
- `signal_name`
- `signal_version`
- `horizon`
- `source`

Contract notes:

- `timestamp` is exported as a timezone-naive datetime.
- `asset`, `signal_name`, `signal_version`, `horizon`, and `source` are exported as strings.
- `signal_value` must be numeric.
- Export validation fails fast on missing required columns, invalid required values, or duplicate downstream signal keys before downstream handoff.
- Export files are written under `artifacts/runs/exp_YYYYMMDD_name/`, with `signals.parquet` as the preferred format and `signals.csv` only as a compatibility fallback.

This contract is aligned with the downstream [cost-aware-backtest](https://github.com/zuoyi666/cost-aware-backtest) repository so completed run directories can be consumed directly by downstream loaders for implementation-aware validation.

## Data and Artifact Policy

Files that are reasonable to commit:

- source code under `src/`
- configs under `configs/`
- small reference files under `data/reference/`
- documentation such as `README.md`, `reports/README.md`, and `artifacts/runs/README.md`

Files that should stay local:

- generated run outputs under `artifacts/runs/<run_name>/`
- raw, interim, and external data under `data/raw/`, `data/interim/`, and `data/external/`
- local planning notes and scratch files

## Known limitations at a glance

- Survivorship bias from the static universe, and ticker changes are not tracked.
- Short news history from free APIs; coverage depends on universe and date.
- Selection into the observed-label sample may be non-random. Report its coverage.
- No transaction costs at this stage.
- Results are not research-grade evidence.

Details are under [Limitations](#limitations) below.

## Limitations

- Survivorship bias: the universes are static lists of current constituents keyed by ticker. Delisted or removed names are missing, and ticker changes are not tracked. A point-in-time membership source with permanent identifiers would be needed for research-grade results.
- Data collection is API-dependent (Finnhub/FMP may rate limit/free-tier limits)
- Coverage is universe/date dependent, and each ticker keeps at most `max_news_per_ticker` items from the APIs, so coverage leans towards recent dates
- Each news item is assigned to its calendar date. The text features of a ticker-day are computed on all of its headlines joined together, and the dictionary scores count each word once per ticker-day
- Figure generation is currently lightweight and does not yet persist all exploratory plots

## Reproducibility

For an offline pipeline check, run `python cli.py run --synthetic --universe original`. For live data, use a fresh run name and configure data access separately.

```bash
cp .env.example .env
pip install -r requirements.txt
python cli.py run --experiment-name baseline --universe russell1000
```

Legacy compatible path:

```bash
python run_phase1.py --synthetic --universe sp500
```

### Config defaults

- `configs/data.yaml`
- `configs/features.yaml`
- `configs/baseline.yaml`
- `configs/experiment.yaml`

## Next steps

- Check historical data delivery timestamps against the intended execution cutoff
- Add richer visualization generation under `artifacts/runs/*/figures`
- Add more baselines and model variants under `src/models`
- Add schema checks in CI for signal manifest and metrics output
