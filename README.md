# CryptoScope

> A 24/7 crypto market-intelligence pipeline that continuously ingests on-chain and exchange data from hundreds of sources, then surfaces timed, evidence-backed opportunity events — each one replayable.

![Python](https://img.shields.io/badge/Python-3.10+-blue)
![Docker](https://img.shields.io/badge/Docker-compose-2496ED)
![Tests](https://img.shields.io/badge/tests-100+-brightgreen)
![License: MIT](https://img.shields.io/badge/License-MIT-green)

Most "alpha" tools dump a firehose of prices and hot lists. CryptoScope instead runs a long-lived scheduler that watches many data sources around the clock and emits structured **opportunity cards** — each an immutable `Event → Thesis → Execution plan → Outcome` with a frozen entry price, latency, and invalidation condition, so every call can be replayed and scored after the fact.

## ✨ Highlights

- **Always-on ingestion** — a scheduler (APScheduler) registers ~50 cron/interval jobs pulling prices, funding, liquidations, new pools, holder distributions, smart-money wallet moves, airdrops, token unlocks, governance, and news.
- **Five-lane opportunity model** — every event is classified into one of five right-tail "lanes" (Launch / Cascade / Structure / Airdrop / Carry); see [`docs/FIVE_LANE_OPERATING_MODEL.md`](docs/FIVE_LANE_OPERATING_MODEL.md).
- **Evidence-first & replayable** — each card freezes first-seen price, latency, and an invalidation trigger, so signals are auditable rather than disposable.
- **Fail-closed execution** — defaults to `research` mode; live actions require an out-of-band token, so it never trades by accident.
- **Live dashboard** — `board/` ships a static "Alpha Radar" web dashboard (vendored lightweight-charts) fed by published JSON.
- **Battle-tested** — 100+ test files and CI workflows (`tests.yaml`, `daily.yaml`, `weekly.yaml`).

## 🏗️ How it works

```
sources (on-chain + CEX + social)  →  scheduler jobs  →  signal engine
     → opportunity cards (Event/Thesis/Plan/Outcome)  →  Telegram + JSON
     → board/ "Alpha Radar" dashboard
```

## 🚀 Quick start

```bash
cp .env.example .env            # add your API keys
pip install -r requirements.txt

# run the full pipeline (research mode by default)
python -m src.pipeline.scheduler

# or run the whole stack with Docker
docker compose up
```

## ⚙️ Configuration

Watchlists and tuning live in `config/*.yaml` — e.g. `smart_money_wallets.yaml`, `airdrop_watchlist.yaml`, `token_unlocks.yaml`, `accumulation_watch_tokens.yaml`, and `settings.yaml`. Sources are catalogued under `sources_registry/`. Execution stays in `research` mode unless `CRYPTOSCOPE_EXECUTION_MODE` and a live token are set.

## 🗂️ Project structure

```
src/                 # pipeline, scheduler, signal engine
config/              # watchlists + settings (YAML)
sources_registry/    # catalogue of data sources
board/               # static "Alpha Radar" dashboard
deploy/              # launchd/cron scheduler definitions
tests/               # 100+ tests
docs/                # operating model + design notes
docker-compose.yaml  # one-command stack
```

## ⚠️ Disclaimer

Research and educational tooling only — **not financial advice**. Signals are hypotheses, not recommendations; live execution is disabled by default for a reason.

## 📄 License

MIT — see [LICENSE](./LICENSE).
