# GCDC (GrandChase Meta Analyzer)

## Verify

```
make lint && make test
```

`make test` is `.venv/bin/python -m pytest`; `make lint` is `ruff check src tests`. Neither needs the network.

- Last recorded: 44 of 44 tests pass [commit of 2026-12-17]. Duration not measured yet: record it here after the
  next run.
- If pytest sits with no output, iCloud has evicted `.venv`: on 2026-12-21 it held 23,452 of 23,614 files as
  placeholders and the run was stopped at 280 s with no result [measured]. Count them with
  `find .venv -type f -flags +dataless | wc -l`. Reading them back ran at about 530 files a minute, so a new
  environment outside `~/Documents` may be quicker.
- `make bootstrap` creates `.venv` when it is missing.
- The scrapers need the network and are not part of verify. Run `make pipeline` only when he asks for fresh data.

## What this is

Python tooling that scrapes GrandChase community sources (StrategyWiki, NamuWiki, Fandom), normalises hero
rankings, scores the meta in SQLite and shows it in a Streamlit explorer.

- `src/grandchase_meta_analyzer/`: the package. Entry point `python -m grandchase_meta_analyzer.cli`
  (`pipeline`, `scrape`, `normalize`, `pages`, `tag-skills`, `explorer`), with `PYTHONPATH=src`.
- `config/config.json`: the source of truth for URLs, scoring weights and database paths.
- `data/raw/`, `data/processed/`: outputs. `docs/`: the GitHub Pages export (`docs/grandchase.db`, run in the
  browser through Stlite).
- `tests/`, `notebooks/analysis.ipynb`, `streamlit_app.py`.

`README.md` has the quick start and both hosting paths. `.github/copilot-instructions.md` holds older working
rules for Copilot and differs from this file (no `.env` or push rule); where they disagree, this file wins.

## Rules

- **`.env` holds local settings and is never printed, copied or committed.** `.env.example` is the template.
- Use the package entry point or a `make` target, not an ad hoc script. The root `parse_test*.py` and
  `benchmark.py` are scratch files.
- Scrapers degrade instead of failing: keep the raw snapshot, log a warning, keep partial results.
- No absolute local paths in code. Business logic stays out of notebooks.
- Pages reads `docs/grandchase.db`; Streamlit reads `data/processed/grandchase.db`, which is gitignored and
  needs `git add -f` to refresh the hosted app. Do that only when he asks.
- LLM skill tagging is off unless `ENABLE_LLM_TAGGING=1`, and it calls a local endpoint.
- `.gemini/` changes in the working tree are another agent's. Leave them out of commits.

## Ship

A push to `main` runs `.github/workflows/pages.yml` and publishes the explorer. Push only at his word.
