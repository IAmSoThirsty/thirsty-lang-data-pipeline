# Thirsty-Lang Data Pipeline

A governed local sales pipeline for CSV, JSON arrays and JSON Lines. Actual
Thirsty-Lang 0.9.25 validates business ranges and computes integer-cent
totals. The host performs file decoding and atomic SQLite persistence. Input
comes through stdin; inspection emits JSON on stdout. No live API, remote
database or credential is used.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install .
tl-pipeline --db sales.db --grant write ingest june --format csv < fixtures/sales.csv
tl-pipeline --db sales.db --grant read inspect june
```

See [checkpoint and input contract](contracts/pipeline.md). The API source and
destination adapters and other advertised legacy integration features remain
in the feature ledger as open, not claimed. MIT.
