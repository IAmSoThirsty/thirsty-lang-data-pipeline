# Local sales pipeline contract

Input: UTF-8 on stdin, up to 1 MiB and 10,000 rows. CSV requires exactly
`sku,quantity,unit_cents` columns; JSON arrays and JSON Lines use the same
field names. A malformed JSON Lines row becomes an indexed reject; a broken
CSV structure or top-level JSON document is refused as a source error. A SKU
is 1–32 ASCII letters, digits, underscores or hyphens, starting with a letter
or digit. Accepted SKU is uppercase. Numeric fields must be integers (CSV
accepts digit fields); quantity is 1–10000 and unit_cents is 1–1000000.
Thirsty-Lang validates business ranges and computes total_cents, avoiding
floating point. Rejections contain only a row index and fixed reason.

Each job identifies the exact input bytes, format, runtime, guest program and
policy. A resume must use those same bytes and the same job name. Each
invocation processes up to 16 batches of 1–64 rows. One to four workers can
evaluate batches in parallel, while commits preserve source order. All rows,
rejects, batch receipts and the final checkpoint for that invocation commit
together. If any batch or receipt fails, none of that invocation is applied.
Completed jobs can be resumed without duplicating rows.

`ingest` requires an explicit `--grant write`; `inspect` requires `--grant read`.
Grant checks occur in the native guest before opening the database; each
batch is also governed. Direct access to the DB is outside this local
operator authority boundary. `inspect` emits a bounded JSON report; the shell
can redirect stdout to a file. No outbound networking, raw SQL or remote
connector is included. Exit 0 is a verified run, including row-level rejects;
exit 2 is invalid input or refusal; exit 3 is storage failure.
