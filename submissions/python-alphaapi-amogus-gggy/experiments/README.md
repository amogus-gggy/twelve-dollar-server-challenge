# Local performance experiments

These artifacts record isolated experiments. They do not change the active server implementation.

## Read batching

`read-batch-bench.py` compares the current 50 ms read batching delay, 2 ms, and direct per-request reads on a synthetic SQLite database. It records application-side p95 latency from scheduled arrival to completed `ReadBatcher` response and average batch size. Test inputs mix `/feed` and recent `/posts/:id` reads. The harness requires the submission's `_btree` extension and `rsloop` dependencies, and expects `work/challenge/schema.sql` relative to the workspace layout used during the experiment.

Selected repeated runs showed p95 around 50 ms at 1,000 and 4,000 GET/s for the 50 ms delay, around 3.1–3.3 ms for the 2 ms delay, and around 1 ms when bypassing batching. At 16,000 GET/s, batches reach their 256 request limit sooner. These are synthetic application-side measurements, not end-to-end HTTP or official benchmark results.

## SQLite JSON formatting

`btree-json-fast.c` is a prototype replacing two general-purpose integer formatting calls per post with specialized decimal formatting. The response hashes in `sqlite-json-results.txt` match the baseline samples. The observed full-feed median was 8.42 μs CPU/read for the prototype versus 9.42 μs for baseline across three interleaved runs. Measurements use a warmed synthetic database and exclude HTTP and concurrent writes. Validate wire output and run the complete challenge suite before adopting it.
