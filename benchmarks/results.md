# pandas vs PySpark benchmark

Same work in both engines: read the landing JSON Lines, keep the latest version of each
report, flatten the drug list, keep suspect drugs, normalize names, and compute
`drug_safety_summary`. Time is the median wall-clock time of the runs shown, each in a fresh process (start-up included).

Machine: 4 CPUs, Python 3.11.18. Spark: `local[*]`, driver memory 6g. pandas memory cap: 12.0 GB (address-space limit; hitting it = out of memory).

| Input | Files | Reports | Size (.jsonl.gz) | Runs | pandas time | pandas peak RAM | Spark time | Spark memory | Same result? |
|---|---|---|---|---|---|---|---|---|---|
| 1f | 1 | 12,000 | 0.16 GB | 3 | 13.9 s | 3,733 MB | 13.2 s | driver 6g (fixed) | yes (row by row) |
| 5f | 5 | 60,000 | 0.72 GB | 3 | 62.3 s | 10,537 MB | 20.3 s | driver 6g (fixed) | yes (row by row) |
| 1q | 36 | 421,396 | 3.01 GB | 1 | out of memory | - | 50.4 s | driver 6g (fixed) | n/a (pandas did not finish) |
| 4q | 129 | 1,514,611 | 11.27 GB | 1 | out of memory | - | 143.0 s | driver 6g (fixed) | n/a (pandas did not finish) |

Spark memory is the fixed driver heap: Spark streams the input through ~30 parallel
tasks and spills to disk when needed, so its memory does not grow with the input.
pandas has to hold every report as Python objects before it can flatten them.
