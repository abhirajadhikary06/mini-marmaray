# Phase 8 Benchmark Comparison

Only rows with `mode = measured` were executed locally; `projected` rows are estimates.

| Tier | Mode | Target Bytes | Sample Bytes | Elapsed (s) | Throughput (MB/s) | Peak RSS (MB) | Notes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 10gb | measured | 10737418240 | 134217728 | 0.0 | 9782939.73 | 27.5 | Local micro-benchmark sample only; scale to full tier on cluster. |
| 100gb | projected | 107374182400 | 0 | 409.6 | 250.0 | 27.5 | PROJECTED estimate; not measured on a multi-node Spark cluster. |
| 1tb | projected | 1099511627776 | 0 | 4194.3 | 250.0 | 27.25 | PROJECTED estimate; not measured on a multi-node Spark cluster. |
