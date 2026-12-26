# Phase 8 Spark Benchmark Report

| Tier | Mode | Measured | Master | Rows | Output (MB) | Elapsed (s) | MB/s | RSS (MB) |
| --- | --- | :---: | --- | ---: | ---: | ---: | ---: | ---: |
| 10gb | spark | yes | local[*] | 20971520 | 48.54 | 24.031 | 2.02 | 54.86 |
| 100gb | spark | yes | local[*] | 209715200 | 478.19 | 124.0386 | 3.86 | 55.22 |
| 1tb | spark | yes | local[*] | 2147483648 | 4909.21 | 1011.5733 | 4.85 | 56.46 |
