# PixelPool image-processing benchmarks

Measurement date: 2026-12-26.

Measured on Chip: Apple M5; Total Number of Cores: 10 (4 Performance and 6 Efficiency) (darwin/arm64, 10 logical CPUs, GOMAXPROCS=10), go1.27.5.

- Dataset: 100 JPEG/PNG images, 1600x900 (100 images); 5.21 MiB compressed input.
- Generated deterministic synthetic fixtures (50 JPEG, 50 PNG; gradients and tiles).
- 3 runs per worker count; median wall-clock time and throughput.
- Input loading and fixture generation excluded from timing; actual decode, resize and JPEG encode included. No network or database.
- Peak memory is OS-reported process peak resident set size (RSS), including loaded inputs and Go runtime, not cumulative allocation. Each trial uses a fresh process. The median peak RSS is reported separately from time.
- Runs are not a cloud throughput estimate; image complexity and hardware affect results.

| Workers | Median time (s) | Median images/s | Median peak RSS (MiB) | Speedup vs 1 |
|---:|---:|---:|---:|---:|
| 1 | 2.523 | 39.63 | 39.95 | 1.00x |
| 4 | 0.752 | 132.90 | 79.75 | 3.35x |
| 8 | 0.518 | 193.22 | 129.69 | 4.87x |

## Individual trials

| Workers | Trial | Images | JPEG outputs | Time (s) | Images/s | Peak RSS (MiB) |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 100 | 300 | 2.450 | 40.82 | 40.11 |
| 1 | 2 | 100 | 300 | 2.523 | 39.63 | 39.69 |
| 1 | 3 | 100 | 300 | 2.675 | 37.38 | 39.95 |
| 4 | 1 | 100 | 300 | 0.756 | 132.19 | 81.42 |
| 4 | 2 | 100 | 300 | 0.752 | 132.90 | 79.75 |
| 4 | 3 | 100 | 300 | 0.751 | 133.20 | 76.50 |
| 8 | 1 | 100 | 300 | 0.522 | 191.48 | 129.69 |
| 8 | 2 | 100 | 300 | 0.518 | 193.22 | 141.31 |
| 8 | 3 | 100 | 300 | 0.515 | 194.27 | 126.22 |

## Interpretation

Four workers delivered 3.35× the throughput of one worker while using less peak memory than eight workers. Eight workers delivered the highest measured throughput (4.87× the one-worker baseline), with higher peak RSS. The default remains four workers as a balanced setting; these measurements do not establish an optimal cloud configuration.

## Full cloud batch validation

The 100-image end-to-end test was rerun on 2026-12-26 using the configured Neon PostgreSQL database and Cloudflare R2, with Go race detection enabled. All functional assertions passed on 50 JPEG and 50 PNG synthetic 1280×720 images with four workers.

| Metric | Measured result |
|---|---:|
| Input images | 100 |
| Completed / failed images | 100 / 0 |
| Original upload time | 219.54 s |
| Worker processing wall time | 264.31 s |
| Database-reported processing time | 260.398 s |
| Processing throughput | 0.38 images/s |
| Unique JPEG output records | 300 |
| Verified signed preview/download GETs | 12 |
| Upload through verification (excluding cleanup) | 499.00 s |

The run returned a failing test exit code solely because the test cleanup validator incorrectly rejected nested output keys. The validator has since been fixed and its regression test passed. The original run’s 400 fixture-only R2 keys and Neon rows were separately removed and their removal verified. The full cloud test has not been rerun after that fix. These are single-run cloud measurements, including network and database latency, not the memory-only benchmark above.
