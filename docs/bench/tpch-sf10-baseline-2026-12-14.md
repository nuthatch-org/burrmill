# TPC-H SF10 baseline — 2026-12-14

Burrmill 0.5.10 at main commit `22ab70feffa95b0716a4f5e840db435e05dc6cc0` includes the Q21 shared scan (#612) and the 0.5.10 release (#620). DuckDB reported `v2.0.1 (Cyanoptera) 8d78114e90`. Both engines read the kept SF10 Parquet data at `~/burrmill-orchestra/data/tpch/sf10` with eight threads and a 2 GiB query memory setting. Both could spill to disk.

## Method

One warm-up pass, excluded from the aggregates, preceded five measured passes over Q1–Q22. Each query ran as a consecutive Burrmill/DuckDB pair in the same benchmark invocation, alternating which engine went first by query and round. The Burrmill engine and the DuckDB CLI session stayed open throughout. Burrmill's wall timer includes the bench's row encoding. DuckDB's CLI `.timer` ran with output discarded. The run recorded successful execution and timings. Answer parity is unverified.

Before each measured pass, the driver sampled the host's one-minute load average every five seconds. It started when load1 was below 2 or the seven-minute wait expired. The seven-minute cap fit five waits within the worker session. The table gives the load sample immediately before each pass. Read the timings in the context of that host load.

The ratio is DuckDB median ms divided by Burrmill median ms. The total is the sum of the 22 query medians for each engine. The total ratio divides those sums. Times retain the precision from the raw timers, and the derived ratios are displayed to six decimal places.

Raw files beside this report contain the [sample log](tpch-sf10-baseline-2026-12-14-samples.txt), [commands](tpch-sf10-baseline-2026-12-14-commands.txt), and [temporary driver patch](tpch-sf10-baseline-2026-12-14-driver.patch).

## Measured results

| Round | Starting load1 | Wait (s) |
| --- | ---: | ---: |
| Warm-up | 49.05 | 0 |
| 1 | 10.22 | 420 |
| 2 | 5.91 | 420 |
| 3 | 7.68 | 420 |
| 4 | 7.13 | 420 |
| 5 | 13.94 | 420 |

| Query | Burrmill median ms | Burrmill range ms | DuckDB median ms | DuckDB range ms | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q1 | 639.69792 | 607.210374–807.00303 | 417.000 | 401.000–432.000 | 0.651870x |
| Q2 | 125.690005 | 112.308844–132.53699 | 93.000 | 82.000–111.000 | 0.739916x |
| Q3 | 482.890616 | 426.990286–568.473091 | 319.000 | 291.000–363.000 | 0.660605x |
| Q4 | 264.804375 | 236.84042–296.474401 | 179.000 | 158.000–257.000 | 0.675971x |
| Q5 | 496.38714 | 475.841464–591.960667 | 358.000 | 319.000–442.000 | 0.721211x |
| Q6 | 257.34195 | 226.864788–288.357228 | 173.000 | 153.000–178.000 | 0.672257x |
| Q7 | 609.888958 | 591.827515–676.484275 | 394.000 | 356.000–502.000 | 0.646019x |
| Q8 | 581.535214 | 555.34635–659.417135 | 453.000 | 439.000–519.000 | 0.778973x |
| Q9 | 1167.276305 | 1151.879843–1405.26422 | 873.000 | 751.000–1046.000 | 0.747895x |
| Q10 | 622.627767 | 580.52313–740.327956 | 380.000 | 366.000–484.000 | 0.610317x |
| Q11 | 74.526551 | 68.587845–106.577192 | 79.000 | 76.000–110.000 | 1.060025x |
| Q12 | 290.313604 | 256.884616–343.757642 | 203.000 | 179.000–259.000 | 0.699244x |
| Q13 | 497.452592 | 472.488982–626.715127 | 584.000 | 569.000–712.000 | 1.173981x |
| Q14 | 329.259685 | 308.41853–341.20393 | 315.000 | 255.000–341.000 | 0.956692x |
| Q15 | 291.844006 | 277.684496–371.555157 | 247.000 | 230.000–337.000 | 0.846343x |
| Q16 | 121.370207 | 103.512065–158.595047 | 106.000 | 95.000–120.000 | 0.873361x |
| Q17 | 434.639839 | 420.83575–505.924588 | 384.000 | 367.000–499.000 | 0.883490x |
| Q18 | 319.909055 | 295.709666–341.338214 | 504.000 | 480.000–645.000 | 1.575448x |
| Q19 | 476.01862 | 446.559176–577.977309 | 294.000 | 271.000–395.000 | 0.617623x |
| Q20 | 353.295052 | 324.826862–432.522861 | 332.000 | 295.000–363.000 | 0.939724x |
| Q21 | 800.695469 | 792.049448–1020.402211 | 1013.000 | 978.000–1424.000 | 1.265150x |
| Q22 | 163.35339 | 151.348412–227.444394 | 119.000 | 91.000–189.000 | 0.728482x |
| Total | 9400.818320 | | 7819.000 | | 0.831736x |

## 15 Jan targets

Target for 15 January 2027 is at least 1.0x for each query. Measured starting ratios:

- Q11 1.060025x
- Q18 1.575448x
- Q13 1.173981x
- Q6 0.672257x
- Q12 0.699244x
