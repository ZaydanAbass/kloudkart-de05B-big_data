# Load test results (tag c, 1 min per step, bar 30 s)

| asked/s | achieved/s | files already in folder | step files | rows | rows committed per s | p50 s | p95 s | max s | drain wait s | drained | within bar |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 25.0 | 25.0 | 0 | 21 | 1547 | 24.927853653142325 | 6.9 | 8.8 | 9.00 | 6 | True | True |
| 75.0 | 75.0 | 0 | 56 | 4521 | 74.81908433383539 | 7.1 | 9.8 | 10.36 | 5 | True | True |
| 150 | 150 | 0 | 114 | 9056 | 150 | 7.5 | 10.1 | 10.68 | 11 | True | True |
| 300 | 300 | 0 | 218 | 18078 | 299 | 8.2 | 11.0 | 11.99 | 11 | True | True |
| 600 | 600 | 0 | 458 | 36004 | 598 | 11.4 | 16.0 | 17.45 | 11 | True | True |
| 1200 | 1200 | 0 | 870 | 72059 | 1196 | 18.3 | 26.3 | 29.07 | 22 | True | True |
| 2400 | 2400 | 0 | 1790 | 144045 | 2390 | 42.5 | 62.8 | 65.81 | 55 | True | False |
