Data: 13 months (202511 to 202611), 6,452,048 raw rows, 6,450,144 valid trips, 1,904 quarantined (longer_than_24h 1,710, ends_before_start 145, duplicate 35, outside_bay_area 17), 682 stations, 5,970,120 station-hours.

| target | test month | LightGBM WAPE | same hour last week | 4-week same-hour mean | weekday peaks WAPE | champion before | gate |
|---|---|---|---|---|---|---|---|
| departures | 2026-09 | **0.615** | 0.774 | 0.654 | 0.464 | - | promoted: first model |
| departures | 2026-10 | **0.604** | 0.756 | 0.639 | 0.456 | 0.602 | rejected: not 1% better than the champion (WAPE 0.6037 vs 0.6016) |
| departures | 2026-11 | **0.775** | 0.954 | 0.873 | 0.609 | 0.738 | rejected: not 1% better than the champion (WAPE 0.7754 vs 0.7381) |
| arrivals | 2026-09 | **0.602** | 0.749 | 0.636 | 0.447 | - | promoted: first model |
| arrivals | 2026-10 | **0.591** | 0.736 | 0.624 | 0.436 | 0.589 | rejected: not 1% better than the champion (WAPE 0.5912 vs 0.5892) |
| arrivals | 2026-11 | **0.767** | 0.935 | 0.859 | 0.594 | 0.725 | rejected: not 1% better than the champion (WAPE 0.7667 vs 0.7254) |
