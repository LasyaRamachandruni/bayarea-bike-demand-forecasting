Data: 16 months (202508 to 202611), 7,825,326 raw rows, 7,822,892 valid trips, 2,434 quarantined (longer_than_24h 2,240, ends_before_start 145, duplicate 35, outside_bay_area 17), 685 stations, 7,312,080 station-hours.

| target | test month | LightGBM WAPE | same hour last week | 4-week same-hour mean | weekday peaks WAPE | champion before | gate |
|---|---|---|---|---|---|---|---|
| departures | 2026-09 | **0.612** | 0.774 | 0.654 | 0.462 | - | promoted: first model |
| departures | 2026-10 | **0.601** | 0.756 | 0.639 | 0.454 | 0.600 | rejected: not 1% better than the champion (WAPE 0.6012 vs 0.6002) |
| departures | 2026-11 | **0.721** | 0.954 | 0.873 | 0.573 | 0.730 | promoted: WAPE 0.7212 vs champion 0.7305 |
| arrivals | 2026-09 | **0.606** | 0.749 | 0.636 | 0.446 | - | promoted: first model |
| arrivals | 2026-10 | **0.586** | 0.736 | 0.624 | 0.433 | 0.585 | rejected: not 1% better than the champion (WAPE 0.5858 vs 0.5847) |
| arrivals | 2026-11 | **0.714** | 0.935 | 0.859 | 0.554 | 0.715 | rejected: not 1% better than the champion (WAPE 0.7136 vs 0.7152) |
