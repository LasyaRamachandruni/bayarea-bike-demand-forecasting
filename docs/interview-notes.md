# Interview notes

**Walk me through the pipeline.**
Monthly zips from Lyft's public S3 bucket are listed and downloaded, skipping files whose ETag hasn't changed. Each month is landed as text in bronze Parquet, with the source file and load time. dbt then builds the rest in DuckDB:
- staging casts the types;
- silver checks every row against validity rules and splits it into trips or quarantine;
- silver also keeps station history as SCD type 2;
- gold builds a zero-filled station × hour grid joined to weather.

dbt tests check that every bronze row is accounted for and that gold adds up to silver. Features come from one function used by both training and serving. LightGBM is trained monthly, compared with baselines and with the current champion, and only promoted through a gate. FastAPI serves day-ahead forecasts from the registry's champion.

**How do you know there's no leakage?**
Every station feature is a time-range window ending 24 hours before the row's hour. A test adds 50 trips to the 24 hours before a target hour and checks that none of that hour's features change, while its target does. Evaluation is always on a later month than training, never a random split. A random split would put a station's Tuesday 8 am in test and its Tuesday 9 am in training.

**Why not a random train/test split?**
Time series. The question in production is "how good is the model on next month?", so that's the test: train on the 12 months before, test on the month after, repeated for 3 months.

**Why does the registry gate exist? Isn't a newer model always better?**
Not always. A month with odd weather or a holiday can make a newly trained model worse. The gate scores the challenger and the current champion on the same month neither has seen. The challenger is promoted only if it's at least 1% better and beats "same hour last week". The registered artifact is exactly the evaluated one.

**What would you monitor in production?**
- Error on each new month against the champion's own test error (it gets flagged above 1.2×).
- Feature drift (PSI against the profile saved with the model; above 0.25 is a large shift).
- Data checks upstream: the quarantine rate and row reconciliation. Those fail before the model ever sees bad data.

**Tell me about a time monitoring caught something.**
On real data, November error jumped 28% over October, and forecasts ran 18% too high. Monitoring flagged temperature drift (PSI 0.46) and the champion's error passing 1.2× its own test error. The gate also refused that month's challenger, which was worse. The diagnosis: with a 6-month training window, the November model had only ever seen May through October, so no cold, no early sunsets, no Thanksgiving. I reran with a 12-month window: November error dropped 7% and the bias went from +18% to about −2%, with no change in September or October. So 12 months became the default, and the 6-month run stays in the repo as the evidence.

**What was the hardest bug?**
The grid of station-hours went one day past the end of the data. A ride that started at 11:50 pm on the last day and ended after midnight made the next day "active", with zero trips at every station. Those false zeros would have taught the model that the first of every month is dead, and made the next-day forecast look like the middle of the night. The grid now stops at the last day trips started on, and a test checks it.

**Why DuckDB instead of Spark?**
The data is a few million rows a year. DuckDB builds every model in seconds on one core, and the dbt models are plain SQL that would move to Databricks or Snowflake by changing the adapter. Using Spark here would be cost, not engineering. (The same kind of pipeline on Databricks is in my ev-lakehouse repo.)

**What would you do next?**
- Ingest the GBFS live feed for dock capacity and bike counts, to predict "empty at 8 am" instead of drain.
- Use a weather forecast instead of observed weather.
- Ingest daily instead of monthly.
- Try a global model across both targets, or quantile forecasts, so rebalancing can plan for the bad case, not the average.
