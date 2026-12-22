# Wind turbine pipeline on Databricks (Spark Declarative Pipelines)

Databricks Asset Bundle for the Colibri wind turbine challenge.

I chose Declarative Pipelines because it's the direction Databricks is pushing, and it's
simple and scalable. The cleaning step reuses `clean_turbine_window` from the local version
(`src/turbine_pipeline/`), so both implementations clean the data the same way.

![Pipeline graph: raw_readings → cleaned_readings → power_summary → power_anomalies](screenshots/pipeline_graph.png)

## Deploy and run

Requirements:

- A recent [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html). The
  bundle uses the `direct` deployment engine; tested with v0.299.
- A Databricks workspace with Unity Catalog. Free Edition works.

From the repository root:

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
```

```bash
databricks bundle validate
```

```bash
databricks bundle deploy
```

```bash
databricks bundle run turbine_sdp_job
```

`dev` is the default target, so `-t dev` is optional. You can also deploy from the
workspace UI by opening the repository as a Git folder.

What gets created (the `dev` target prefixes names with your user name):

| Resource | Name |
|---|---|
| Schema, in the `workspace` catalog | `dev_<user>_turbine_sdp` |
| Volume for the raw CSVs | `raw_data` |
| Pipeline | `[dev <user>] turbine_sdp` |
| Job: load the sample data, then refresh the pipeline | `[dev <user>] turbine_sdp_job` |

The job's daily schedule is paused in the `dev` target.

## Results

Expect to find after a run:

- 11,160 readings in bronze (`raw_readings`) and silver (`cleaned_readings`)
- 465 daily summaries (`power_summary`)
- 17 anomalies (`power_anomalies`)
- All expectations pass on the sample data, in bronze and silver

These match the local version's results.

## Assumptions

The pipeline reuses the local version's cleaning function, so it makes the same
assumptions. See [Assumptions](../README.md#assumptions) in the root README.
One difference: the materialized views recompute everything on each refresh, so there's
no need to re-run a single day, and the tables never contain duplicates.

## Limitations and next steps

- Materialized views recompute everything on each refresh. At a larger scale I'd go for
  date-partitioned incremental processing. If the source wrote a new file each day for
  each group of 5 turbines, instead of appending to the same file, we could use Auto
  Loader for incremental ingestion.
