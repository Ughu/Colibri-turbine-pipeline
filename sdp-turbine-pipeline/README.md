# Wind turbine pipeline on Databricks (Spark Declarative Pipelines)

Databricks Asset bundle for the turbine colibri challenge
I chose Declarative Pipelines because its how databricks are pushing to work, it is fairly simple and scalable.

![Pipeline graph: raw_readings → cleaned_readings → power_summary → power_anomalies](sdp-turbine-pipeline/screenshots/pipeline_graph.png)

## Deploy and run

requiremets:
- Databricks CLI or access to Databrikcs workspace. Free Editions should work.

For CLI run:
- databricks auth login --host <workspace-url>
- databricks bundle validate -t dev
- databricks bundle deploy -t dev
- databricks bundle run turbine_sdp_job

What gets created:
- dev_<user>_turbine_sdp in the workspace catalog, with the raw_data Volume
- pipeline [dev <user>] turbine_sdp
- job [dev <user>] turbine_sdp_job

## Results
Expect to find after run:
- 11,160 readings in every layer (bronze, silver)
- 465 daily summaries
- 17 anomalies
- All expectations built on silver layer pass on sample data provided

## Limitations and next steps
- materialized views recompute everything on each refresh. At a larger scale Id go for a date-partioned incremental processing. If the source could drop one file for each group of 5 turbines we could use Autoloader to the the incremental ingestion.

