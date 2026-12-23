# Deforestation LUC emissions factor

Builds the admin sLUC (statistical land use change) emission factor parquet that
the API's `deforestation_luc_emissions_factor` analytics read. The factors come from the tables the GCSC project
publishes in [github.com/wri/GCSC](https://github.com/wri/GCSC).

GCSC publishes new factors about once a year, so the flow is run by hand.

## Publishing a new release

1. Pick the GCSC commit to build from, and a version named for its release date,
   such as `v20261204`.
2. Run the `deforestation_luc_emissions_factor_update` flow from the Prefect UI, or:

   ```bash
   python -m pipelines.run_updates --flow deforestation_luc_emissions_factor_update \
       --version v20261204 --gcsc-commit <full 40-character commit id>
   ```

   It writes
   `s3://lcl-analytics/zonal-statistics/admin-deforestation-luc-emissions-factor-<version>.parquet`
   and records the GCSC commit, the pipelines image and the years in the parquet's
   metadata.
3. Check the new parquet against the one the API serves.
4. Point the sLUC analyzer's input URI at the new path. A new path also clears the
   API's cached results.

The years included are set in the flow. Adding a year also needs the analyzer and
the Zeno dataset catalog to cover it.
