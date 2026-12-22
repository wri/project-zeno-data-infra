# Pipelines

## Running Tests

```bash
cd pipelines
uv sync            # if not already done
source .venv/bin/activate  # if not already activated
AWS_PROFILE=<GFW Data API production profile> pytest test
```

## Running Pipeline Code Locally

### AWS Permissions

Pipelines interact with S3 resources in the Zeno AWS account. Make sure you have a valid AWS profile configured with the necessary permissions before running any pipeline:

```bash
export AWS_PROFILE=<zeno-profile>
```

### Coiled (Dask Cluster)

Pipeline zonal stats computations run on a Dask cluster managed by [Coiled](https://cloud.coiled.io/). If not already logged in, authenticate from the terminal:

```bash
coiled login
```

Coiled syncs your local Python environment to the remote Dask scheduler and workers. Before running a pipeline, make sure:

1. **Activate the pipelines virtual environment** — the Coiled cluster is provisioned using packages from your active environment.
2. **Keep the environment up to date** — run `uv sync` so the packages Coiled syncs to the cluster match what the pipeline code expects.

```bash
cd pipelines
uv sync
source .venv/bin/activate
```

> **⚠ Architecture note:** The Coiled cluster in `run_updates.py` uses ARM-based instances (`r7g` family). If your local machine is not ARM (e.g. Intel/AMD x86_64), you may encounter package incompatibilities when Coiled attempts to sync your environment. Running from an Apple Silicon Mac or another ARM host avoids this issue.

### Prefect

To monitor pipeline flows via the Prefect UI, there are two options depending on what's configured in `~/.prefect/profiles.toml`:

#### Option 1: Local Prefect Server

Spin up a local Prefect server in a separate terminal session:

```bash
prefect server start
```

The Prefect dashboard will be available at http://127.0.0.1:4200 and local pipeline runs will show up there.

#### Option 2: Prefect Cloud

If the active profile in `~/.prefect/profiles.toml` points to a Prefect Cloud workspace, runs will appear in the cloud dashboard instead. Example `profiles.toml`:

```toml
active = "local"

[profiles.local]
PREFECT_API_URL = "https://api.prefect.cloud/api/accounts/<account-id>/workspaces/<workspace-id>"
PREFECT_API_KEY = "*********"
```

### Running a Pipeline

Pipelines are launched via the Click CLI in `run_updates.py`. `--flow` picks the
flow to run; run with `--help` to see all the options:

```bash
python -m pipelines.run_updates --help
```

The flows (`--flow`, default `dist_update`):

| Flow | What it does |
|---|---|
| `integrated_alerts_update` | Integrated alerts zonal stats: builds the version's zarr, the admin and custom AOI results, and the alert points table. Runs automatically each week (around Sunday), triggered when gfw-datapump publishes a new integrated alerts version; with `--send-emails`, sends the week's subscription emails at the end. |
| `integrated_alerts_emails` | Emails each dashboard subscriber the week's high and highest confidence integrated alerts in their dashboards' areas. Runs automatically every day in production; usually it has nothing new to send. |
| `viirs_fire_alerts_update` | Appends new NOAA-20 VIIRS fire alerts to the `alerts.viirs_fire_alerts` Iceberg table, then counts the last year of alerts by admin area. Runs automatically every day; with `--send-emails`, sends the Fires subscription emails at the end. |
| `viirs_fire_alerts_emails` | Emails each Fires (`viirs`) subscriber the high and nominal confidence VIIRS fire detections added in their dashboards' areas since the last Fires emails, through the last complete day. Run as part of `viirs_fire_alerts_update`; run by hand to send emails a failed run left unsent, or for dry runs and test sends. |
| `tcl_update` | Tree cover loss and carbon flux zonal stats. Run by hand, yearly. |
| `wur_update` | Creates new Data API versions of the WUR alert drivers datasets, after exporting GeoTIFFS from WUR raw GEE assets. Run by hand, about monthly. |
| `land_ghg_inventory_update` | All land GHG inventory components. Run by hand, about yearly. |
| `land_ghg_inventory_vegetation_update`, `land_ghg_inventory_agriculture_update`, `land_ghg_inventory_mineral_soil_update`, `land_ghg_inventory_organic_soil_update` | One land GHG inventory component each. |
| `aois_update` | Builds the AOI GeoParquets, for every AOI source or just `--aoi-source`. Run when an AOI dataset changes. |
| `aoi_name_index` | Rebuilds the AOI name search index. Run by hand after an AOI dataset update. |
| `dist_update` | DIST alerts zonal stats (plus grasslands and natural lands areas). No longer used: replaced by `integrated_alerts_update`. |

The other arguments, and the flows that take them (`#` = required for that
flow). A flow not listed for an argument ignores it.

| Argument | Flows | Description |
|---|---|---|
| `--version` | `tcl_update`#, `wur_update`#, all `land_ghg_inventory_*` flows#, `integrated_alerts_update`, `dist_update` | Dataset version, e.g. `v20261122`. If `integrated_alerts_update` or `dist_update` gets none, it uses the latest version from the Data API and marks it latest. |
| `--overwrite` | `integrated_alerts_update`, `tcl_update`, all `land_ghg_inventory_*` flows, `aois_update`, `aoi_name_index`, `viirs_fire_alerts_update`, `dist_update` | Recompute outputs that already exist. For `viirs_fire_alerts_update`, recomputes the admin counts. |
| `--is-latest` | `integrated_alerts_update`, `wur_update`, `dist_update` | Mark this version as the latest. |
| `--bbox` | `integrated_alerts_update`, all `land_ghg_inventory_*` flows | `minx,miny,maxx,maxy`: compute just this area, written to a local parquet instead of S3, for test runs. |
| `--content-date` | `wur_update`# | `YYYY-MM-DD` date up to which the alert drivers have been calculated. |
| `--aoi-source` | `aois_update` | Build only this AOI source; all sources if omitted. |
| `--refresh-importance` | `aoi_name_index` | Download the external sources of AOI importance again instead of using their cached copies. |
| `--send-emails` | `integrated_alerts_update`, `integrated_alerts_emails`, `viirs_fire_alerts_update`, `viirs_fire_alerts_emails` | Actually send the subscription emails. Without it, `integrated_alerts_emails` and `viirs_fire_alerts_emails` only log each email's data, and `integrated_alerts_update` and `viirs_fire_alerts_update` don't email. |
| `--test-recipient` | `integrated_alerts_emails`, `viirs_fire_alerts_emails` | Send every email to this address instead of the subscribers', and record nothing (so the real emails still go out later). Needs `--send-emails`. |
| `--local` | `integrated_alerts_update`, `tcl_update`, all `land_ghg_inventory_*` flows, `dist_update` | Run the Dask compute on this machine instead of a Coiled cluster. (The other flows never use a cluster.) |
| `--performance-report` | `integrated_alerts_update`, `tcl_update`, all `land_ghg_inventory_*` flows, `dist_update` | Write a Dask performance report HTML file to this path. Coiled runs only; ignored with `--local`. |

Example — run the integrated alerts update for one version, and mark it as
the latest (as the weekly automatic run does, except that this sends no
subscription emails without `--send-emails`):

```bash
python -m pipelines.run_updates --flow integrated_alerts_update \
    --version v20261122 --is-latest
```

Example — create new Data API versions of the WUR alert drivers datasets
(`wur_alert_drivers` and `wur_integration_alert_drivers_class`, both with the
`--version` name), after new GeoTIFFs have been put in
`gs://lcl_tiles/wur_alert_drivers` (about once a month). `--content-date` is the
date up to which the alert drivers have been calculated.

```bash
python -m pipelines.run_updates --flow wur_update --version v20261018 \
    --content-date 2026-09-30 --is-latest
```

Example — email each dashboard subscriber the past week's high and highest
confidence integrated alerts in their dashboards' areas, right after the weekly
integrated alerts update. Without `--send-emails`, the emails are only logged,
not sent. `--test-recipient` sends them all to one address instead of the
subscribers'. The weekly `integrated_alerts_update` also sends them at the end,
but only when run with `--send-emails`. In production both happen automatically
(see Automatic Triggers below).

```bash
python -m pipelines.run_updates --flow integrated_alerts_emails --send-emails
```

## Running Pipeline from Prefect Cloud UI

### Architecture Overview

![Pipeline Architecture](pipeline_arch.png)

Pipelines are deployed to **Prefect Cloud** and execute on **AWS ECS Fargate**. The infrastructure is managed via Terraform (see `terraform/prefect.tf`). Here's how the pieces fit together:

1. A **Deployment** (defined in Terraform) schedules a job or a user triggers a run from the Dashboard UI.
2. The job is submitted to an **ECS Work Pool**, which defines the Fargate task template (CPU, memory, container image, IAM role).
3. A **Worker** running continuously in the ECS cluster polls the work pool for pending jobs and spawns an ephemeral **Flow Runner Task** on Fargate.
4. The Flow Runner executes the pipeline code and reports status and logs back to the Prefect Server, visible in the Dashboard UI.

### Pipeline Docker Image

Both the ECS Fargate task and the Coiled Dask cluster require a Docker image containing the pipeline code and dependencies. This image is configured via the `PIPELINES_IMAGE` environment variable:

- **ECS (Prefect):** The deployment's job variables in Terraform set `image` to the value of `var.pipelines_image`, which is also passed as the `PIPELINES_IMAGE` env var inside the container.
- **Coiled:** The `create_cluster()` task in `run_updates.py` reads `os.getenv("PIPELINES_IMAGE")` to specify the container image for the Dask scheduler and workers.

Make sure the image is up to date and pushed to the container registry before triggering a run.

### Triggering a Run from the Dashboard

There are two deployments available:

| Deployment | Purpose |
|---|---|
| **gnw-zonal-stats-update** | Production — runs against production resources. |
| **gnw-zonal-stats-update-staging** | Staging — runs against staging resources. Allows you to override the Docker image used by the flow runner and Coiled cluster (see below). |

> **⚠ Warning:** The staging deployment is **not fully isolated** from production. It shares the same AWS account and can access production S3 buckets and other resources. Take care when running staging flows — use the **overwrite** and **is_latest** flags with caution, as they can modify or replace production data. Always double-check parameters before submitting a run.

1. Open the [Prefect Cloud Dashboard](https://app.prefect.cloud/).
2. Navigate to **Deployments** and find **gnw-zonal-stats-update** (production) or **gnw-zonal-stats-update-staging** (staging).
3. Click **Run** → **Custom Run** to configure parameters:

![Find the deployment and trigger a custom run](prefect_cloud_1.png)

   - **flow_name** — the flow to run: any flow in the flows table under
     [Running a Pipeline](#running-a-pipeline) except `aois_update` and
     `aoi_name_index`, which only run from the command line
   - **version**, **overwrite**, **is_latest** (shown as "Set as latest"),
     **content_date**, **send_emails** and **test_recipient** — the same as the
     command-line arguments `--version`, `--overwrite`, `--is-latest`,
     `--content-date`, `--send-emails` and `--test-recipient`. See the arguments
     table under [Running a Pipeline](#running-a-pipeline) for which flows take
     each one, and which require it.

   The form doesn't offer `--bbox`, `--aoi-source`, `--refresh-importance`,
   `--local` or `--performance-report`; use the command line for those. The
   form's parameters are defined in the deployment's `parameter_openapi_schema`
   in `terraform/prefect.tf`.

![Configure run parameters](prefect_cloud_2.png)

4. Submit the run. The ECS worker will pick it up and execute it on Fargate.

#### Updating the Docker Image for Staging

The **gnw-zonal-stats-update-staging** deployment lets you override the ECR image used by both the ECS flow runner task and the Coiled Dask cluster. This is useful for testing a new image before promoting it to production.

To change the image:

1. Navigate to **Deployments** and find **gnw-zonal-stats-update-staging**.
2. Click the **three-dot menu (⋯)** in the top-right corner and select **Edit**.

![Edit the deployment](prefect_cloud_3.png)

3. In the **Job Variables** section, update the following values with the desired ECR image URI:
   - **`image`** — the container image for the ECS flow runner task.
   - **`PIPELINES_IMAGE`** — the container image passed to the Coiled Dask cluster.

4. Save the deployment. Subsequent runs will use the updated image for both the ECS task and the Coiled cluster.

### Automatic Triggers

A **webhook + automation** is configured so that when a new DIST alerts version is published, the `dist_update` flow is triggered automatically with the version from the event payload. This is defined in `terraform/prefect.tf` as the `run-gnw-zonal-stats-on-dist-update` automation.

Likewise, when a new integrated alerts version is published, the
`run-gnw-zonal-stats-on-intdist-update` automation runs `integrated_alerts_update`
with `send_emails = true`, so the week's subscription emails go out when it
finishes (usually late Sunday, Pacific time). In production, the
`subscription_emails_daily` schedule also runs `integrated_alerts_emails` with
`send_emails = true` every day at 6am Pacific, to send any emails a failed run
left unsent; when there's no newly ready week, it sends nothing.

## VIIRS Fire Alerts

The `viirs_fire_alerts_update` flow runs daily and appends NOAA-20 VIIRS active fire
alerts from NASA FIRMS to the `alerts.viirs_fire_alerts` Iceberg table. Each run starts
from the newest stored day, so missed days are filled automatically. It needs a FIRMS
map key, requested at https://firms.modaps.eosdis.nasa.gov/api/map_key/, in the
`FIRMS_MAP_KEY` environment variable.

Each run then counts the alerts by GADM admin area, date and confidence for the 365
days ending on the last complete day, the day before the newest alert date, and writes
them as version `v<last complete day>` under
`s3://lcl-analytics/zonal-statistics/viirs-fire-alerts/`. The newest day is left out
because FIRMS publishes a day's satellite passes in pieces: until the next run, its
counts are far too low and would look like a sudden drop.

In production the daily schedule runs it with `send_emails = true`, so it ends by
sending the Fires subscription emails (`viirs_fire_alerts_emails`): each subscriber gets one email
listing the high and nominal confidence detections added to the table since the last
emails, counted in each of their dashboards' areas, and no email if there are none.
Like the admin counts, the emails stop at the last complete day (the day the latest
admin counts version is named after), so an email normally covers the previous UTC
day, and the newest, partial day's detections wait for the next run.
GADM areas at levels 0-2 are counted from the admin counts the same run just wrote,
the rest from the detection points within their geometries. The keys of the
detections and the admin counts already emailed, any batch a failed run left unsent,
and a marker per sent email live under
`s3://lcl-analytics/zonal-statistics/viirs-fire-alerts/subscription-emails/`, so a
late or failed run never sends the same detections twice or skips any (see
`pipelines/viirs_fire_alerts/emails.py`). The first run with `send_emails` only
records the recent detections as emailed. To see the emails without sending them:

```bash
python -m pipelines.run_updates --flow viirs_fire_alerts_emails
```

### Requesting a FIRMS Archive

History older than the table's first day comes from a FIRMS archive download:

1. Go to https://firms.modaps.eosdis.nasa.gov/download/ and sign in with Earthdata
   Login or an emailed code.
2. Create a request for the whole world, source "VIIRS NOAA-20 375m", the date range
   needed, and Shapefile format.
3. FIRMS emails a download link once the request is processed. A year of global
   alerts is about 5 GB.
4. The download holds `fire_archive_*` files, with reprocessed science-quality alerts
   (available about 5 months after acquisition), and `fire_nrt_*` files, with
   near-real-time alerts for later days.
5. Load both sets of shapefiles into the table with the alert store, renaming columns
   to the API's names (`BRIGHTNESS` to `bright_ti4`, `BRIGHT_T31` to `bright_ti5`) and
   writing `acq_time` without leading zeros (`434`, not `0434`), as the API returns it.
   Alerts already stored are skipped.
