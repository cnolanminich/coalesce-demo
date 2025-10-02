# Coalesce Dagster Demo

A Dagster demonstration project showcasing a custom component that wraps the Coalesce API for easy onboarding of data transformation jobs.

## Overview

This demo demonstrates how to integrate Coalesce jobs into Dagster using a custom component. The `CoalesceJob` component allows you to define Coalesce jobs in YAML configuration files, making it easy to onboard new jobs without writing Python code.

## Features

- **Custom Coalesce Component**: Wraps the Coalesce API for job execution and monitoring
- **YAML-based Configuration**: Define Coalesce jobs using simple YAML files
- **Automatic Dependency Management**: Define upstream dependencies between jobs
- **Status Polling**: Automatically polls job status until completion
- **Flexible Configuration**: Configure polling intervals, timeouts, and asset metadata
- **Prometheus Monitoring**: Asset failure hook that reports failures to Prometheus with owner metadata

## Project Structure

```
coalesce-demo/
├── src/coalesce_demo/
│   ├── components/
│   │   └── coalesce_job.py          # Custom Coalesce component
│   ├── resources.py                 # CoalesceResource (API wrapper)
│   ├── hooks.py                     # Prometheus failure hook
│   ├── defs/
│   │   ├── raw_customer_data/       # Job 1: Data ingestion
│   │   │   └── defs.yaml
│   │   ├── cleaned_customer_data/   # Job 2: Data cleaning
│   │   │   └── defs.yaml
│   │   ├── customer_metrics/        # Job 3: Metrics calculation
│   │   │   └── defs.yaml
│   │   ├── customer_segments/       # Job 4: Segmentation
│   │   │   └── defs.yaml
│   │   ├── assets.py                # Additional manual assets
│   │   └── resources.py             # Resource configuration
│   └── definitions.py
└── README.md
```

## Setup

1. **Copy environment variables**:
   ```bash
   cp .env.example .env
   ```

2. **Configure Coalesce credentials and Prometheus**:
   Edit `.env` and add your configuration:
   ```
   COALESCE_API_URL=https://app.coalescesoftware.io/api/v1
   COALESCE_API_TOKEN=your_token_here
   PROMETHEUS_GATEWAY=http://localhost:9091
   ```

   These environment variables are required for the `CoalesceResource` and `PrometheusResource` to function.

3. **Install dependencies**:
   ```bash
   uv sync
   ```

4. **Validate definitions**:
   ```bash
   uv run dg check defs
   ```

5. **List all assets**:
   ```bash
   uv run dg list defs
   ```

## Usage

### Viewing Assets

```bash
uv run dg list defs
```

This shows all 5 assets in the pipeline:
- `raw_customer_data` - Ingests raw customer data
- `cleaned_customer_data` - Cleans and standardizes data
- `customer_metrics` - Calculates customer KPIs
- `customer_segments` - Generates segmentation analysis
- `customer_analytics_dashboard` - Exports to BI dashboards

### Adding a New Coalesce Job

1. **Scaffold a new job definition**:
   ```bash
   uv run dg scaffold defs coalesce_demo.components.coalesce_job my_new_job
   ```

2. **Configure the YAML file** at `src/coalesce_demo/defs/my_new_job/defs.yaml`:
   ```yaml
   type: coalesce_demo.components.coalesce_job.CoalesceJob

   attributes:
     job_id: my_coalesce_job_id
     environment_id: prod-env-001
     asset_key: my_new_job
     kinds:
       - coalesce
       - transformation
     deps:
       - upstream_asset_name
     poll_interval: 30
     timeout: 3600
   ```

3. **Validate**:
   ```bash
   uv run dg check defs
   ```

## Component Configuration

The `CoalesceJob` component accepts these parameters:

| Parameter | Required | Default | Description |
|-----------|----------|---------|-------------|
| `job_id` | Yes | - | Coalesce job ID to execute |
| `environment_id` | Yes | - | Coalesce environment ID |
| `asset_key` | No | job_id | Asset key name in Dagster |
| `owner` | No | None | Asset owner email (used in Prometheus metrics) |
| `kinds` | No | ["coalesce"] | Asset kinds/tags |
| `deps` | No | [] | List of upstream asset dependencies |
| `poll_interval` | No | 30 | Seconds between status polls |
| `timeout` | No | 3600 | Max seconds to wait for completion |

## Resource Configuration

The demo uses two Dagster resources that are configured via environment variables:

### CoalesceResource

Configured in `src/coalesce_demo/defs/resources.py`:

```python
"coalesce": CoalesceResource(
    api_url=dg.EnvVar("COALESCE_API_URL"),
    api_token=dg.EnvVar("COALESCE_API_TOKEN"),
)
```

**Required Environment Variables:**
- `COALESCE_API_URL`: Base URL for the Coalesce API (typically `https://app.coalescesoftware.io/api/v1`)
- `COALESCE_API_TOKEN`: Your Coalesce API authentication token

### PrometheusResource

```python
"prometheus": PrometheusResource(
    gateway=dg.EnvVar("PROMETHEUS_GATEWAY")
)
```

**Required Environment Variables:**
- `PROMETHEUS_GATEWAY`: URL to your Prometheus Pushgateway (e.g., `http://localhost:9091`)

Both resources are configured to read from environment variables, ensuring sensitive credentials are not hardcoded.

## CoalesceResource API

The `CoalesceResource` (defined in `src/coalesce_demo/resources.py`) provides these methods:

```python
from coalesce_demo.resources import CoalesceResource

# Start a Coalesce run
run_result = coalesce.start_run(
    environment_id="prod-env-001",
    job_id="customer_data_ingestion"
)

# Get run status
status = coalesce.get_run_status(run_id="run-123")

# Wait for completion (with polling)
final_status = coalesce.wait_for_run_completion(
    run_id="run-123",
    poll_interval=30,
    timeout=3600
)
```

### API Endpoints

The resource uses the following Coalesce API endpoints:
- **Start Run**: `POST /scheduler/startRun`
- **Get Run Status**: `GET /scheduler/runStatus?runID={runID}`

**Note**: The exact request/response format may vary depending on your Coalesce version and configuration. Consult the [Coalesce API documentation](https://docs.coalesce.io/docs/api) for the most up-to-date details. You may need to adjust the `start_run()` and `get_run_status()` methods to match your specific API structure.

## Prometheus Failure Hook

All assets in this demo are automatically configured with a Prometheus failure hook that reports metrics when assets fail. This provides observability into pipeline failures with metadata about asset ownership.

### Metrics Exported

When an asset fails, the following Prometheus metrics are written:

- **`dagster_asset_failures_total`** (Counter): Total number of asset failures
  - Labels: `asset_name`, `asset_owner`, `job_name`

- **`dagster_asset_last_failure_timestamp`** (Gauge): Timestamp of the last failure
  - Labels: `asset_name`, `asset_owner`, `job_name`

### Configuration

The hook is defined in `src/coalesce_demo/hooks.py` and uses the `PrometheusResource` configured in `src/coalesce_demo/defs/resources.py`. It automatically extracts the `owner` field from asset metadata at runtime.

```python
from coalesce_demo.hooks import prometheus_failure_hook

# Automatically applied to all CoalesceJob component assets
# For manual assets, define the asset and apply the hook:
def _asset_impl(context):
    ...

my_asset = dg.asset(
    name="my_asset",
    owners=["team@company.com"]  # Owners as a list of strings
)(_asset_impl).with_hooks({prometheus_failure_hook})
```

**How it works**:
1. When an asset materializes successfully, it stores the owner in output metadata via `context.add_output_metadata({"owner": "..."})`
2. When a subsequent asset failure occurs, the hook:
   - Retrieves the latest materialization event using `instance.get_latest_materialization_event(asset_key)`
   - Extracts the owner from the materialization metadata
   - Creates a custom Prometheus `CollectorRegistry` with Counter and Gauge metrics
   - Sets the metric labels (asset_name, asset_owner, job_name) and values
   - Pushes the metrics to the Prometheus Pushgateway using `prometheus_client.push_to_gateway()`

The hook uses the `prometheus_client` library directly to create and push metrics, ensuring compatibility with the Prometheus ecosystem. Owner information is retrieved from the last successful materialization, not from the asset definition (since HookContext doesn't provide direct access to asset definitions).

### Setting Up Prometheus Pushgateway

To receive metrics, run a Prometheus Pushgateway locally:

```bash
docker run -d -p 9091:9091 prom/pushgateway
```

Then configure the gateway URL in `.env`:
```
PROMETHEUS_GATEWAY=http://localhost:9091
```

### Asset Ownership

Each asset can specify an owner via the `owner` parameter in YAML (which gets converted to `owners=["..."]` in the asset definition):

```yaml
type: coalesce_demo.components.coalesce_job.CoalesceJob
attributes:
  job_id: my_job
  environment_id: prod-env-001
  owner: data-team@company.com  # Used in Prometheus labels
```

For manual assets in Python:
```python
@dg.asset(
    owners=["data-team@company.com"],  # Can specify multiple owners
)
def my_asset():
    ...
```

This ownership metadata helps teams track which assets are failing and who is responsible for fixing them. The Prometheus hook uses the first owner from the `owners` list.

## Running the Demo

To materialize assets:

```bash
dagster dev
```

Then navigate to `http://localhost:3000` and materialize the assets through the UI.

**Note**: You'll need valid Coalesce credentials and job IDs for the jobs to actually execute. Update the YAML files with your real job IDs.

## Demo Pipeline

The demo includes a customer analytics pipeline:

```
raw_customer_data (Coalesce Job: Ingest)
    ↓
cleaned_customer_data (Coalesce Job: Clean)
    ↓
customer_metrics (Coalesce Job: Calculate KPIs)
    ↓
customer_segments (Coalesce Job: Segmentation)
    ↓
customer_analytics_dashboard (Export to BI)
```

## Development

**To add new features to the component:**
1. Edit `src/coalesce_demo/components/coalesce_job.py`
2. Update the component schema (class attributes)
3. Modify the `build_defs()` method
4. Test with `uv run dg check defs`

**To modify the Coalesce API integration:**
1. Edit `src/coalesce_demo/resources.py`
2. Add/modify methods on `CoalesceResource`
3. The resource is a standard Dagster `ConfigurableResource`
4. Test with `uv run dg check defs`

## Troubleshooting

**Error: "different resources with same key 'coalesce'"**
- Make sure the component's `build_defs()` doesn't return resources
- Shared resources should be defined in `resources.py`

**Error: "Field.__init__() missing 1 required positional argument"**
- When using `dg.Model`, use plain type annotations, not `dg.Field()`
- Example: `job_id: str` not `job_id: str = dg.Field(...)`

## Links

- [Coalesce API Documentation](https://docs.coalesce.io/docs/api)
- [Dagster Components Guide](https://docs.dagster.io/guides/build/components)
- [Creating Custom Components](https://docs.dagster.io/guides/build/components/creating-new-components)
