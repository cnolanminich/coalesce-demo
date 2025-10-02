import dagster as dg
from dagster_prometheus import PrometheusResource

from coalesce_demo.resources import CoalesceResource


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(
        resources={
            "coalesce": CoalesceResource(
                api_url=dg.EnvVar("COALESCE_API_URL"),
                api_token=dg.EnvVar("COALESCE_API_TOKEN"),
            ),
            "prometheus": PrometheusResource(
                gateway=dg.EnvVar("PROMETHEUS_GATEWAY")
            ),
        }
    )
