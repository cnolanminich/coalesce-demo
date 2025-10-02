import dagster as dg

from coalesce_demo.hooks import prometheus_failure_hook

    
# Create the asset with hooks applied
@dg.asset(
    name="customer_analytics_dashboard",
    kinds={"coalesce", "export"},
    deps=[dg.AssetDep("customer_segments")],
    owners=["bi-team@company.com"],
    hooks={prometheus_failure_hook},
)
def customer_analytics_dashboard(context: dg.AssetExecutionContext) -> None:
    """Export customer analytics to downstream BI dashboards."""
    context.log.info("Exporting customer analytics to BI dashboard...")
    # In a real implementation, this would call an export API or write to a database
    context.log.info("Dashboard export complete")

    # Store owner in metadata for hook to access
    context.add_output_metadata({"owner": "bi-team@company.com"})

    # Uncomment to simulate failure for testing:
    raise Exception("Simulated failure for testing hooks")