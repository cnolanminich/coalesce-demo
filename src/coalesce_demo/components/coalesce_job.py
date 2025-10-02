from typing import Any, Optional

import dagster as dg

from coalesce_demo.hooks import prometheus_failure_hook
from coalesce_demo.resources import CoalesceResource


class CoalesceJob(dg.Component, dg.Model, dg.Resolvable):
    """A Dagster component that wraps the Coalesce API for running data jobs.

    This component allows you to easily onboard Coalesce jobs into Dagster by
    defining them in YAML. Each job specification creates an asset that triggers
    a Coalesce run and waits for completion.
    """

    job_id: str
    environment_id: str
    asset_key: Optional[str] = None
    poll_interval: int = 30
    timeout: int = 3600
    kinds: Optional[list[str]] = None
    deps: Optional[list[str]] = None
    owner: Optional[str] = None

    def build_defs(self, _context: dg.ComponentLoadContext) -> dg.Definitions:
        # Resolve asset key
        asset_key = self.asset_key or self.job_id

        # Resolve kinds
        kinds = set(self.kinds or [])
        kinds.add("coalesce")

        # Resolve dependencies
        deps = []
        if self.deps:
            deps = [dg.AssetDep(dep) for dep in self.deps]

        # Build asset kwargs
        asset_kwargs = {
            "key": asset_key,
            "kinds": kinds,
            "deps": deps,
        }

        # Only add owners if specified
        if self.owner:
            asset_kwargs["owners"] = [self.owner]
        # Create the asset
        @dg.asset(**asset_kwargs, hooks={prometheus_failure_hook})
        def coalesce_job_asset(
            context: dg.AssetExecutionContext, coalesce: CoalesceResource
        ) -> dict[str, Any]:
            """Execute a Coalesce job and wait for completion."""
            context.log.info(
                f"Starting Coalesce job {self.job_id} in environment {self.environment_id}"
            )

            # Start the run
            run_result = coalesce.start_run(
                environment_id=self.environment_id, job_id=self.job_id
            )
            run_id = run_result.get("runID") or run_result.get("id")

            context.log.info(f"Coalesce run started with ID: {run_id}")

            # Wait for completion
            final_status = coalesce.wait_for_run_completion(
                run_id=run_id,
                poll_interval=self.poll_interval,
                timeout=self.timeout,
            )

            context.log.info(f"Coalesce run {run_id} completed successfully")

            # Store owner in metadata for easy access in hooks
            metadata = {"run_id": run_id, "status": final_status.get("runStatus", "unknown")}
            if self.owner:
                metadata["owner"] = self.owner
            context.add_output_metadata(metadata)

            return final_status

        # Apply the prometheus failure hook to the asset
        # asset_with_hooks = coalesce_job_asset.with_hooks({prometheus_failure_hook})

        return dg.Definitions(
            assets=[coalesce_job_asset],
        )
