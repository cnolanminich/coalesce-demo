"""Coalesce resource for interacting with the Coalesce API."""

import time
from typing import Any, Optional

import dagster as dg
import requests


class CoalesceResource(dg.ConfigurableResource):
    """Resource for interacting with the Coalesce API.

    Provides methods to start runs, check status, and wait for completion.

    Configuration:
        Configure this resource using environment variables or in the Definitions:

        .. code-block:: python

            from coalesce_demo.resources import CoalesceResource

            # In definitions:
            resources = {
                "coalesce": CoalesceResource(
                    api_url=dg.EnvVar("COALESCE_API_URL"),
                    api_token=dg.EnvVar("COALESCE_API_TOKEN"),
                )
            }

    Usage:
        .. code-block:: python

            # In an asset:
            @dg.asset
            def my_asset(coalesce: CoalesceResource):
                result = coalesce.start_run(
                    environment_id="prod-env-001",
                    job_id="customer_data_ingestion"
                )
    """

    api_url: str
    api_token: str

    def _get_headers(self) -> dict[str, str]:
        """Get HTTP headers for API requests."""
        return {
            "Authorization": f"Bearer {self.api_token}",
            "Content-Type": "application/json",
        }

    def start_run(
        self, environment_id: str, job_id: Optional[str] = None, **kwargs
    ) -> dict[str, Any]:
        """Start a Coalesce run/job.

        Args:
            environment_id: The Coalesce environment ID to run in
            job_id: Optional job ID to run. If not provided, runs the entire environment.
            **kwargs: Additional parameters to pass in the request body

        Returns:
            API response containing run details including runID

        Raises:
            requests.HTTPError: If the API request fails

        Note:
            The exact request/response format may vary. Consult the Coalesce API
            documentation at https://docs.coalesce.io/docs/api for details.
        """
        url = f"{self.api_url}/scheduler/startRun"
        payload = {"environmentID": environment_id, **kwargs}
        if job_id:
            payload["jobID"] = job_id

        try:
            response = requests.post(url, headers=self._get_headers(), json=payload)
            response.raise_for_status()
            return response.json()
        except requests.HTTPError as e:
            raise Exception(
                f"Failed to start Coalesce run: {e.response.status_code} {e.response.reason}. "
                f"Response: {e.response.text}"
            ) from e

    def get_run_status(self, run_id: str) -> dict[str, Any]:
        """Get the status of a Coalesce run.

        Args:
            run_id: The run ID to check status for

        Returns:
            API response containing run status and details

        Raises:
            requests.HTTPError: If the API request fails

        Note:
            The exact request/response format may vary. Consult the Coalesce API
            documentation at https://docs.coalesce.io/docs/api for details.
        """
        url = f"{self.api_url}/scheduler/runStatus"
        params = {"runID": run_id}

        try:
            response = requests.get(url, headers=self._get_headers(), params=params)
            response.raise_for_status()
            return response.json()
        except requests.HTTPError as e:
            raise Exception(
                f"Failed to get run status: {e.response.status_code} {e.response.reason}. "
                f"Response: {e.response.text}"
            ) from e

    def wait_for_run_completion(
        self, run_id: str, poll_interval: int = 30, timeout: int = 3600
    ) -> dict[str, Any]:
        """Poll run status until completion or timeout.

        Args:
            run_id: The run ID to monitor
            poll_interval: Seconds between status checks (default: 30)
            timeout: Maximum seconds to wait before timing out (default: 3600)

        Returns:
            Final run status when completed successfully

        Raises:
            Exception: If the run fails or is canceled
            TimeoutError: If the run doesn't complete within the timeout period
        """
        start_time = time.time()

        while time.time() - start_time < timeout:
            status = self.get_run_status(run_id)
            run_status = status.get("runStatus", "").upper()

            if run_status in ["COMPLETED", "SUCCESS"]:
                return status
            elif run_status in ["FAILED", "CANCELED", "CANCELLED"]:
                raise Exception(f"Coalesce run {run_id} failed with status: {run_status}")

            time.sleep(poll_interval)

        raise TimeoutError(f"Coalesce run {run_id} timed out after {timeout} seconds")
