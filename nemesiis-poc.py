#!/usr/bin/env python3
"""
Prefect workflow for non-invasive IIS reconnaissance.

- Accepts URL as a Python function argument.
- No CLI or interactive input.
- Uses Prefect 3.
- Performs a normal HTTP GET request.
- Collects HTTP response metadata.
"""

import logging
import os
import urllib.request
import urllib.error
from urllib.parse import urlsplit

from prefect import flow, task, get_run_logger

_FLOW_RESULT_STORAGE = (
    os.environ.get("PREFECT_NEMESIIS_RESULTS_S3_BLOCK") or "s3-bucket/aws-s3"
).strip()


@task(name="validate-target", retries=0, persist_result=False)
def validate_target(url: str) -> str:
    parts = urlsplit(url)

    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError("A valid HTTP/HTTPS URL is required")

    return url.rstrip("/")


@task(name="iis-http-recon", retries=1, retry_delay_seconds=3, persist_result=False)
def inspect_target(url: str) -> dict:
    logger = get_run_logger()

    request = urllib.request.Request(
        url + "/",
        headers={
            "User-Agent": "Authorized-IIS-Recon/1.0",
            "Accept": "*/*",
        },
        method="GET",
    )

    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            result = {
                "target": url,
                "status": response.status,
                "headers": dict(response.headers.items()),
                "server": response.headers.get("Server"),
                "content_type": response.headers.get("Content-Type"),
                "error": None,
            }

    except urllib.error.HTTPError as error:
        result = {
            "target": url,
            "status": error.code,
            "headers": dict(error.headers.items()),
            "server": error.headers.get("Server"),
            "content_type": error.headers.get("Content-Type"),
            "error": str(error),
        }

    except Exception as error:
        logger.error("Request failed: %s", error)
        raise

    logger.info("Target: %s", url)
    logger.info("HTTP Status: %s", result["status"])
    logger.info("Server: %s", result["server"])

    return result


@flow(
    name="iis-security-recon",
    description="Non-invasive IIS HTTP reconnaissance",
    log_prints=True,
    persist_result=True,
    result_storage=_FLOW_RESULT_STORAGE,
    result_serializer="json",
)
def iis_recon_flow(url: str) -> dict:

    logger = get_run_logger()

    logger.info("Starting IIS reconnaissance")

    target = validate_target(url)

    result = inspect_target(target)

    logger.info("Reconnaissance completed")

    return result


def main(url: str):
    """
    Programmatic entry point.

    Example:
        main("https://iis.example.com")
    """
    return iis_recon_flow(url)


if __name__ == "__main__":
    main("https://iis.example.com")
