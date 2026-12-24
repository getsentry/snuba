from __future__ import annotations

import logging
import os
import time
from collections.abc import Mapping
from dataclasses import dataclass

import simplejson as json

from snuba import environment
from snuba.environment import setup_logging
from snuba.utils.metrics.wrapper import MetricsWrapper

metrics = MetricsWrapper(environment.metrics, "api")
setup_logging(None)
logger = logging.getLogger("snuba.health")

# The preStop hook writes this file when the pod starts to shut down. While it
# exists, /health returns 503, so Traffic Director and the readiness probe stop
# sending new requests before the Envoy sidecar closes its listener.
DRAIN_FILE = os.environ.get("SNUBA_DRAIN_FILE", "/tmp/snuba.down")

# /tmp is an emptyDir, so the file stays after a container restart in the same
# pod (for example after a liveness failure, which also runs preStop). Ignore a
# file that is older than this process, or the pod never becomes healthy again.
_PROCESS_STARTED_AT = time.time()


def is_draining() -> bool:
    try:
        return os.stat(DRAIN_FILE).st_mtime >= _PROCESS_STARTED_AT
    except OSError:
        return False


@dataclass
class HealthInfo:
    body: str
    status: int
    content_type: dict[str, str]


def get_health_info(thorough: bool | str) -> HealthInfo:
    start = time.time()

    draining = is_draining()
    body: Mapping[str, str | bool] = {"status": "draining" if draining else "ok"}
    payload = json.dumps(body)

    metrics.timing(
        "healthcheck.latency",
        time.time() - start,
        tags={"thorough": str(thorough), "draining": str(draining)},
    )

    return HealthInfo(
        body=payload,
        status=503 if draining else 200,
        content_type={"Content-Type": "application/json"},
    )
