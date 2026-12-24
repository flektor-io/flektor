"""Send orders to the server for some seconds and check that each one ran once and succeeded.

A failed request is sent again with the same idempotency key, as a client must do. Usage:
TOKEN=<token> python3 load.py <seconds>
"""

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

API = os.environ.get("API", "http://flektor-server:3000") + "/flektor.api.v1.WorkflowService/"
HEADERS = {"authorization": "Bearer " + os.environ["TOKEN"], "content-type": "application/json"}
SCOPE = {"organization": "acme", "project": "orders", "environment": "test"}
RUN = str(time.time_ns())
LIMIT = 60.0
requests, failures, results, errors = [], [], {}, []


def call(method, body):
    """Repeat one request until the server answers it."""
    until = time.monotonic() + LIMIT
    while True:
        requests.append(1)
        try:
            data = json.dumps({"scope": SCOPE, **body}).encode()
            request = urllib.request.Request(API + method, data, HEADERS)
            return json.load(urllib.request.urlopen(request, timeout=5))
        except (OSError, ValueError) as error:
            failures.append(type(error).__name__ + (f" {error.code}" if isinstance(error, urllib.error.HTTPError) else ""))
            if time.monotonic() > until:
                raise
            time.sleep(0.2)


def orders(client, stop):
    number = 0
    while time.monotonic() < stop:
        key = f"{RUN}-{client}-{number}"
        number += 1
        try:
            started = call("StartWorkflow", {
                "workflowId": "order", "workflowVersion": "1.0.0", "inputJson": "{}", "idempotencyKey": key,
            })
            until = time.monotonic() + LIMIT
            status = {}
            while not status.get("terminal") and time.monotonic() < until:
                time.sleep(0.1)
                status = call("GetWorkflowStatus", {"execution": started["execution"]})
            results[key] = (started["execution"]["executionId"], status.get("status"))
        except Exception as error:  # noqa: BLE001 - the summary reports every kind of failure
            errors.append(f"{key}: {error!r}")


stop = time.monotonic() + float(sys.argv[1])
threads = [threading.Thread(target=orders, args=(client, stop)) for client in range(4)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
finished = [status for _, status in results.values()].count("succeeded")
print(json.dumps({
    "orders": len(results) + len(errors), "succeeded": finished, "executions": len({name for name, _ in results.values()}),
    "requests": len(requests), "repeatedRequests": len(failures), "kinds": sorted(set(failures)),
}))
sys.exit(bool(errors) or finished != len(results) or not results)
