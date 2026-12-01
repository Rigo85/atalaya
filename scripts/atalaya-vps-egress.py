#!/usr/bin/env python3
"""Measured outbound bytes on the attached VNIC, not billable Internet egress."""
import json
import math
import os
import re
import shutil
import subprocess
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

LIMA = ZoneInfo("America/Lima")
HOUR = timedelta(hours=1)


def metadata(key):
    req = urllib.request.Request("http://169.254.169.254/opc/v2/" + key,
                                 headers={"Authorization": "Bearer Oracle"})
    with urllib.request.urlopen(req, timeout=4) as response:
        return json.load(response)


def iso(value):
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def integer(value):
    if type(value) not in (float, int) or not math.isfinite(value) or value < 0 or int(value) != value:
        raise ValueError("invalid metric value")
    return int(value)


def points(payload, vnic, start, end):
    series = payload["data"]
    if len(series) != 1 or series[0]["dimensions"]["resourceId"] != vnic:
        raise ValueError("missing or ambiguous metric stream")
    result = {}
    for point in series[0]["aggregated-datapoints"]:
        t = datetime.fromisoformat(point["timestamp"].replace("Z", "+00:00"))
        if t.utcoffset() is None or t.minute or t.second or t.microsecond:
            raise ValueError("unaligned metric window")
        # OCI labels windows by their end; the point at midnight belongs to the previous day.
        if t == start:
            continue
        if t in result or not start < t <= end:
            raise ValueError("duplicate or unexpected metric window")
        result[t] = integer(point["value"])
    return result


def report(now, vnic, query):
    end = now.astimezone(LIMA).replace(minute=0, second=0, microsecond=0)
    day = end.replace(hour=0)
    month = day.replace(day=1)
    if end == month:
        raise ValueError("no closed window in this month")
    sizes, counts = [points(query(op, month, end), vnic, month, end) for op in ("sum", "count")]
    if any(n > 60 for n in counts.values()):
        raise ValueError("unexpected number of minute samples")
    # Different queries can see the newest bucket at slightly different times.
    # An unpaired byte count cannot be advertised as measured coverage.
    measured = {t for t in sizes.keys() & counts.keys() if counts[t] > 0}
    if not measured:
        raise ValueError("no measured traffic samples")
    result = {"source": "vnic", "through": iso(end), "sampled_at": iso(now)}
    for period, start in (("day", day), ("month", month)):
        windows = [t for t in measured if start < t]
        result[period + "_bytes"] = sum(sizes[t] for t in windows)
        result[period + "_minutes"] = sum(counts[t] for t in windows)
        result[period + "_expected"] = (end - start) // timedelta(minutes=1)
    return result


def main():
    instance, vnics = metadata("instance/"), metadata("vnics/")
    if len(vnics) != 1 or not re.fullmatch(r"ocid1\.vnic\.[A-Za-z0-9._-]+", vnics[0]["vnicId"]):
        raise ValueError("single attached VNIC required")
    vnic = vnics[0]["vnicId"]
    cli = shutil.which("oci") or os.path.expanduser("~/.local/bin/oci")

    def query(op, start, end):
        p = subprocess.run([cli, "monitoring", "metric-data", "summarize-metrics-data",
                            "--auth", "instance_principal", "--compartment-id", instance["compartmentId"],
                            "--namespace", "oci_vcn", "--query-text",
                            f'VnicToNetworkBytes[1h]{{resourceId = "{vnic}"}}.{op}()',
                            "--resolution", "1h", "--start-time", iso(start),
                            "--end-time", iso(end + timedelta(seconds=1))],
                           capture_output=True, text=True, timeout=20, check=True)
        return json.loads(p.stdout)

    print(json.dumps(report(datetime.now(LIMA), vnic, query), separators=(",", ":")))


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, IndexError, TypeError, ValueError, subprocess.SubprocessError):
        sys.exit("OCI egress: no se pudo validar la medicion")
