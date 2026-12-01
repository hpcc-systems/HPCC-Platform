#!/usr/bin/env python3

import base64
import json
import os
import re
import subprocess
import tempfile
import uuid
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlsplit, urlunsplit


ASSET_URL = "https://github.com/grafana/helm-charts/releases/download/promtail-6.17.1/promtail-6.17.1.tgz"
HEADERS = {
    "date", "location", "age", "cache-control", "expires", "server",
    "x-cache", "x-cache-hits", "x-served-by", "x-github-request-id",
}


def redact(text):
    def clean(match):
        url = urlsplit(match.group())
        return urlunsplit((
            url.scheme, url.netloc, url.path,
            "[redacted]" if url.query else "", "",
        ))

    return re.sub(r"""https?://[^\s<>"']+""", clean, text)


def report_headers(output):
    for line in output.splitlines():
        name, separator, value = line.partition(":")
        if line.startswith(("HTTP/", "Final HTTP")) or name.lower() in HEADERS:
            print(redact(line), flush=True)
        if separator and name.lower() == "location":
            query = parse_qs(urlsplit(value.strip()).query)
            if "se" in query:
                try:
                    expiry = datetime.fromisoformat(query["se"][0])
                    print(f"Signed URL expiry: {expiry.isoformat()}", flush=True)
                except ValueError:
                    print("Could not decode signed URL expiry metadata", flush=True)
            if "jwt" in query:
                try:
                    payload = query["jwt"][0].split(".")[1]
                    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
                    expiry = datetime.fromtimestamp(claims["exp"], timezone.utc)
                    print(f"JWT expiry (unverified claim): {expiry.isoformat()}", flush=True)
                except (IndexError, ValueError, KeyError, TypeError, OverflowError):
                    print("Could not decode JWT expiry metadata", flush=True)


def main():
    print(f"UTC time: {datetime.now(timezone.utc).isoformat()}", flush=True)
    print("Fresh download probes; these do not capture Helm's original failed request.", flush=True)
    failed = False
    with tempfile.TemporaryDirectory(prefix="chart-download-") as directory:
        env = os.environ.copy()
        for setting in ("HELM_CACHE_HOME", "HELM_CONFIG_HOME", "HELM_DATA_HOME"):
            env[setting] = os.path.join(directory, setting.lower())
        subprocess.run(["helm", "version", "--short"], env=env, check=True)
        for cache_busted in (False, True):
            for client in ("curl", "helm"):
                label = f"{client}: {'cache-busted' if cache_busted else 'normal'} URL"
                url = ASSET_URL
                if cache_busted:
                    url += f"?diagnostic={uuid.uuid4().hex}"
                print(f"\n--- {label} ---", flush=True)
                print(f"Request UTC time: {datetime.now(timezone.utc).isoformat()}", flush=True)
                if client == "curl":
                    command = [
                        "curl", "--silent", "--show-error", "--fail", "--location",
                        "--max-time", "30", "--dump-header", "-",
                        "--output", os.path.join(directory, "promtail.tgz"),
                        "--write-out", "\nFinal HTTP %{http_code}\n", url,
                    ]
                else:
                    command = ["helm", "pull", url, "--debug", "--destination", directory]
                try:
                    result = subprocess.run(
                        command, env=env, capture_output=True, text=True, timeout=45,
                    )
                except subprocess.TimeoutExpired:
                    print(f"{label}: timed out after 45 seconds", flush=True)
                    failed = True
                    continue
                if client == "curl":
                    report_headers(result.stdout)
                else:
                    print(redact(result.stdout), flush=True)
                print(redact(result.stderr), flush=True)
                print(f"Exit status: {result.returncode}", flush=True)
                failed |= result.returncode != 0
    if failed:
        print("One or more download probes failed; see comparisons above.", flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
