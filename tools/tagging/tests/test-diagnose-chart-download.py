#!/usr/bin/env python3

import base64
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "diagnose_chart_download", Path(__file__).resolve().parents[1] / "diagnose-chart-download.py",
)
diagnostic = importlib.util.module_from_spec(spec)
spec.loader.exec_module(diagnostic)


class ChartDownloadDiagnosticTests(unittest.TestCase):
    def test_signed_urls_are_redacted_in_error_output(self):
        text = (
            "Error fetching https://example.invalid/asset?jwt=private&se=secret#fragment\n"
            "Retry https://example.invalid/other?signature=hidden\n"
            "Public URL: https://example.invalid/asset"
        )
        self.assertEqual(diagnostic.redact(text), (
            "Error fetching https://example.invalid/asset?[redacted]\n"
            "Retry https://example.invalid/other?[redacted]\n"
            "Public URL: https://example.invalid/asset"
        ))

    def test_headers_report_expiry_without_tokens_or_cookies(self):
        payload = base64.urlsafe_b64encode(json.dumps({"exp": 1796119200}).encode()).decode().rstrip("=")
        token = f"header.{payload}.signature"
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            diagnostic.report_headers(
                f"HTTP/2 302\nLocation: https://example.invalid/asset?jwt={token}"
                "&se=2026-12-01T10%3A00%3A00Z\nSet-Cookie: private-cookie\nAge: 100\n"
            )
            diagnostic.report_headers(
                "Location: https://example.invalid/asset?jwt=malformed&se=not-a-date\n"
            )
        text = output.getvalue()
        self.assertNotIn(token, text)
        self.assertNotIn("private-cookie", text)
        self.assertNotIn("not-a-date", text)
        self.assertIn("Signed URL expiry: 2026-12-01T10:00:00+00:00", text)
        self.assertIn("JWT expiry (unverified claim): 2026-12-01T10:00:00+00:00", text)
        self.assertIn("Age: 100", text)
        self.assertIn("Could not decode JWT expiry metadata", text)
        self.assertIn("Could not decode signed URL expiry metadata", text)

    def test_probes_continue_after_failure_and_timeout(self):
        calls = []

        def run(command, **kwargs):
            calls.append(command)
            if len(calls) == 1:
                return subprocess.CompletedProcess(command, 0)
            if len(calls) == 2:
                return subprocess.CompletedProcess(command, 22, "HTTP/2 618\n", "jwt:expired")
            if len(calls) == 3:
                raise subprocess.TimeoutExpired(command, 45, stderr="https://example.invalid/?jwt=private")
            return subprocess.CompletedProcess(command, 0, "Final HTTP 200\n", "")

        output = io.StringIO()
        with patch.object(diagnostic.subprocess, "run", side_effect=run), contextlib.redirect_stdout(output):
            status = diagnostic.main()
        self.assertEqual(status, 1)
        self.assertEqual(len(calls), 5)
        self.assertEqual(calls[1][-1], diagnostic.ASSET_URL)
        self.assertEqual(calls[2][2], diagnostic.ASSET_URL)
        self.assertIn("?diagnostic=", calls[3][-1])
        self.assertIn("?diagnostic=", calls[4][2])
        self.assertNotEqual(calls[3][-1], calls[4][2])
        self.assertIn("timed out", output.getvalue())
        self.assertIn("One or more download probes failed", output.getvalue())
        self.assertNotIn("private", output.getvalue())


if __name__ == "__main__":
    unittest.main()
