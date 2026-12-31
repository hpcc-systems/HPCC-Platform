import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest


ACTION = Path(__file__).parents[2] / "actions/chainguard-compile/action.yml"


class ChainguardCompileTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.build_log = self.root / "build.json"
        script = self.root / "HPCC-Platform/dockerfiles/chainguard/build.sh"
        script.parent.mkdir(parents=True)
        script.write_text(
            f"#!{sys.executable}\n"
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "Path(os.environ['BUILD_LOG']).write_text(json.dumps({\n"
            "    'mode': os.environ['NUGET_MODE'],\n"
            "    'registry': os.environ['JFROG_REGISTRY'],\n"
            "    'authenticated': bool(os.environ['JFROG_USERNAME'] and os.environ['JFROG_PASSWORD']),\n"
            "    'args': sys.argv[1:],\n"
            "}))\n"
        )
        script.chmod(0o755)
        docker = self.root / "docker"
        docker.write_text("#!/bin/sh\ncat >/dev/null\n")
        docker.chmod(0o755)
        self.env = {
            **os.environ,
            "PATH": f"{self.root}:{os.environ['PATH']}",
            "GITHUB_WORKSPACE": str(self.root),
            "SOURCE_DIR": str(self.root / "HPCC-Platform"),
            "PROJECT_DIR": str(self.root / "LN"),
            "EDITION": "ln",
            "MODE": "chainguard",
            "ARCH": "amd64",
            "GLIBC": "",
            "GCC": "",
            "FORMATS": "apk",
            "BUILDER_IMAGE": "native:test",
            "JFROG_REGISTRY": "registry.example.test",
            "JFROG_USERNAME": "test-user",
            "JFROG_PASSWORD": "test-password",
            "NUGET_MODE": "readwrite",
            "RUN_ID": "42",
            "BUILD_LOG": str(self.build_log),
        }

    def run_action(self):
        self.build_log.unlink(missing_ok=True)
        script = textwrap.dedent(
            ACTION.read_text().split("      run: |\n", 1)[1]
            .split("\n    - name:", 1)[0]
        )
        return subprocess.run(
            ["bash", "-c", script],
            env=self.env,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_authenticated_cache_mode_reaches_build_script(self):
        for mode in ("off", "read", "readwrite"):
            with self.subTest(mode=mode):
                self.env["NUGET_MODE"] = mode
                result = self.run_action()
                self.assertEqual(result.returncode, 0, result.stderr)
                build = json.loads(self.build_log.read_text())
                self.assertEqual(build["mode"], mode)
                self.assertEqual(build["registry"], "registry.example.test")
                self.assertTrue(build["authenticated"])
                self.assertIn("--source-root", build["args"])
                self.assertIn("-DSIGN_MODULES=OFF", build["args"])

    def test_enabled_cache_rejects_missing_credentials_before_build(self):
        for missing in ("JFROG_REGISTRY", "JFROG_USERNAME", "JFROG_PASSWORD"):
            with self.subTest(missing=missing):
                env = self.env.copy()
                self.env[missing] = ""
                result = self.run_action()
                self.env = env
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("required", result.stderr)
                self.assertFalse(self.build_log.exists())

    def test_sysroot_modes_preserve_edition_flags_and_containerization(self):
        for edition in ("ln", "community"):
            for mode, glibc, gcc, formats in (
                ("bare", "2.34", "11", "deb,rpm"),
                ("ubuntu24", "2.39", "13", "deb"),
            ):
                with self.subTest(edition=edition, mode=mode):
                    self.env.update({
                        "EDITION": edition, "MODE": mode, "GLIBC": glibc,
                        "GCC": gcc, "FORMATS": formats, "BUILDER_IMAGE": "",
                    })
                    result = self.run_action()
                    self.assertEqual(result.returncode, 0, result.stderr)
                    args = json.loads(self.build_log.read_text())["args"]
                    self.assertEqual(args[args.index("--glibc") + 1], glibc)
                    self.assertEqual(args[args.index("--gcc") + 1], gcc)
                    self.assertEqual(args[args.index("-f") + 1], formats)
                    self.assertNotIn("-i", args)
                    self.assertEqual("--containerized" in args, mode == "ubuntu24")
                    self.assertEqual("-DBUILD_LEVEL=INTERNAL" in args, edition == "ln")
                    self.assertEqual("-DSIGN_MODULES=OFF" in args, edition == "ln")

    def test_invalid_cache_mode_stops_before_build(self):
        self.env["NUGET_MODE"] = "invalid"
        result = self.run_action()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("Invalid NuGet cache mode", result.stderr)
        self.assertFalse(self.build_log.exists())


if __name__ == "__main__":
    unittest.main()
