import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).parents[1] / "ci_vars.py"
MATRIX = Path(__file__).parents[2] / "ci" / "matrix.json"


class CiVarsTests(unittest.TestCase):
    def run_script(self, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            check=False,
            capture_output=True,
            text=True,
        )

    def test_candidate_branch_plan_expands_arches_without_publish(self):
        result = self.run_script(
            "plan", "--matrix", str(MATRIX), "--edition", "community",
            "--ref", "refs/heads/candidate-10.4.x",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads(result.stdout)
        self.assertEqual(len(plan["matrix"]), 4)
        self.assertEqual({cell["arch"] for cell in plan["matrix"]}, {"amd64", "arm64"})
        self.assertEqual(
            plan["verify_matrix"][0],
            {"distro": "ubuntu:22.04", "arch": "amd64", "runner": "ubuntu-24.04"},
        )
        self.assertEqual(len(plan["image_matrix"]), 2)
        self.assertEqual({cell["mode"] for cell in plan["image_matrix"]}, {"ubuntu24"})
        self.assertFalse(plan["publish"])

    def test_future_candidate_branch_uses_default_matrix(self):
        result = self.run_script(
            "plan", "--matrix", str(MATRIX), "--edition", "community",
            "--ref", "refs/heads/candidate-11.2.x",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads(result.stdout)
        self.assertEqual(plan["branch"], "11.2.x")
        self.assertEqual(len(plan["matrix"]), 4)
        self.assertEqual(len(plan["verify_matrix"]), 8)

    def test_future_release_tag_uses_default_matrix(self):
        result = self.run_script(
            "plan", "--matrix", str(MATRIX), "--edition", "community",
            "--ref", "refs/tags/community_11.2.3-1",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads(result.stdout)
        self.assertEqual(plan["branch"], "11.2.x")
        self.assertEqual(plan["version"], "11.2.3")
        self.assertEqual(len(plan["matrix"]), 4)

    def test_internal_tag_selects_ln_matrix_and_tag_version(self):
        result = self.run_script(
            "plan", "--matrix", str(MATRIX), "--edition", "ln",
            "--ref", "refs/tags/internal_10.4.85-1",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads(result.stdout)
        self.assertEqual(plan["version"], "10.4.85")
        self.assertEqual(len(plan["matrix"]), 6)
        self.assertEqual(
            {
                (cell["mode"], cell["glibc"], cell["gcc"], cell["formats"], cell["arch"])
                for cell in plan["matrix"]
            },
            {
                (mode, glibc, gcc, formats, arch)
                for mode, glibc, gcc, formats in (
                    ("chainguard", "", "", "apk"),
                    ("bare", "2.34", "11", "deb,rpm"),
                    ("ubuntu24", "2.39", "13", "deb"),
                )
                for arch in ("amd64", "arm64")
            },
        )
        self.assertEqual(len(plan["verify_matrix"]), 10)
        self.assertEqual(
            {(cell["mode"], cell["distro"], cell["arch"]) for cell in plan["verify_matrix"]},
            {
                (mode, distro, arch)
                for mode, distros in (
                    ("bare", ("ubuntu:22.04", "ubuntu:24.04", "rockylinux:9", "rockylinux:10")),
                    ("ubuntu24", ("ubuntu:24.04",)),
                )
                for distro in distros
                for arch in ("amd64", "arm64")
            },
        )
        self.assertFalse(plan["publish"])

    def test_ln_verification_respects_branch_specific_modes_and_architectures(self):
        cases = (
            ({"mode": "chainguard", "glibc": "", "gcc": "", "formats": "apk"}, []),
            (
                {"mode": "bare", "glibc": "2.34", "gcc": "11", "formats": "deb,rpm"},
                ["ubuntu:22.04", "ubuntu:24.04", "rockylinux:9", "rockylinux:10"],
            ),
        )
        for variant, distros in cases:
            with self.subTest(mode=variant["mode"]), tempfile.TemporaryDirectory() as directory:
                data = json.loads(MATRIX.read_text())
                data["branches"]["10.4.x"] = {
                    **data["defaults"], "ln": [variant], "architectures": ["arm64"],
                }
                matrix = Path(directory) / "matrix.json"
                matrix.write_text(json.dumps(data))
                result = self.run_script(
                    "plan", "--matrix", str(matrix), "--edition", "ln",
                    "--ref", "refs/heads/candidate-10.4.x",
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                plan = json.loads(result.stdout)
                self.assertEqual(
                    plan["verify_matrix"],
                    [
                        {
                            "mode": variant["mode"], "distro": distro,
                            "arch": "arm64", "runner": "ubuntu-24.04-arm",
                        }
                        for distro in distros
                    ],
                )

    def test_rejects_refs_outside_supported_candidate_branch(self):
        result = self.run_script(
            "plan", "--matrix", str(MATRIX), "--edition", "community",
            "--ref", "refs/heads/master",
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("Unsupported candidate branch or release tag ref", result.stderr)

    def test_rejects_tag_for_different_edition(self):
        result = self.run_script(
            "plan", "--matrix", str(MATRIX), "--edition", "community",
            "--ref", "refs/tags/internal_10.4.85-1",
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("does not match requested edition", result.stderr)

    def test_tags_include_immutable_and_move_forward_candidates(self):
        result = self.run_script(
            "tags", "--tag", "community_10.4.85-1",
            "--branch", "candidate-10.4.x", "--date", "2026-12-21",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        tags = json.loads(result.stdout)
        self.assertEqual(tags["immutable"], "10.4.85-1-os2026.12.21")
        self.assertEqual(tags["floating"], ["10.4", "10.4.85", "10.4.85-1", "candidate-10.4.x"])

    def test_output_file_encodes_matrix_as_single_line_json(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            result = self.run_script(
                "plan", "--matrix", str(MATRIX), "--edition", "community",
                "--ref", "candidate-10.4.x", "--output", str(output),
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = output.read_text(encoding="utf-8").splitlines()
            self.assertTrue(any(line.startswith("matrix=[") for line in lines), lines)


if __name__ == "__main__":
    unittest.main()
