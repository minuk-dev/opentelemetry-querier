import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from lint_modules import batches, lint


class LintModulesTest(unittest.TestCase):
    def test_discovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for directory in ("z", "b", "a", ".git/hidden"):
                (root / directory).mkdir(parents=True)
                (root / directory / "go.mod").touch()
            self.assertEqual(batches(root, 2), [
                {"batch": 1, "modules": ["a", "z"]},
                {"batch": 2, "modules": ["b"]},
            ])
            (root / "a/new module").mkdir()
            (root / "a/new module/go.mod").touch()
            self.assertEqual(batches(root, 2)[1]["modules"], ["a/new module", "z"])

    @patch("lint_modules.subprocess.run")
    def test_failure_does_not_skip_later_modules(self, run):
        run.side_effect = [subprocess.CompletedProcess([], code) for code in (1, 0)]
        self.assertEqual(lint(["first", "second"]), 1)
        self.assertEqual([call.kwargs["cwd"] for call in run.call_args_list], ["first", "second"])


if __name__ == "__main__":
    unittest.main()
