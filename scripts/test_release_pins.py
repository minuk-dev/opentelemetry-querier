import unittest
from pathlib import Path

from release_pins import ROOT, prepare, verify


class ReleasePinsTest(unittest.TestCase):
    def test_candidate_versions(self):
        path = Path(__file__).resolve().parents[1] / "examples/standalone/builder.yaml"
        source = path.read_text()
        example = source + "\nprocessors:\n  - gomod: example.com/plugin@v1.2.3\n"
        version = "v0.42.0-rc.1"
        for invalid in ("latest", "main", "v1", "v0.1.0\n"):
            with self.subTest(version=invalid), self.assertRaises(ValueError):
                prepare(example, invalid)
        candidate = prepare(example, version)
        self.assertIn("core_version: " + version, candidate)
        self.assertIn("example.com/plugin@v1.2.3", candidate)
        modules = ["querier", "acceptor/prometheusacceptor", "dispatcher/prometheusdispatcher"]
        for module in modules[1:]:
            self.assertIn(ROOT + module + "@" + version, candidate)
        resolved = [ROOT + module + " " + version for module in modules]
        verify(candidate, version, resolved + ["example.com/plugin v1.2.3"])
        for bad in (resolved[:-1], resolved + [ROOT + "qdata v0.1.0"], [resolved[0] + " replaced"] + resolved[1:]):
            with self.assertRaises(ValueError):
                verify(candidate, version, bad)
        self.assertEqual(source, path.read_text())


if __name__ == "__main__":
    unittest.main()
