import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import runtime_ready as runtime


class RuntimeReceipt(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.dist_dir = self.root / "fixturepkg-1.0.dist-info"
        self.dist_dir.mkdir()
        for name in runtime.METADATA_FILES:
            (self.dist_dir / name).write_bytes(f"fixture installed {name} metadata\r\n".encode())
        self.distribution = types.SimpleNamespace(version="1.0", files=[runtime.metadata.PackagePath(
            f"fixturepkg-1.0.dist-info/{name}") for name in runtime.METADATA_FILES], locate_file=lambda entry: self.root / str(entry))
        self.module = types.SimpleNamespace(__version__="1.0")
        self.version = mock.patch.object(runtime.metadata, "version", return_value="1.0").start()
        self.load = mock.patch.object(runtime.metadata, "distribution", return_value=self.distribution).start()
        # Scope the fake loader to the unit under test. Patching the global
        # importlib function also intercepts lazy stdlib imports (for example
        # sysconfig's ABI data on Python 3.14).
        self.importer = mock.Mock(return_value=self.module)
        mock.patch.object(runtime, "importlib", types.SimpleNamespace(import_module=self.importer)).start()
        self.addCleanup(mock.patch.stopall)
        self.receipt = self.root / "runtime-receipt.json"
        self.requirements = ["fixturepkg==1.0"]

    def committed(self):
        runtime.smoke(self.requirements, self.receipt)

    def test_legacy_matching_versions_need_smoke_then_warm_check_is_offline(self):
        self.assertEqual(runtime.check(self.requirements, self.receipt)[0], 4)
        self.importer.assert_not_called()
        self.committed()
        self.importer.assert_called_once_with("fixturepkg")
        self.importer.reset_mock()
        self.assertEqual(runtime.check(self.requirements, self.receipt)[0], 0)
        self.importer.assert_not_called()
        receipt = json.loads(self.receipt.read_text())
        self.assertEqual(receipt["seal"], runtime.seal(receipt["body"]))
        self.assertIn("not a full wheel payload audit", receipt["body"]["verification_scope"])
        wheel = receipt["body"]["distributions"]["fixturepkg"]["installed_metadata"]["WHEEL"]
        self.assertEqual(wheel["sha256"], runtime.sha256(self.dist_dir / "WHEEL"))

    def test_python_abi_change_requires_reinstall_even_with_same_pins(self):
        self.committed()
        changed = dict(runtime.abi(), soabi="different-abi")
        with mock.patch.object(runtime, "abi", return_value=changed):
            self.assertEqual(runtime.check(self.requirements, self.receipt)[0], 6)

    def test_pin_or_missing_distribution_requires_install(self):
        self.committed()
        self.assertEqual(runtime.check(["fixturepkg==2.0"], self.receipt)[0], 3)
        self.version.side_effect = runtime.metadata.PackageNotFoundError("fixturepkg")
        self.assertEqual(runtime.check(self.requirements, self.receipt)[0], 3)

    def test_metadata_or_receipt_change_cannot_be_reused(self):
        for filename in runtime.METADATA_FILES:
            with self.subTest(filename=filename):
                self.committed()
                path = self.dist_dir / filename
                path.write_bytes(path.read_bytes() + b"changed")
                self.assertEqual(runtime.check(self.requirements, self.receipt)[0], 6)
        self.committed()
        doc = json.loads(self.receipt.read_text())
        doc["seal"] = "0" * 64
        self.receipt.write_text(json.dumps(doc))
        self.assertEqual(runtime.check(self.requirements, self.receipt)[0], 6)

    def test_missing_wheel_metadata_is_a_concrete_repair_reason(self):
        (self.dist_dir / "WHEEL").unlink()
        code, reason = runtime.check(self.requirements, self.receipt)
        self.assertEqual(code, 6)
        self.assertIn("missing installed wheel WHEEL metadata", reason)

    def test_missing_binary_extension_fails_smoke_without_committing(self):
        self.importer.side_effect = ImportError("libfixture.so missing")
        with self.assertRaisesRegex(RuntimeError, "fixturepkg: libfixture.so missing"):
            self.committed()
        self.assertFalse(self.receipt.exists())

    def test_wrong_imported_version_or_metadata_mutation_during_smoke_is_refused(self):
        self.module.__version__ = "0.9"
        with self.assertRaisesRegex(RuntimeError, "imported version"):
            self.committed()
        self.module.__version__ = "1.0"

        def mutate(name):
            (self.dist_dir / "RECORD").write_text("changed while importing")
            return self.module
        self.importer.side_effect = mutate
        with self.assertRaisesRegex(RuntimeError, "changed during import smoke"):
            self.committed()
        self.assertFalse(self.receipt.exists())

    def test_ambiguous_or_unpinned_requirements_are_refused(self):
        for pins in ([], ["fixturepkg>=1.0"], ["fixturepkg=="], ["fixturepkg==1.0", "FixturePkg==1.0"]):
            with self.assertRaises(ValueError):
                runtime.pins(pins)

    def test_reviewed_rocm_packaging_marker_does_not_hide_other_version_changes(self):
        pin = "2.9.1+rocm7.2.1.lw.gitff65f5bc"
        self.assertTrue(runtime.imported_version_matches("torch", "2.9.1+rocm7.2.1.gitff65f5bc", pin))
        for actual in ("2.9.1", "2.9.1+cpu", "2.9.1+rocm7.2.1.gitother", "2.9.1+rocm7.3.gitff65f5bc"):
            self.assertFalse(runtime.imported_version_matches("torch", actual, pin))
        self.assertFalse(runtime.imported_version_matches("other", "2.9.1+rocm7.2.1.gitff65f5bc", pin))


if __name__ == "__main__":
    unittest.main()
