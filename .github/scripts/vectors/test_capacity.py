"""Cold-run storage admission before paying for inference."""
from contextlib import contextmanager, redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import capacity


class CapacityPreflight(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.work = self.root / "work"
        self.state = self.root / "state"
        self.work.mkdir()
        self.state.mkdir()
        self.warehouse = self.state / "warehouse"
        self.estimate = {
            "schema_version": 1, "dimension": 768, "vectors_to_embed": 4096,
            "codec": "i8-sym-vec",
            "slots_upper": 32768, "base_upper_bytes": 128 * capacity.MIB,
            "assembly_additional_upper_bytes": (3 * 128 + 2 * 32) * capacity.MIB,
            "shard_bytes": 4096 * (768 * 4 + 32),
            "warehouse_append_bytes": 4096 * (768 * 4 + 32 + 40),
        }
        environment = mock.patch.dict(os.environ, {
            "VECTORS_HOST_FREE_PATH": "", "VECTORS_WORK_HOST_FREE_PATH": "",
            "VECTORS_STATE_HOST_FREE_PATH": ""})
        environment.start()
        self.addCleanup(environment.stop)

    @contextmanager
    def volumes(self, devices, free):
        """Model separate mounts without needing privileged mount operations."""
        original = Path.stat
        def stat(path, *args, **kwargs):
            value = original(path, *args, **kwargs)
            device = devices.get(Path(path))
            if device is None:
                return value
            values = list(value)
            values[2] = device
            return os.stat_result(values)
        def usage(path):
            return types.SimpleNamespace(free=free[Path(path)])
        with mock.patch.object(Path, "stat", stat), \
             mock.patch.object(capacity.shutil, "disk_usage", side_effect=usage):
            yield

    def test_embedding_can_fit_while_whole_remainder_fails_before_inference(self):
        budgets = capacity.cold_run_budgets(self.estimate)
        free = 2 * self.estimate["shard_bytes"]
        with self.volumes({self.work: 1, self.state: 1}, {self.work: free}):
            stage = capacity.check(self.work, self.estimate["shard_bytes"], 0)
            remainder = capacity.cold_run_checks(budgets, self.work, self.state, 0)
        self.assertTrue(stage[0]["passed"])
        self.assertFalse(remainder[0]["passed"])
        self.assertGreater(remainder[0]["additional_bytes"], free)
        self.assertGreater(budgets["work"]["full_ledger_backup"], 0)
        self.assertGreater(budgets["state"]["ledger_next_base_copy"], 0)
        self.assertGreaterEqual(budgets["work"]["publication_digest_fallback"],
                                capacity.compression_bound(self.estimate["base_upper_bytes"]))

    def test_cold_forecast_keeps_one_bounded_pilot_on_work_even_if_inference_fits(self):
        budgets = capacity.cold_run_budgets(self.estimate)
        pilot = capacity.pilot_storage_bound(768, 1024, False)
        self.assertEqual(budgets["work"]["retained_retrieval_pilot"], pilot)
        self.assertEqual(budgets["work"]["retained_shards"], self.estimate["shard_bytes"])
        self.assertNotIn("retained_retrieval_pilot", budgets["state"])
        without_pilot = budgets["work_bytes"] - pilot
        with self.volumes({self.work: 1, self.state: 2},
                          {self.work: without_pilot, self.state: 100 * capacity.GIB}):
            checks = capacity.cold_run_checks(budgets, self.work, self.state, 0)
        self.assertFalse(next(row for row in checks if row["roles"] == ["work"])["passed"])
        # More full-run vectors do not increase the protocol-limited pilot copy.
        larger = dict(self.estimate, vectors_to_embed=8192,
            shard_bytes=2 * self.estimate["shard_bytes"],
            warehouse_append_bytes=2 * self.estimate["warehouse_append_bytes"])
        self.assertEqual(capacity.cold_run_budgets(larger)["work"]["retained_retrieval_pilot"], pilot)
        small = dict(self.estimate, vectors_to_embed=7)
        self.assertEqual(capacity.cold_run_budgets(small)["work"]["retained_retrieval_pilot"],
                         capacity.pilot_storage_bound(768, 7, False))

    def test_pilot_bound_covers_full_rotation_and_retained_binary_copies(self):
        for dimension, keys in ((1, 1), (768, 1024), (8192, 1024)):
            with self.subTest(dimension=dimension, keys=keys):
                plain = capacity.pilot_storage_bound(dimension, keys, False)
                rotated = capacity.pilot_storage_bound(dimension, keys, True)
                self.assertIsInstance(plain, int)
                # Derived raw sample + warehouse + three f32-sized candidates;
                # no alias, reduced layout or compression savings are assumed.
                self.assertGreater(plain, 5 * keys * 4 * dimension)
                self.assertGreater(rotated, plain)
                matrix = 4 * dimension * dimension
                # Three segment parameter sections, two hex ledger sections and
                # a separate fitted-rotation file survive at the same peak.
                self.assertGreaterEqual(rotated - plain, 7 * matrix)
        self.assertGreater(capacity.pilot_storage_bound(768, 1024, False),
                           capacity.pilot_storage_bound(768, 1, False))

    def test_pilot_bound_rejects_unbounded_or_ambiguous_protocol_inputs(self):
        for dimension, keys, rotated in (
            (0, 1, False), (8193, 1, False), (True, 1, False),
            (1.0, 1, False), (float("inf"), 1, False),
            (1, 0, False), (1, 1025, False), (1, True, False),
            (1, float("nan"), False), (1, 1, 0), (1, 1, "false"),
        ):
            with self.subTest(dimension=dimension, keys=keys, rotated=rotated):
                with self.assertRaises(ValueError):
                    capacity.pilot_storage_bound(dimension, keys, rotated)

    def publication_fixture(self):
        release, previous, chain, delta = [self.work / name for name in ("release", "previous", "chain", "delta")]
        for directory in (release, previous, delta):
            directory.mkdir()
            (directory / "segment.oxv").write_bytes(b"s" * 400)
            (directory / "release.json").write_bytes(b"r" * 100)
        for name, size in (("ledger-v2.manifest.json", 200), ("ledger-v2.keys", 96),
                           ("pairs-v2.bin", 80), ("occurrences-v2.bin", 132)):
            (release / name).write_bytes(b"l" * size)
        # The old chain can dwarf today's base/warehouse append estimate.
        (chain / "base").mkdir(parents=True)
        (chain / "delta-1").mkdir()
        (chain / "base" / "segment.oxv").write_bytes(b"b" * 5000)
        (chain / "delta-1" / "segment.oxv").write_bytes(b"d" * 7000)
        rotation = self.work / "rotation.bin"
        rotation.write_bytes(b"m" * 1024)
        upload = self.work / "base.oxv.zst"
        upload.write_bytes(b"z" * 300)
        return {"release": release, "keep_base": True, "previous_release": previous,
                "previous_chain": chain, "delta": delta, "chain_count": 2,
                "chain_limit": 4, "rotation": rotation, "upload_assets": [upload]}

    def test_publication_uses_full_actual_chain_and_preserves_volume_boundary(self):
        args = self.publication_fixture()
        budgets = capacity.publication_budgets(**args)
        state = budgets["state"]
        self.assertEqual(state["retained_previous_chain"], 12_000)
        self.assertEqual(state["retained_new_delta"], 500)
        self.assertEqual(state["retained_base"], 500)
        self.assertEqual(state["core_ledger"], 508)
        self.assertEqual(state["retained_rotation"], 1024)
        self.assertEqual(budgets["chain_source"], "previous_chain")
        self.assertGreaterEqual(budgets["work"]["one_asset_digest_fallback"],
                                capacity.compression_bound(512 * capacity.MIB))
        with self.volumes({self.work: 1, self.state: 2},
                          {self.work: 100 * capacity.GIB, self.state: budgets["state_bytes"] - 1}):
            checks = capacity.cold_run_checks(budgets, self.work, self.state, 0)
        self.assertFalse(next(row for row in checks if row["roles"] == ["state"])["passed"])
        self.assertTrue(next(row for row in checks if row["roles"] == ["work"])["passed"])
        # At the chain limit, the shell copies the frozen base rather than its
        # complete old chain. Compression/assets already exist and are excluded.
        rollover = capacity.publication_budgets(**dict(args, chain_count=4))
        self.assertEqual(rollover["state"]["retained_previous_chain"], 500)
        self.assertEqual(rollover["chain_source"], "previous_release")
        self.assertEqual(rollover["state_bytes"], budgets["state_bytes"] - 11_500)

    def test_publication_optional_base_backup_and_large_asset_fallback(self):
        args = self.publication_fixture()
        no_delta = capacity.publication_budgets(**dict(args, delta=None, keep_base=False,
                                                       rotation=None, upload_assets=[]))
        self.assertEqual(no_delta["chain_source"], "none")
        self.assertEqual(no_delta["state"]["retained_base"], 0)
        self.assertEqual(no_delta["state"]["retained_previous_chain"], 0)
        self.assertEqual(no_delta["work"]["full_core_backup"], 0)
        # Sparse fixture verifies admission accounting without allocating 2 GiB.
        with args["upload_assets"][0].open("wb") as stream:
            stream.truncate(2 * capacity.GIB)
        budgets = capacity.publication_budgets(**args)
        self.assertEqual(budgets["largest_upload_asset_bytes"], 2 * capacity.GIB)
        self.assertEqual(budgets["work"]["one_asset_digest_fallback"], 2 * capacity.GIB)

    def test_publication_rejects_missing_chain_symlink_or_incomplete_ledger(self):
        args = self.publication_fixture()
        for override in ({"keep_base": 1}, {"chain_count": True}, {"chain_limit": 0},
                         {"previous_chain": None}, {"upload_assets": "asset"}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                capacity.publication_budgets(**dict(args, **override))
        link = args["previous_chain"] / "link"
        link.symlink_to(args["release"])
        with self.assertRaisesRegex(ValueError, "symbolic"):
            capacity.publication_budgets(**args)
        link.unlink()
        (args["release"] / "ledger-v2.keys").unlink()
        with self.assertRaisesRegex(ValueError, "complete core ledger"):
            capacity.publication_budgets(**args)

    def test_same_device_combines_allocations_and_charges_reserves_once(self):
        budgets = capacity.cold_run_budgets(self.estimate)
        pending, reserve = 3 * capacity.MIB, capacity.MIB
        expected = budgets["work_bytes"] + budgets["state_bytes"] + pending
        with self.volumes({self.work: 7, self.state: 7}, {self.work: expected + reserve}):
            checks = capacity.cold_run_checks(budgets, self.work, self.state, reserve,
                                              pending_upload_bytes=pending)
        self.assertEqual(len(checks), 1)
        self.assertEqual(checks[0]["roles"], ["state", "work"])
        self.assertEqual(checks[0]["additional_bytes"], expected)
        self.assertTrue(checks[0]["passed"])

    def test_independent_work_volume_cannot_borrow_the_state_volumes_free_bytes(self):
        budgets = capacity.cold_run_budgets(self.estimate)
        pending, reserve = 789, 123
        free = {self.work: budgets["work_bytes"] + pending + reserve - 1,
                self.state: 100 * capacity.GIB}
        with self.volumes({self.work: 1, self.state: 2}, free):
            checks = capacity.cold_run_checks(budgets, self.work, self.state, reserve,
                                              pending_upload_bytes=pending)
        self.assertEqual(len(checks), 2)
        by_role = {tuple(row["roles"]): row for row in checks}
        self.assertFalse(by_role[("work",)]["passed"])
        self.assertTrue(by_role[("state",)]["passed"])
        self.assertEqual(by_role[("state",)]["additional_bytes"], budgets["state_bytes"] + pending)

    def test_two_guest_volumes_share_one_physical_wsl_budget(self):
        budgets = capacity.cold_run_budgets(self.estimate)
        host_a, host_b = self.root / "host-a", self.root / "host-b"
        host_a.mkdir(); host_b.mkdir()
        pending, reserve = 1000, 100
        total = budgets["work_bytes"] + budgets["state_bytes"] + pending
        devices = {self.work: 1, self.state: 2, host_a: 99, host_b: 99}
        free = {self.work: 100 * capacity.GIB, self.state: 100 * capacity.GIB,
                host_a: total + reserve - 1, host_b: total + reserve - 1}
        with self.volumes(devices, free):
            checks = capacity.cold_run_checks(budgets, self.work, self.state, reserve,
                pending_upload_bytes=pending, work_host_path=host_a, state_host_path=host_b)
        guest = [row for row in checks if row["kind"] == "filesystem"]
        physical = [row for row in checks if row["kind"] == "wsl_host"]
        self.assertTrue(all(row["passed"] for row in guest))
        self.assertEqual(len(physical), 1)
        self.assertEqual(physical[0]["additional_bytes"], total)
        self.assertFalse(physical[0]["passed"])

    def test_explicit_host_for_one_path_covers_both_on_the_same_guest_device(self):
        budgets = capacity.cold_run_budgets(self.estimate)
        host = self.root / "host"
        host.mkdir()
        with self.volumes({self.work: 1, self.state: 1, host: 2},
                          {self.work: 100 * capacity.GIB, host: 100 * capacity.GIB}):
            checks = capacity.cold_run_checks(budgets, self.work, self.state, 0,
                                              state_host_path=host)
        physical = next(row for row in checks if row["kind"] == "wsl_host")
        self.assertEqual(physical["artifact_bytes"], budgets["work_bytes"] + budgets["state_bytes"])
        self.assertEqual(physical["roles"], ["state", "work"])

    def test_distinct_physical_volumes_are_checked_separately(self):
        budgets = capacity.cold_run_budgets(self.estimate)
        host_a, host_b = self.root / "host-a", self.root / "host-b"
        host_a.mkdir(); host_b.mkdir()
        devices = {self.work: 1, self.state: 2, host_a: 3, host_b: 4}
        free = {self.work: 100 * capacity.GIB, self.state: 100 * capacity.GIB,
                host_a: 100 * capacity.GIB, host_b: budgets["state_bytes"] - 1}
        with self.volumes(devices, free):
            checks = capacity.cold_run_checks(budgets, self.work, self.state, 0,
                                              work_host_path=host_a, state_host_path=host_b)
        physical = {row["device"]: row for row in checks if row["kind"] == "wsl_host"}
        self.assertTrue(physical[3]["passed"])
        self.assertFalse(physical[4]["passed"])
        with self.volumes(devices, free):
            with self.assertRaisesRegex(ValueError, "unavailable"):
                capacity.cold_run_checks(budgets, self.work, self.state, 0,
                                         work_host_path=self.root / "missing-host")

    def test_same_guest_volume_cannot_claim_two_different_host_volumes(self):
        budgets = capacity.cold_run_budgets(self.estimate)
        host_a, host_b = self.root / "host-a", self.root / "host-b"
        host_a.mkdir(); host_b.mkdir()
        with self.volumes({self.work: 1, self.state: 1, host_a: 2, host_b: 3}, {}):
            with self.assertRaisesRegex(ValueError, "two different"):
                capacity.cold_run_checks(budgets, self.work, self.state, 0,
                                         work_host_path=host_a, state_host_path=host_b)

    def test_previous_chain_and_old_index_raise_the_correct_future_allocations(self):
        baseline = capacity.cold_run_budgets(self.estimate)
        chain = 2 * self.estimate["base_upper_bytes"]
        with_previous = capacity.cold_run_budgets(self.estimate, known_chain_bytes=chain,
                                                 warehouse_index_bytes=12345)
        self.assertGreater(with_previous["delta_upper_bytes"], self.estimate["base_upper_bytes"])
        self.assertGreater(with_previous["work_bytes"], baseline["work_bytes"] + chain)
        self.assertGreater(with_previous["state_bytes"], baseline["state_bytes"] + chain)
        self.assertGreater(with_previous["work"]["previous_and_chain_candidate_copies"], chain)
        self.assertEqual(with_previous["state"]["warehouse_old_index_rewrite"], 12345)
        self.assertEqual(baseline["delta_upper_bytes"], 0)
        self.assertEqual(baseline["state"]["warehouse_old_index_rewrite"], 0)
        self.warehouse.mkdir()
        (self.warehouse / "index.bin").write_bytes(b"x" * 12345)
        self.assertEqual(capacity.warehouse_index_size(self.warehouse), 12345)
        (self.warehouse / "index.bin").unlink()
        (self.warehouse / "index.bin").symlink_to(self.root / "missing")
        with self.assertRaisesRegex(ValueError, "symbolic"):
            capacity.warehouse_index_size(self.warehouse)

    def test_empty_optimistic_and_non_integer_estimates_do_not_admit_inference(self):
        invalid = [dict(self.estimate, **{key: value}) for key, value in (
            ("schema_version", 2), ("schema_version", True), ("base_upper_bytes", 0), ("shard_bytes", 0),
            ("warehouse_append_bytes", self.estimate["shard_bytes"]),
            ("assembly_additional_upper_bytes", 3 * self.estimate["base_upper_bytes"]),
            ("vectors_to_embed", 0), ("dimension", 0), ("dimension", 8193), ("slots_upper", 1),
            ("codec", "unknown"), ("codec", None), ("codec", []),
            ("shard_bytes", -1), ("shard_bytes", True), ("shard_bytes", 1.9),
            ("shard_bytes", float("inf")), ("shard_bytes", float("nan")),
        )]
        for estimate in invalid:
            with self.subTest(estimate=estimate):
                with self.assertRaises(ValueError):
                    capacity.cold_run_budgets(estimate)
        for name in ("known_chain_bytes", "warehouse_index_bytes", "backup_bytes"):
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    capacity.cold_run_budgets(self.estimate, **{name: -1})
        for required, reserve in ((-1, 0), (0, -1), (float("nan"), 0), (True, 0)):
            with self.assertRaises(ValueError):
                capacity.check(self.work, required, reserve)

    def arguments(self):
        estimate = self.root / "estimate.json"
        estimate.write_text(json.dumps(self.estimate))
        self.report = self.root / "capacity.json"
        return ["--stage", "preflight", "--estimate", str(estimate),
                "--work-path", str(self.work), "--state-path", str(self.state),
                "--warehouse-path", str(self.warehouse), "--reserve-gib", "0",
                "--report", str(self.report)]

    def test_cli_persists_a_reviewable_failure_and_accepts_exact_boundary(self):
        args = self.arguments()
        stages = capacity.stage_budgets(self.estimate)
        # a keyed family's layout has its own gate, before the preflight
        required = max(value for name, value in stages.items() if name not in ("overlap", "keyed"))
        self.assertLess(required, sum(capacity.cold_run_budgets(self.estimate)[k]
                                      for k in ("work_bytes", "state_bytes")))
        for free, code in ((required - 1, 2), (required, 0)):
            with self.subTest(free=free), redirect_stdout(io.StringIO()) as output, \
                 mock.patch.object(capacity, "host_volume", return_value=None), \
                 self.volumes({self.work: 1, self.state: 1}, {self.work: free}):
                self.assertEqual(capacity.main(args), code)
                report = json.loads(self.report.read_text())
                self.assertEqual(report["passed"], code == 0)
                self.assertEqual(report, json.loads(output.getvalue()))
                self.assertEqual(report["stage"], "preflight")
                self.assertIn("metadata_and_allocation_margin", report["budgets"]["work"])
                self.assertTrue(any("RSS/VRAM" in value for value in report["budgets"]["assumptions"]))

    def test_cli_preflight_checks_each_separate_volume_for_its_own_peak(self):
        args = self.arguments()
        stages = capacity.stage_budgets(self.estimate)
        work = max(stages[n] for n in ("embed", "assemble", "package", "backup"))
        state = max(stages[n] for n in ("warehouse", "persist"))
        for free, code in (({self.work: work, self.state: state - 1}, 2),
                           ({self.work: work, self.state: state}, 0)):
            with self.subTest(free=free), redirect_stdout(io.StringIO()), \
                 mock.patch.object(capacity, "host_volume", return_value=None), \
                 self.volumes({self.work: 1, self.state: 2}, free):
                self.assertEqual(capacity.main(args), code)
                self.assertEqual(json.loads(self.report.read_text())["admission"],
                                 {"work_bytes": work, "state_bytes": state})

    # Run 50734154492 (daas-p256-e4l8-v2 at v44, dry run): its base_upper_bytes and ledger are
    # solved exactly from its package (3861115102 B) and assemble (14705357263 B) admissions.
    # Its segment.oxv was 3510500512 B; the Windows host fell from 21733740544 B free at the
    # assemble gate to 12662083584 B once assembly, gates, validation and the package were done.
    RUN_50734154492 = {"shard_bytes": 0, "warehouse_append_bytes": 0,
                       "base_upper_bytes": 3814536817, "assembly_additional_upper_bytes": 14705357263}

    def test_the_keyed_layout_is_charged_beside_the_release_and_package_it_follows(self):
        stages = capacity.stage_budgets(self.RUN_50734154492)
        self.assertEqual((stages["package"], stages["assemble"]), (3861115102, 14705357263))
        base, ledger = 3814536817, 1630873406
        release_and_package = base + ledger + stages["package"]
        self.assertGreaterEqual(release_and_package, 21733740544 - 12662083584)   # the bound held on the host
        # step 6 admits 2 * segment.oxv; the estimate bounds the segment by base_upper_bytes
        self.assertEqual(stages["keyed"], release_and_package + 2 * base)
        # alone below the largest stage, so the peak-stage preflight could never see it
        self.assertLess(2 * base, stages["assemble"])
        self.assertGreater(stages["keyed"], stages["assemble"])

    def test_cli_refuses_a_host_with_room_for_assembly_but_not_for_the_keyed_layout(self):
        estimate = self.root / "estimate.json"
        estimate.write_text(json.dumps(self.RUN_50734154492))
        def run(stage, free):
            args = ["--stage", stage, "--estimate", str(estimate), "--path", str(self.work),
                    "--reserve-gib", "2", "--report", str(self.root / f"capacity-{stage}.json")]
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as error, \
                 mock.patch.object(capacity, "host_volume", return_value=None), \
                 self.volumes({}, {self.work: free}):
                return capacity.main(args), error.getvalue()
        # 18 GB: the assemble gate admits it, but after the release and package (9.07 GB of
        # the run's host) 2 * 3510500512 B and the reserve no longer fit, so step 6 fails
        self.assertEqual(run("assemble", 18 * 10 ** 9)[0], 0)
        code, error = run("keyed", 18 * 10 ** 9)
        self.assertEqual(code, 2)
        self.assertIn("capacity: keyed needs 16935598959 B", error)
        self.assertIn("only 18000000000 B", error)
        # the run's own host before assembly holds the keyed layout of 2 * segment.oxv
        self.assertEqual(run("keyed", 21733740544), (0, ""))

    def test_the_cold_forecast_counts_the_keyed_layout_of_a_keyed_family(self):
        plain = capacity.cold_run_budgets(self.estimate)
        keyed = capacity.cold_run_budgets(self.estimate, keyed=True)
        self.assertEqual(plain["work"]["keyed_layout"], 0)
        self.assertEqual(keyed["work"]["keyed_layout"], 2 * self.estimate["base_upper_bytes"])
        self.assertGreater(keyed["work_bytes"], plain["work_bytes"])
        args = self.arguments() + ["--keyed"]
        with redirect_stdout(io.StringIO()), mock.patch.object(capacity, "host_volume", return_value=None), \
             self.volumes({self.work: 1, self.state: 1}, {self.work: 10 ** 12}):
            self.assertEqual(capacity.main(args), 0)
        self.assertEqual(json.loads(self.report.read_text())["budgets"]["work"]["keyed_layout"],
                         2 * self.estimate["base_upper_bytes"])

    def test_publication_cli_requires_actual_bytes_and_checks_the_work_volume(self):
        report = self.work / "publication-capacity.json"
        args = ["--stage", "publication", "--path", str(self.work), "--reserve-gib", "0",
                "--report", str(report)]
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            capacity.main(args)
        with redirect_stdout(io.StringIO()), mock.patch.object(capacity, "host_volume", return_value=None), \
             self.volumes({self.work: 1}, {self.work: 499}):
            self.assertEqual(capacity.main([*args, "--bytes", "500"]), 2)
        self.assertEqual(json.loads(report.read_text())["additional_bytes"], 500)

    def test_cli_refuses_nonfinite_negative_and_zero_override_inputs(self):
        args = self.arguments()
        for flag, value in (("--reserve-gib", "nan"), ("--reserve-gib", "inf"),
                            ("--reserve-gib", "1e308"), ("--reserve-gib", "-1"),
                            ("--pending-upload-bytes", "-1"), ("--backup-bytes", "-1"),
                            ("--known-chain-bytes", "-1"), ("--bytes", "0")):
            with self.subTest(flag=flag, value=value), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as stopped:
                    capacity.main([*args, flag, value])
                self.assertEqual(stopped.exception.code, 2)
                self.assertFalse(self.report.exists())
        # The known-byte path must not bypass negative pending allocation checks.
        with redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                capacity.main(["--stage", "input", "--bytes", "0", "--path", str(self.work),
                               "--pending-upload-bytes", "-1", "--report", str(self.report)])


if __name__ == "__main__":
    unittest.main()
