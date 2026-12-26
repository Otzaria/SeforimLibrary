"""Conservative stage/remainder budgets, including a WSL VHDX host volume.

The estimate is additional live bytes, not a sum of cumulative bytes written.
Unknown compression is charged at its uncompressed bound. Reflinks are never
assumed when admitting a stage. Cold-run preflight admits the largest single
stage; the sum of every stage is reported as a forecast only. This is a disk-space
admission guard, not an RSS, VRAM, runtime or compression-ratio prediction.
"""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import shutil
import sys

from pipeline_state import atomic_json

GIB = 1024 ** 3
MIB = 1024 ** 2
PILOT_MAX_KEYS = 1024
PILOT_MAX_DIMENSION = 8192
PILOT_METADATA_LIMIT = 64 * MIB
CODECS = {"f32", "i8-sym-vec", "i8-sym-dim", "rot192-i8i4"}


def byte_count(value, name):
    # int(1.9), int(True) and int("0") would silently weaken a damaged estimate.
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer byte count")
    return value


def compression_bound(size):
    size = byte_count(size, "compression input")
    # zstd's worst-case framing expansion is below this 1/128 allowance. The
    # fixed part also covers separate chunk frames and their small manifests.
    return size + (size + 127) // 128 + 16 * MIB if size else 0


def pilot_storage_bound(dimension, keys, rotated):
    """Additional live disk bytes for one isolated, retained retrieval attempt.

    The helper admits at most 1024 vectors/occurrences, dimension at most 8192,
    and 64 MiB per source JSON document. This envelope deliberately uses the
    longest legal book names and full-dimensional rotation, rather than the
    observed names, customary 128+64 rotation, compression or temporary cleanup.
    The original committed shard is already paid; its derived sample is not.
    Child TMPDIR must be inside the attempt so installations use this volume.
    Model/index inputs are read in place. Unbounded diagnostic logs and external
    writers are outside the payload bound; the separate reserve still applies.
    """
    if type(dimension) is not int or not 1 <= dimension <= PILOT_MAX_DIMENSION:
        raise ValueError("pilot dimension must be an integer in [1,8192]")
    if type(keys) is not int or not 1 <= keys <= PILOT_MAX_KEYS:
        raise ValueError("pilot keys must be an integer in [1,1024]")
    if type(rotated) is not bool:
        raise ValueError("pilot rotated must be a boolean")
    # Source books.json is capped independently, and the segment format limits
    # each UTF-8 name to 65535 bytes. Each retained key has one native occurrence.
    names = min(keys * 65535, PILOT_METADATA_LIMIT)
    # All nonrotated codecs fit this parameter bound. A supplied rotation may
    # keep all dimensions, so do not assume the default reduced output layout.
    params = (20 + 8 * dimension + 4 * dimension * dimension
              if rotated else 12 + 4 * dimension)
    payload = (keys * (4 * dimension + 16 + 4 + 4 + 1)
               + keys * (12 + 32 + 12 + 48) + names + params)
    base = 4096 + payload + 32 * 4095 + 4 * ((payload + MIB - 1) // MIB + 32)
    # Ledger codec params are hexadecimal (2 bytes per binary byte); JSON book
    # names may require six bytes per source byte for escaped control characters.
    ledger = keys * 256 + 6 * names + 2 * params + 4096
    components = {
        "derived_sample_shard": keys * (4 * dimension + 32),
        "isolated_warehouse_and_index": keys * (4 * dimension + 32 + 40),
        "subset_plan_records_and_books": keys * 128 + 6 * names,
        "base_g8_and_installed_candidate": 3 * base,
        "base_and_g8_ledgers": 2 * ledger,
        "separate_sample_rotation": params if rotated else 0,
        # Copied plan/embed/shard/parity metadata, warehouse/release identities,
        # validation and receipts. Book-name and rotation expansion is already
        # separate above. The helper rejects over-cap source/receipt documents.
        "bounded_json_envelope": 16 * PILOT_METADATA_LIMIT,
    }
    payload = sum(components.values())
    return payload + max(64 * MIB, (payload + 127) // 128)


def _ordinary_size(path):
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"publication input is not an ordinary file: {path}")
    return path.stat().st_size


def _tree_size(path):
    path = Path(path)
    if path.is_symlink() or not path.is_dir():
        raise ValueError(f"publication input is not an ordinary directory: {path}")
    size = 0
    for child in path.iterdir():
        if child.is_symlink():
            raise ValueError("publication input contains a symbolic link")
        size += _tree_size(child) if child.is_dir() else _ordinary_size(child)
    return size


def publication_budgets(release, *, keep_base, previous_release=None,
                        previous_chain=None, delta=None, chain_count=0,
                        chain_limit=8, rotation=None, upload_assets=(), backup=True):
    """Additional publisher allocations from a sealed, immutable prepared family.

    The caller has checked its typed capsule/content receipt and holds STATE's
    lease. Actual files are statted, not rehashed; none may change concurrently.
    `chain_count`/`chain_limit` choose exactly the shell's retained-chain branch.
    G8 candidates and compressed publication assets already exist and are not
    charged again. Pass every upload asset for the no-API-digest transfer bound,
    and keep publisher TMPDIR on WORK. These are upper budgets, including a full
    backup fallback even when old content-addressed objects can be reused.
    `backup` is false for the keyed layout, whose ledger is kept on this machine alone.
    """
    if type(keep_base) is not bool or type(backup) is not bool:
        raise ValueError("keep_base and backup must be booleans")
    chain_count = byte_count(chain_count, "chain_count")
    chain_limit = byte_count(chain_limit, "chain_limit")
    if chain_limit == 0 or not isinstance(upload_assets, (list, tuple)):
        raise ValueError("publication needs a positive chain limit and an upload asset list")
    release = Path(release)
    if release.is_symlink() or not release.is_dir():
        raise ValueError("prepared release must be an ordinary directory")
    core_files = sorted({*release.glob("ledger-v*"), *release.glob("pairs-v*.bin"),
                         *release.glob("occurrences-v*.bin")})
    if (not any(p.name.startswith("ledger-v") and p.name.endswith(".manifest.json") for p in core_files)
            or not any(p.name.startswith("ledger-v") and p.name.endswith(".keys") for p in core_files)
            or not any(p.name.startswith("pairs-v") for p in core_files)):
        raise ValueError("prepared release is missing its complete core ledger")
    core = sum(_ordinary_size(p) for p in core_files)
    base = _ordinary_size(release / "segment.oxv") + _ordinary_size(release / "release.json")
    chosen_chain, delta_bytes, chain_source = 0, 0, "none"
    if delta is not None:
        if 0 < chain_count < chain_limit:
            if previous_chain is None:
                raise ValueError("delta needs the complete previous chain")
            chosen_chain = _tree_size(previous_chain)
            chain_source = "previous_chain"
        else:
            if previous_release is None:
                raise ValueError("delta needs its previous base release")
            chosen_chain = _tree_size(previous_release)
            chain_source = "previous_release"
        delta = Path(delta)
        if delta.is_symlink() or not delta.is_dir():
            raise ValueError("prepared delta must be an ordinary directory")
        delta_bytes = _ordinary_size(delta / "segment.oxv") + _ordinary_size(delta / "release.json")
    rotation_bytes = _ordinary_size(rotation) if rotation is not None else 0
    # Root metadata, backup manifest and transaction receipts are small but have
    # real allocation, including an atomic replacement while the prior one lives.
    state = {"core_ledger": core, "retained_base": base if keep_base else 0,
             "retained_previous_chain": chosen_chain, "retained_new_delta": delta_bytes,
             "retained_rotation": rotation_bytes}
    state["metadata_and_allocation_margin"] = max(64 * MIB, (sum(state.values()) + 127) // 128)
    backed_up = keep_base and backup
    backup = compression_bound(core + state["metadata_and_allocation_margin"]) if backed_up else 0
    largest_asset = max((_ordinary_size(p) for p in upload_assets), default=0)
    # Client.digest falls back to a temporary download when GitHub omits SHA256.
    # A prior backup object may use the protocol's maximum 512 MiB chunk even
    # when today's core ledger is smaller; verification is sequential.
    backup_object = compression_bound(512 * MIB) if backed_up else 0
    work = {"full_core_backup": backup,
            "rotation_upload_copy": rotation_bytes if backed_up else 0,
            "one_asset_digest_fallback": max(largest_asset, backup, backup_object)}
    work["metadata_and_allocation_margin"] = max(64 * MIB, (sum(work.values()) + 127) // 128)
    return {"work": work, "state": state,
            "work_bytes": sum(work.values()), "state_bytes": sum(state.values()),
            "chain_source": chain_source, "largest_upload_asset_bytes": largest_asset,
            "method": "sealed-publication-files-v1"}


def nearest_existing(path):
    path = Path(path).resolve()
    while not path.exists():
        path = path.parent
    return path


def stage_budgets(estimate, *, backup_bytes=0, pending_upload_bytes=0):
    # Shards are retained until a complete release is recoverable. Assembly's
    # bound includes its independent G8 reconstruction, supplied by the sidecar.
    shards = byte_count(estimate["shard_bytes"], "shard_bytes")
    append = byte_count(estimate["warehouse_append_bytes"], "warehouse_append_bytes")
    assembly = byte_count(estimate["assembly_additional_upper_bytes"], "assembly_additional_upper_bytes")
    base = byte_count(estimate["base_upper_bytes"], "base_upper_bytes")
    backup_bytes = byte_count(backup_bytes, "backup_bytes")
    pending_upload_bytes = byte_count(pending_upload_bytes, "pending_upload_bytes")
    ledger = max(0, (assembly - 3 * base + 1) // 2)   # assembly = 3*base + 2*ledger_upper
    return {
        "embed": shards,
        "warehouse": append,
        "assemble": assembly,
        "package": compression_bound(base),
        "persist": base + backup_bytes,
        "backup": compression_bound(backup_bytes),
        "overlap": pending_upload_bytes + assembly,
        # Step 6 admits a keyed layout at 2 * segment.oxv (release_keyed) once the base
        # release (segment and ledger) and its package exist; both stay for publication.
        # Alone it is always below the assembly; beside them it can exceed it.
        "keyed": base + ledger + compression_bound(base) + 2 * base,
    }


def cold_run_budgets(estimate, *, known_chain_bytes=0, warehouse_index_bytes=0,
                     backup_bytes=0, keyed=False):
    """Additional storage after a plan exists and before any cold shard is made.

    Inputs, plans, frozen previous releases and existing warehouse data are
    already allocated and are not charged again. ``known_chain_bytes`` is the
    complete byte size of the frozen previous ledger/base/chain, not just its
    most recent delta. Zero declares that there is no previous/delta candidate.
    The current sidecar schema defines assembly = 3*base + 2*ledger_upper.
    All validator candidates are budgeted even though they currently run in
    sequence and clean their temporary installations between candidates.
    ``keyed`` declares that step 6 builds the family's keyed layout.
    """
    if (not isinstance(estimate, dict) or type(estimate.get("schema_version")) is not int
            or estimate.get("schema_version") != 1):
        raise ValueError("cold preflight requires sidecar estimate schema_version 1")
    if type(keyed) is not bool:
        raise ValueError("keyed must be a boolean")
    values = {key: byte_count(estimate[key], key) for key in (
        "shard_bytes", "warehouse_append_bytes", "assembly_additional_upper_bytes",
        "base_upper_bytes", "vectors_to_embed", "dimension", "slots_upper")}
    shards, append = values["shard_bytes"], values["warehouse_append_bytes"]
    assembly, base = values["assembly_additional_upper_bytes"], values["base_upper_bytes"]
    records, dimension = values["vectors_to_embed"], values["dimension"]
    chain = byte_count(known_chain_bytes, "known_chain_bytes")
    index = byte_count(warehouse_index_bytes, "warehouse_index_bytes")
    backup_bytes = byte_count(backup_bytes, "backup_bytes")
    codec = estimate.get("codec")
    if not isinstance(codec, str) or codec not in CODECS:
        raise ValueError("cold preflight requires a supported estimate codec")
    if (records == 0 or not 1 <= dimension <= PILOT_MAX_DIMENSION or values["slots_upper"] < records
            or base < 4096 or shards < records * (dimension * 4 + 32)
            or append < shards + records * 40 or assembly < 3 * base + 8192):
        raise ValueError("cold preflight needs a nonempty, consistent conservative estimate; zero/optimistic bounds are refused")
    ledger = (assembly - 3 * base + 1) // 2
    # The old ledger/base bounds deleted keys and occurrence metadata that can
    # make a delta larger than today's base. Do not assume delta <= base.
    delta = base + chain if chain else 0
    work = {
        "retained_shards": shards,
        # Charge a new-profile pilot even if a qualification receipt will make
        # it unnecessary. Resumed/new attempts also have their own local guard.
        "retained_retrieval_pilot": pilot_storage_bound(
            dimension, min(records, PILOT_MAX_KEYS), codec == "rot192-i8i4"),
        "base_assembly_g8_and_installed_candidate": assembly,
        "delta_assembly_g8_and_installed_candidate": assembly + 5 * chain if chain else 0,
        # The delta envelope includes one installed delta, but not its previous
        # base or a second installed delta for the longer chain candidate.
        "previous_and_chain_candidate_copies": 2 * chain + delta if chain else 0,
        "compressed_base_and_delta": compression_bound(base) + compression_bound(delta),
        # Step 6's keyed layout, 2 * segment.oxv; its release and package are above.
        "keyed_layout": 2 * base if keyed else 0,
        "full_ledger_backup": compression_bound(max(ledger, backup_bytes)),
        # The API may omit a digest. Publication then downloads one asset at a
        # time to authenticate it, in addition to already prepared local bytes.
        "publication_digest_fallback": max(compression_bound(base), compression_bound(delta),
            compression_bound(max(ledger, backup_bytes)), compression_bound(512 * MIB)),
    }
    state = {
        "warehouse_append": append,
        # The append estimate includes NEW index entries. Replacing index.bin
        # atomically additionally keeps the old entries in the new temporary.
        "warehouse_old_index_rewrite": index,
        "ledger_next_and_rotation": ledger,
        "ledger_next_base_copy": base,
        "ledger_next_chain_copy": chain + delta if chain else 0,
    }
    # Sidecar estimates describe bulk binary payload. Charge file headers,
    # reports, journals, allocation rounding and backup manifests separately;
    # never let reserve=0 turn these into an optimistic zero allocation.
    for components in (work, state):
        payload = sum(components.values())
        components["metadata_and_allocation_margin"] = max(64 * MIB, (payload + 127) // 128)
    return {"work": work, "state": state,
            "work_bytes": sum(work.values()), "state_bytes": sum(state.values()),
            "base_upper_bytes": base, "delta_upper_bytes": delta,
            "ledger_upper_bytes": ledger, "known_chain_bytes": chain,
            "warehouse_index_bytes": index,
            "method": "sum-retained-and-transient-upper-bounds-v1",
            "assumptions": [
                "Run once after the plan/frozen previous snapshot exist and before an empty shard directory is filled.",
                "Existing inputs, plans, warehouse data and frozen snapshots are already paid; future copies are charged.",
                "Zero known_chain_bytes means no previous base, delta or chain candidate.",
                "WORK holds build/validation/packaging temporaries; STATE holds warehouse and persisted ledgers.",
                "No reflink savings, compression savings, backup reuse or early temporary cleanup is assumed.",
                "One isolated retained retrieval pilot is charged at the 1024-key/8192-dimension protocol bounds; source metadata is capped and child TMPDIR stays in WORK.",
                "Dependency/model packages must already be admitted separately; unrelated writes and unlimited diagnostic retention are outside this bound.",
                "This is conservative disk headroom, not an RSS/VRAM bound or a prediction of measured peak usage.",
            ]}


def peak_stage_admission(estimate, *, same_filesystem, backup_bytes=0):
    """Cold-run admission: the largest single stage, not the sum of all of them.

    Stages run one at a time and each is checked again before it starts.
    """
    stages = stage_budgets(estimate, backup_bytes=backup_bytes)
    work = max(stages[name] for name in ("embed", "assemble", "package", "backup"))
    state = max(stages[name] for name in ("warehouse", "persist"))
    if same_filesystem:
        return {"work_bytes": max(work, state), "state_bytes": 0}
    return {"work_bytes": work, "state_bytes": state}


def warehouse_index_size(path):
    index = Path(path) / "index.bin"
    if index.is_symlink():
        raise ValueError("warehouse index must not be a symbolic link")
    if not index.exists():
        return 0
    if not index.is_file():
        raise ValueError("warehouse index is not an ordinary file")
    return index.stat().st_size


def cold_run_checks(budgets, work_path, state_path, reserve, *, pending_upload_bytes=0,
                    work_host_path=None, state_host_path=None):
    """Group guest filesystem and physical-host demand without double-counting.

    A publisher reserve has unknown placement between WORK and STATE. Each
    distinct volume must be able to absorb it; a shared volume/physical host
    charges it only once. Existing allocated publisher files are already
    reflected in free space and must not be passed as future reserve.
    """
    reserve = byte_count(reserve, "reserve")
    pending = byte_count(pending_upload_bytes, "pending_upload_bytes")
    locations = {
        "work": (nearest_existing(work_path), byte_count(budgets["work_bytes"], "work_bytes"), work_host_path),
        "state": (nearest_existing(state_path), byte_count(budgets["state_bytes"], "state_bytes"), state_host_path),
    }
    filesystems = {}
    for role, (root, required, host) in locations.items():
        entry = filesystems.setdefault(root.stat().st_dev,
            {"root": root, "roles": [], "paths": [], "required": 0, "hosts": {}})
        entry["roles"].append(role)
        entry["paths"].append(str(root))
        entry["required"] += required
        if host:
            host = Path(host).resolve()
            if not host.is_dir():
                raise ValueError(f"host storage path is unavailable: {host}")
            entry["hosts"][host.stat().st_dev] = host
    physical = {}
    checks = []
    def probe(kind, device, entry):
        free = shutil.disk_usage(entry["root"]).free
        required = entry["required"] + pending
        checks.append({"kind": kind, "device": device, "path": str(entry["root"]),
            "paths": sorted(set(entry["paths"])), "roles": sorted(set(entry["roles"])),
            "free_bytes": free, "artifact_bytes": entry["required"],
            "pending_publisher_reserve": pending, "additional_bytes": required,
            "reserve_bytes": reserve, "passed": free >= required + reserve})
    for device, entry in filesystems.items():
        if len(entry["hosts"]) > 1:
            raise ValueError("one filesystem cannot be mapped to two different physical host volumes")
        probe("filesystem", device, entry)
        # When WORK and STATE are on the same guest device, an explicit host
        # mapping for either path applies to their combined physical demand.
        for host_device, host in entry["hosts"].items():
            target = physical.setdefault(host_device,
                {"root": host, "roles": [], "paths": [], "required": 0})
            target["roles"].extend(entry["roles"])
            target["paths"].append(str(host))
            target["required"] += entry["required"]
    for device, entry in physical.items():
        probe("wsl_host", device, entry)
    return checks


def check(path, required, reserve, host_path=None):
    required = byte_count(required, "required")
    reserve = byte_count(reserve, "reserve")
    probes = [("filesystem", nearest_existing(path))]
    if host_path:
        if not Path(host_path).is_dir():
            raise ValueError(f"host storage path is unavailable: {host_path}")
        probes.append(("wsl_host", Path(host_path)))
    checks = []
    for kind, root in probes:
        usage = shutil.disk_usage(root)
        checks.append({"kind": kind, "path": str(root), "free_bytes": usage.free,
                       "additional_bytes": required, "reserve_bytes": reserve,
                       "passed": usage.free >= required + reserve})
    return checks


def host_volume(explicit=None):
    if explicit:
        return explicit
    try:
        if "microsoft" in Path("/proc/sys/kernel/osrelease").read_text().lower():
            return "/mnt/c"
    except OSError:
        pass
    return None


def explain_refusal(report):
    """Each volume short of the computed need, in words beside the JSON report."""
    for item in report["checks"]:
        if not item["passed"]:
            print(f"capacity: {report['stage']} needs {item['additional_bytes']} B "
                  f"({item['additional_bytes'] / GIB:.1f} GiB) plus the {item['reserve_bytes'] / GIB:.1f} GiB reserve; "
                  f"only {item['free_bytes']} B ({item['free_bytes'] / GIB:.1f} GiB) free on {item['kind']} {item['path']}",
                  file=sys.stderr)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--estimate", type=Path)
    parser.add_argument("--bytes", type=int, help="known additional allocation before a plan estimate exists")
    parser.add_argument("--stage", choices=["preflight", "input", "snapshot", "plan", "embed", "warehouse", "assemble", "package", "publication", "persist", "backup", "overlap", "keyed"], required=True)
    parser.add_argument("--path", type=Path)
    parser.add_argument("--work-path", type=Path)
    parser.add_argument("--state-path", type=Path)
    parser.add_argument("--warehouse-path", type=Path)
    parser.add_argument("--known-chain-bytes", type=int, default=0,
                        help="complete frozen previous ledger/base/chain bytes; zero declares no previous/delta")
    parser.add_argument("--host-path", default=os.environ.get("VECTORS_HOST_FREE_PATH"))
    parser.add_argument("--work-host-path", default=os.environ.get("VECTORS_WORK_HOST_FREE_PATH"))
    parser.add_argument("--state-host-path", default=os.environ.get("VECTORS_STATE_HOST_FREE_PATH"))
    parser.add_argument("--reserve-gib", type=float, default=2)
    parser.add_argument("--backup-bytes", type=int, default=0)
    parser.add_argument("--pending-upload-bytes", type=int, default=0)
    parser.add_argument("--keyed", action="store_true",
                        help="preflight: step 6 builds the family's keyed layout; forecast it")
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args(argv)
    if (not math.isfinite(args.reserve_gib * GIB) or args.reserve_gib < 0
            or args.pending_upload_bytes < 0 or args.backup_bytes < 0 or args.known_chain_bytes < 0):
        parser.error("reserve and allocation counts must be finite and nonnegative")
    reserve = int(args.reserve_gib * GIB)
    if args.stage == "preflight":
        if not all((args.estimate, args.work_path, args.state_path, args.warehouse_path)) or args.bytes is not None:
            parser.error("preflight requires --estimate, --work-path, --state-path and --warehouse-path, without --bytes")
        if nearest_existing(args.warehouse_path).stat().st_dev != nearest_existing(args.state_path).stat().st_dev:
            parser.error("preflight STATE must name the filesystem containing both warehouse and persisted ledgers")
        estimate = json.loads(args.estimate.read_text())
        # The full sum is reported as a forecast only; it also validates the estimate.
        budgets = cold_run_budgets(estimate, known_chain_bytes=args.known_chain_bytes,
            warehouse_index_bytes=warehouse_index_size(args.warehouse_path), backup_bytes=args.backup_bytes,
            keyed=args.keyed)
        same = (nearest_existing(args.work_path).stat().st_dev
                == nearest_existing(args.state_path).stat().st_dev)
        admission = peak_stage_admission(estimate, same_filesystem=same, backup_bytes=args.backup_bytes)
        checks = cold_run_checks(admission, args.work_path, args.state_path, reserve,
            pending_upload_bytes=args.pending_upload_bytes,
            work_host_path=host_volume(args.work_host_path or args.host_path),
            state_host_path=host_volume(args.state_host_path or args.host_path))
        report = {"format": "otzaria-vector-capacity-v1", "stage": "preflight",
            "additional_bytes": admission["work_bytes"] + admission["state_bytes"] + args.pending_upload_bytes,
            "pending_publisher_reserve": args.pending_upload_bytes, "admission": admission,
            "budgets": budgets, "checks": checks, "passed": all(item["passed"] for item in checks)}
        atomic_json(args.report, report)
        print(json.dumps(report, sort_keys=True))
        explain_refusal(report)
        return 0 if report["passed"] else 2
    if not args.path:
        parser.error("per-stage checks require --path")
    if args.bytes is not None:
        if args.bytes < 0:
            parser.error("additional bytes must be nonnegative")
        estimates = {args.stage: args.bytes}
    elif args.estimate and args.stage not in ("input", "snapshot", "plan", "publication"):
        estimates = stage_budgets(json.loads(args.estimate.read_text()),
                                 backup_bytes=args.backup_bytes,
                                 pending_upload_bytes=args.pending_upload_bytes)
    else:
        parser.error("stage requires --estimate or a known --bytes allocation")
    required = estimates[args.stage] + (args.pending_upload_bytes if args.stage != "overlap" else 0)
    checks = check(args.path, required, reserve, host_volume(args.host_path))
    report = {"format": "otzaria-vector-capacity-v1", "stage": args.stage,
              "additional_bytes": required, "pending_publisher_reserve": args.pending_upload_bytes, "checks": checks,
              "passed": all(item["passed"] for item in checks)}
    atomic_json(args.report, report)
    print(json.dumps(report, sort_keys=True))
    explain_refusal(report)
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError) as error:
        print(f"capacity: {error}", file=sys.stderr)
        raise SystemExit(2)
