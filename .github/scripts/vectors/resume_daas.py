"""Validate retained DAAS inputs or an interrupted embedding build.

Called while the driver holds STATE/.lock. Embedding recovery and fully imported base recovery are supported. Imported
recovery requires every shard, exact batch digests and the native warehouse verifier. Inputs-only recovery additionally requires a
manager-pinned receipt over the verified DB and index. Later phases need reconciliation.
Uncommitted directories are moved intact outside shards, after all checks succeed.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import subprocess
import json
import math
import os
from pathlib import Path
import re
import sys
import uuid

import vector_shard as vs

FAMILY = 'daas-p256-windows-onnx'


def require(condition, message):
    if not condition:
        raise vs.ContractError(message)


def read(path):
    require(path.is_file() and not path.is_symlink(), f'not a regular retained file: {path}')
    return json.loads(path.read_text())


def check_worker_policy(fw, worker, parity, document, embed):
    """Keep historical FP32 and CPU-qualified tuned shards without relabelling."""
    require(worker.get('model_kind') == 'daasp256' and worker.get('ep') == 'rocm',
            'not a DAAS ROCm worker')
    if worker.get('version') not in ('1.3', '1.4'):
        require(worker.get('mode') == 'torch-fp32', 'unqualified precision change')
        return
    import gpu_autotune as tuning
    require(worker.get('mode') in ('torch-fp32', 'torch-mixed'), 'unqualified precision change')
    validate_tuned_parity(worker, parity, document, embed)
    q = worker['gpu_qualification']
    recorded_path = q.get('report')
    require(isinstance(recorded_path, str), 'qualification report path is missing')
    recorded_path = Path(recorded_path)
    require(recorded_path.parent.name == '.gpu-autotune'
            and re.fullmatch(r'[0-9a-f]{64}\.json', recorded_path.name) is not None,
            'qualification report escaped retained work')
    # Relocating retained work may invalidate its recorded absolute root. Read
    # only the sealed report inside THIS work directory, never the old path.
    cache = fw / '.gpu-autotune'
    require(cache.is_dir() and not cache.is_symlink(), 'qualification cache is missing or linked')
    path = cache / recorded_path.name
    report = read(path)
    body = report['body']
    require(report.get('seal') == tuning.seal(body) == q.get('qualification_sha256'), 'qualification report corrupted')
    fp = body['fingerprint']
    require(isinstance(fp, dict) and isinstance(fp.get('source_sha256'), dict),
            'qualification fingerprint is invalid')
    require(fp.get('package') == embed['passage_package'] and fp.get('gpu') == worker.get('device')
            and fp.get('source_sha256', {}).get('gpu_autotune.py')
            == worker.get('reader_source_sha256', {}).get('gpu_autotune.py'), 'qualification source/model differs')
    require(all(_digest(value) and (name not in worker['reader_source_sha256']
                    or worker['reader_source_sha256'][name] == value)
                for name, value in fp['source_sha256'].items()), 'qualification encoder source differs')
    require(isinstance(body.get('reports'), list), 'qualification reports are missing')
    selected = next((r for r in body['reports'] if isinstance(r, dict)
                     and r.get('config') == q.get('config') and tuning.qualified(r)), None)
    require(selected is not None and selected['min_cosine'] == q.get('min_cosine')
            and selected['max_abs'] == q.get('max_abs')
            and selected['seconds'] == q.get('probe_seconds')
            and worker['mode'] == 'torch-' + selected['config'][0], 'selected configuration was not CPU-qualified')


def _finite_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _digest(value):
    return isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value) is not None


def validate_tuned_parity(worker, parity, document, embed):
    """Check the complete per-shard evidence alongside the sealed tuning report."""
    from gpu_autotune import CONFIGS, MAX_ABS, MIN_COSINE

    def checked(condition, message):
        require(condition, f'tuned GPU qualification {message}')

    qualification = worker.get('gpu_qualification')
    checked(isinstance(qualification, dict), 'is missing')
    config = qualification.get('config')
    checked(isinstance(config, list) and tuple(config) in CONFIGS
            and worker.get('mode') == 'torch-' + config[0],
            'configuration differs')
    checked(type(qualification.get('samples')) is int and qualification['samples'] == 1000 and
            qualification.get('min_required_cosine') == MIN_COSINE and
            qualification.get('max_allowed_abs') == MAX_ABS, 'thresholds differ')
    checked(_digest(qualification.get('qualification_sha256')), 'identity is missing')
    checked(_finite_number(qualification.get('probe_seconds')) and
            qualification['probe_seconds'] > 0, 'timing is invalid')
    sources = worker.get('reader_source_sha256')
    checked(isinstance(sources, dict) and all(_digest(sources.get(name)) for name in
            ('plan_reader.py', 'vector_shard.py', 'embed_worker.py', 'gpu_autotune.py')),
            'source identity is missing')
    for report in (qualification, parity):
        checked(_finite_number(report.get('min_cosine')) and
                MIN_COSINE <= report['min_cosine'] <= 1.0 + 1e-9 and
                _finite_number(report.get('max_abs')) and 0 <= report['max_abs'] <= MAX_ABS,
                'did not pass strict CPU parity')
    checked(type(parity.get('samples')) is int and parity['samples'] >= 1000,
            'sample count is invalid')
    checked(_finite_number(parity.get('mean_cosine')) and
            parity['min_cosine'] <= parity['mean_cosine'] <= 1.0 + 1e-9,
            'mean cosine is invalid')
    reference = parity.get('reference')
    checked(isinstance(reference, str) and reference.startswith('onnxruntime ') and
            reference.endswith(' cpu fp32'), 'reference differs')
    checked(isinstance(document, dict) and
            document.get('format') == 'seforim-gpu-worker-parity' and document.get('version') == 1 and
            document.get('plan_sha256') == embed['plan_sha256'] and
            document.get('passage_package') == embed['passage_package'] and
            document.get('worker') == worker and document.get('reference') == reference,
            'document identity differs')
    checked(all(document.get(key) == parity[key] for key in ('min_cosine', 'mean_cosine', 'max_abs')),
            'document statistics differ')
    golden = json.loads((Path(__file__).parent / 'parity_golden_texts.json').read_text())
    golden_block = document.get('golden_texts')
    checked(isinstance(golden_block, dict) and golden_block.get('source') == golden['source'] and
            isinstance(golden_block.get('cases'), list), 'golden inputs differ')
    cases = golden_block['cases']
    checked(len(cases) == len(golden['cases']) and all(isinstance(case, dict) and
            all(case.get(key) == expected[key] for key in ('name', 'input_utf8_sha256'))
            for case, expected in zip(cases, golden['cases'])), 'golden inputs differ')
    samples = document.get('plan_samples')
    expected_positions = vs.sample_positions(embed['plan_sha256'], embed['records'],
                                             parity['samples'] - len(cases))
    checked(isinstance(samples, list) and len(cases) + len(samples) == parity['samples'] and
            all(isinstance(sample, dict) and _digest(sample.get('embedding_text_sha256')) for sample in samples),
            'plan sample count or identity differs')
    checked([sample.get('position') for sample in samples] == expected_positions,
            'plan sample positions differ')
    cosines = [case.get('cosine') for case in cases + samples]
    checked(all(_finite_number(value) and MIN_COSINE <= value <= 1.0 + 1e-9 for value in cosines),
            'sample cosine failed')
    checked(min(cosines) == parity['min_cosine'] and
            math.isclose(math.fsum(cosines) / len(cosines), parity['mean_cosine'], rel_tol=0, abs_tol=1e-12),
            'sample statistics differ')


def retained_digest(path, aggregate=None):
    if aggregate is None:
        return vs.sha256_file(path)
    h = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(16 << 20), b''):
            h.update(block); aggregate.update(block)
    return h.hexdigest()


def validate(work: Path, tag: str, model: Path, package: str, window: int, warehouse: Path, inputs_receipt_sha: str = "", cli: Path | None = None):
    require(work.is_dir() and not work.is_symlink(), 'resume needs an existing work directory')
    # Refuse symlink aliases before reading or moving anything from retained work.
    require(not any(p.is_symlink() for p in work.rglob('*')), 'retained work contains a symlink')
    require(window > 0, 'window must be positive')
    imported = warehouse.exists() and any(warehouse.iterdir())
    if imported:
        require(cli is not None and cli.is_file(), 'imported recovery requires the native warehouse verifier')
    fw = work / FAMILY
    if not imported:
        require(not any((fw / n).exists() for n in ['release', 'delta', 'ledger']),
                'later build phase exists without its imported warehouse; retain work for reconciliation')
    release = read(work / 'library-release.json')
    require(release.get('tag_name') == tag and release.get('published_at'), 'retained release differs')
    provenance = read(work / 'dl/otzaria-library-index.provenance.json')
    require(provenance.get('libraryReleaseTag') == tag, 'retained index is for another release')
    require((work / 'index/index').is_dir() and any((work / 'index/index').iterdir()), 'retained index is missing')
    require((work / 'seforim.db').is_file() and (work / 'seforim.db').stat().st_size > 0, 'retained DB missing')
    plan_dir = fw / 'plan'
    if not (plan_dir / 'plan-manifest.json').exists():
        require(not plan_dir.exists() or not any(plan_dir.iterdir()), 'incomplete planning files retained; manual reconciliation required')
        require(not (fw / 'shards').exists() or not any((fw / 'shards').iterdir()), 'shards exist without their committed plan; retained for inspection')
        require(read(model).get('family_id') == 'otzaria/Daas-P256-v1', 'not the DAAS family')
        receipt_path = work / 'retained-inputs.json'
        require(re.fullmatch(r'[0-9a-f]{64}', inputs_receipt_sha) is not None,
                'inputs-only recovery requires a manager-pinned receipt digest')
        require(vs.sha256_file(receipt_path) == inputs_receipt_sha, 'retained input receipt differs from manager pin')
        receipt = read(receipt_path)
        require(receipt.get('format') in ('berel-retained-inputs-v1', 'daas-retained-inputs-v1') and receipt.get('library_release_tag') == tag
                and receipt.get('sqlite_quick_check') == 'ok', 'retained input certification differs')
        paths = set()
        for item in receipt['files']:
            relative = Path(item['path'])
            require(not relative.is_absolute() and '..' not in relative.parts, 'unsafe retained input path')
            require(item['path'] not in paths, 'duplicate retained input path')
            paths.add(item['path'])
            p = work / relative
            require(p.is_file() and not p.is_symlink() and p.stat().st_size == item['size']
                    and vs.sha256_file(p) == item['sha256'], 'retained input changed: ' + str(relative))
        required = {'library-release.json', 'seforim.db', 'index/index/meta.json',
                    'dl/otzaria-library-index.provenance.json'}
        require(required <= paths, 'input certification is incomplete')
        require({str(p.relative_to(work)) for p in (work / 'index').rglob('*') if p.is_file()} <= paths,
                'uncertified index files exist')
        return {'status': 'VERIFIED_DAAS_INPUTS_RESUME', 'tag': tag, 'input_files': len(paths),
                'input_receipt_sha256': inputs_receipt_sha, 'plan_required': True,
                'verified_shards': 0, 'verified_records': 0}
    plan = read(plan_dir / 'plan-manifest.json')
    require(plan.get('format') == 'otzaria-vector-plan' and plan.get('version') == 1, 'invalid plan version')
    require(plan.get('library_release_tag') == tag and plan.get('previous') is None, 'plan is not this base')
    require(plan.get('parity', {}).get('mismatches') == 0, 'plan key parity failed')
    require(plan.get('identity', {}).get('model') == read(model), 'model identity changed')
    require(set(plan.get('files', {})) == {'books.json', 'book-hashes.json', 'embed-manifest.json', 'embed.jsonl', 'records.bin', 'tombstones.bin'}, 'unexpected plan file set')
    for name, expected in plan['files'].items():
        path = plan_dir / name
        require(path.is_file() and path.stat().st_size == expected['size'] and
                vs.sha256_file(path) == expected['sha256'], f'plan file changed: {name}')
    embed = vs.read_embed_manifest(plan_dir)
    require(embed['model'] == plan['identity']['model'], 'embed model differs from plan')
    require(embed['passage_package'] == {'checksum': package, 'quantization': 'fp32'}, 'package changed')
    require(embed['plan_sha256'] == plan['files']['embed.jsonl']['sha256'], 'embed plan digest differs')
    require(embed['records'] == plan['counts']['to_embed'] == plan['counts']['unique'] > 0, 'plan is not a fresh full base')
    shards = fw / 'shards'
    require(shards.is_dir(), 'retained shards missing')
    aggregate_hashes = {name: hashlib.sha256() for name in ('vectors.f32', 'keys.bin')}
    windows = math.ceil(embed['records'] / window)
    complete, unfinished = [], []
    for shard in sorted(shards.iterdir()):
        require(shard.is_dir() and re.fullmatch(r's[0-9]{3,}', shard.name), f'unexpected shard path: {shard}')
        n = int(shard.name[1:]); skip = n * window
        require(n < windows and shard.name == f's{n:03d}', 'shard lies outside plan or aliases a window')
        manifest = shard / vs.SHARD_MANIFEST_FILE
        if not manifest.exists():
            require(all(p.name in {'vectors.f32', 'keys.bin', 'vectors.f32.partial', 'keys.bin.partial', 'shard-manifest.json.partial', 'parity-certificate.json', 'parity-certificate.json.partial'} and p.is_file() for p in shard.iterdir()), 'unexpected unfinished shard content')
            unfinished.append(shard)
            continue
        m = read(manifest)
        records = min(window, embed['records'] - skip)
        require(m.get('format') == vs.SHARD_FORMAT and m.get('version') == 2 and
                m.get('skip') == skip and m.get('take') == window and m.get('records') == records and
                m.get('dim') == 256 and m.get('plan_sha256') == embed['plan_sha256'] and
                m.get('model') == embed['model'] and m.get('passage_package') == embed['passage_package'],
                f'completed shard contract differs: {shard.name}')
        worker = m.get('worker', {})
        parity = m.get('parity', {})
        vs.check_parity(parity)
        require(vs.sha256_file(shard / vs.PARITY_DOCUMENT_FILE) == parity.get('document_sha256'),
                f'parity document corrupted: {shard.name}')
        check_worker_policy(fw, worker, parity, read(shard / vs.PARITY_DOCUMENT_FILE), embed)
        require({p.name for p in shard.iterdir()} == {'vectors.f32', 'keys.bin', 'shard-manifest.json', vs.PARITY_DOCUMENT_FILE},
                f'unexpected complete shard content: {shard.name}')
        for filename, digest_key, size in [('vectors.f32', 'vectors_sha256', records * 256 * 4), ('keys.bin', 'keys_sha256', records * 32)]:
            f = shard / filename
            require(f.is_file() and f.stat().st_size == size and retained_digest(f, aggregate_hashes[filename] if imported else None) == m.get(digest_key),
                    f'completed shard corrupted: {shard.name}/{filename}')
        complete.append((shard, records))
    # All validation precedes any mutation. Keep incomplete bytes intact, away from warehouse-add.
    if imported:
        require(not unfinished and len(complete) == windows and sum(n for _, n in complete) == embed['records'],
                'imported recovery requires every committed shard; no partial work is moved')
        wm = read(warehouse / 'warehouse.json')
        model_data = read(model)
        identity = {k: model_data[k] for k in ('family_id', 'tokenizer_checksum', 'embedding_dim', 'pooling', 'max_tokens')}
        identity['passage_package'] = embed['passage_package']
        require(wm.get('format') == 'otzaria-vector-warehouse' and wm.get('version') == 1
                and wm.get('identity') == identity, 'imported warehouse identity differs')
        batches = wm.get('batches', [])
        require(len(batches) == 1 and batches[0].get('plan_sha256') == embed['plan_sha256']
                and batches[0].get('records') == embed['records'] and batches[0].get('shards') == windows,
                'warehouse is not the complete sole batch of this plan')
        require(batches[0].get('vectors_sha256') == aggregate_hashes['vectors.f32'].hexdigest()
                and batches[0].get('keys_sha256') == aggregate_hashes['keys.bin'].hexdigest(),
                'warehouse imported batch differs from completed shards')
        checked = subprocess.run([str(cli), 'warehouse-verify', '--warehouse', str(warehouse)],
                                 text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)
        require(checked.returncode == 0, 'native warehouse verification failed: ' + checked.stdout)
        print(checked.stdout, end='', file=sys.stderr)
    archived = []
    if unfinished:
        dest = work / 'recovery-partials' / (datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8])
        dest.mkdir(parents=True)
        for p in unfinished:
            target = dest / p.name
            p.rename(target); archived.append(str(target))
    receipt = {'status': 'VERIFIED_DAAS_IMPORTED_RESUME' if imported else 'VERIFIED_DAAS_RESUME', 'tag': tag, 'plan_sha256': embed['plan_sha256'],
               'verified_shards': len(complete), 'verified_records': sum(n for _, n in complete),
               'total_records': embed['records'], 'kept_shards': [p.name for p, _ in complete],
               'partial_directories_preserved_at': archived}
    receipt_path = work / ('resume-verification-' + uuid.uuid4().hex + '.json')
    with receipt_path.open('x') as f:
        json.dump(receipt, f, indent=2); f.write('\n'); f.flush(); os.fsync(f.fileno())
    return receipt


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ('work', 'model', 'warehouse'):
        ap.add_argument('--' + name, type=Path, required=True)
    for name in ('tag', 'package'):
        ap.add_argument('--' + name, required=True)
    ap.add_argument('--window', type=int, required=True)
    ap.add_argument('--inputs-receipt-sha', default='')
    ap.add_argument('--cli', type=Path)
    args = ap.parse_args()
    try:
        print(json.dumps(validate(args.work, args.tag, args.model, args.package, args.window, args.warehouse, args.inputs_receipt_sha, args.cli)), flush=True)
    except (vs.ContractError, OSError, ValueError, KeyError, TypeError) as e:
        print(f'resume refused (completed work unchanged): {e}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
