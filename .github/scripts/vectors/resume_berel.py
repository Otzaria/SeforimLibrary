"""Validate retained BEREL inputs or an interrupted embedding build.

Called while the driver holds STATE/.lock. Only the embedding phase before the
first warehouse import is resumable. Inputs-only recovery additionally requires a
manager-pinned receipt over the verified DB and index. Later phases need reconciliation.
Uncommitted directories are moved intact outside shards, after all checks succeed.
"""
from __future__ import annotations

import argparse
import datetime
import json
import math
import os
from pathlib import Path
import re
import sys
import uuid

import vector_shard as vs

FAMILY = 'berel-qa387-windows-onnx'


def require(condition, message):
    if not condition:
        raise vs.ContractError(message)


def read(path):
    require(path.is_file() and not path.is_symlink(), f'not a regular retained file: {path}')
    return json.loads(path.read_text())


def check_worker_policy(fw, worker, parity, document, embed):
    """Keep historical FP32 and CPU-qualified tuned shards without relabelling."""
    require(worker.get('model_kind') == 'berelqa387' and worker.get('ep') == 'rocm',
            'not a BEREL ROCm worker')
    if worker.get('version') != '1.3':
        require(worker.get('mode') == 'torch-fp32', 'unqualified precision change')
        return
    import gpu_autotune as tuning
    q = worker.get('gpu_qualification', {})
    require(worker.get('mode') in ('torch-fp32', 'torch-mixed') and q.get('samples') == 1000,
            'tuned worker lacks qualification')
    require(q.get('min_required_cosine', 0) >= tuning.MIN_COSINE
            and 0 <= q.get('max_allowed_abs', 1) <= tuning.MAX_ABS, 'tuned policy was loosened')
    require(parity.get('samples', 0) >= 1000 and parity.get('min_cosine', 0) >= tuning.MIN_COSINE
            and 0 <= parity.get('max_abs', 1) <= tuning.MAX_ABS, 'tuned shard failed strict CPU parity')
    require(document.get('worker') == worker and document.get('plan_sha256') == embed['plan_sha256']
            and document.get('passage_package') == embed['passage_package']
            and document.get('min_cosine') == parity['min_cosine']
            and document.get('max_abs') == parity['max_abs'], 'tuned parity document differs')
    path = Path(q.get('report', ''))
    require(path.parent.resolve() == (fw / '.gpu-autotune').resolve()
            and re.fullmatch(r'[0-9a-f]{64}\.json', path.name) is not None, 'qualification report escaped retained work')
    report = read(path)
    body = report['body']
    require(report.get('seal') == tuning.seal(body) == q.get('qualification_sha256'), 'qualification report corrupted')
    fp = body['fingerprint']
    require(fp.get('package') == embed['passage_package'] and fp.get('gpu') == worker.get('device')
            and fp.get('source_sha256', {}).get('gpu_autotune.py')
            == worker.get('reader_source_sha256', {}).get('gpu_autotune.py'), 'qualification source/model differs')
    selected = next((r for r in body['reports'] if r.get('config') == q.get('config') and tuning.qualified(r)), None)
    require(selected is not None and selected['min_cosine'] == q.get('min_cosine')
            and selected['max_abs'] == q.get('max_abs')
            and worker['mode'] == 'torch-' + selected['config'][0], 'selected configuration was not CPU-qualified')


def validate(work: Path, tag: str, model: Path, package: str, window: int, warehouse: Path, inputs_receipt_sha: str = ""):
    require(work.is_dir() and not work.is_symlink(), 'resume needs an existing work directory')
    # Refuse symlink aliases before reading or moving anything from retained work.
    require(not any(p.is_symlink() for p in work.rglob('*')), 'retained work contains a symlink')
    require(window > 0, 'window must be positive')
    require(not warehouse.exists() or not any(warehouse.iterdir()),
            'resume is limited to embedding before warehouse import; retain work for reconciliation')
    fw = work / FAMILY
    require(not any((fw / n).exists() for n in ['release', 'delta', 'ledger']),
            'later build phase exists; retain work for reconciliation')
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
        require(read(model).get('family_id') == 'otzaria/BEREL-QA387-native768', 'not the BEREL family')
        receipt_path = work / 'retained-inputs.json'
        require(re.fullmatch(r'[0-9a-f]{64}', inputs_receipt_sha) is not None,
                'inputs-only recovery requires a manager-pinned receipt digest')
        require(vs.sha256_file(receipt_path) == inputs_receipt_sha, 'retained input receipt differs from manager pin')
        receipt = read(receipt_path)
        require(receipt.get('format') == 'berel-retained-inputs-v1' and receipt.get('library_release_tag') == tag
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
        return {'status': 'VERIFIED_BEREL_INPUTS_RESUME', 'tag': tag, 'input_files': len(paths),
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
                m.get('dim') == 768 and m.get('plan_sha256') == embed['plan_sha256'] and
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
        for filename, digest_key, size in [('vectors.f32', 'vectors_sha256', records * 768 * 4), ('keys.bin', 'keys_sha256', records * 32)]:
            f = shard / filename
            require(f.is_file() and f.stat().st_size == size and vs.sha256_file(f) == m.get(digest_key),
                    f'completed shard corrupted: {shard.name}/{filename}')
        complete.append((shard, records))
    # All validation precedes any mutation. Keep incomplete bytes intact, away from warehouse-add.
    archived = []
    if unfinished:
        dest = work / 'recovery-partials' / (datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8])
        dest.mkdir(parents=True)
        for p in unfinished:
            target = dest / p.name
            p.rename(target); archived.append(str(target))
    receipt = {'status': 'VERIFIED_BEREL_RESUME', 'tag': tag, 'plan_sha256': embed['plan_sha256'],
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
    args = ap.parse_args()
    try:
        print(json.dumps(validate(args.work, args.tag, args.model, args.package, args.window, args.warehouse, args.inputs_receipt_sha)), flush=True)
    except (vs.ContractError, OSError, ValueError, KeyError, TypeError) as e:
        print(f'resume refused (completed work unchanged): {e}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
