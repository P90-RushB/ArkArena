"""Portable, explicitly private HumanView exports from scoped durable archives.

No task-specific renderer, model inference, or canonical journal access. Images
are retained originals, not reconstructed gameplay. No implicit public sharing.
"""
from __future__ import annotations

import hashlib
from importlib.resources import files
import json
import os
from pathlib import Path
import re
import shutil

from .humanview import HumanViewDataSource

_MIMES = {'image/png': '.png', 'image/jpeg': '.jpg', 'image/gif': '.gif', 'image/webp': '.webp'}
_FILE_ID = re.compile(r'/api/(?:files|media)/([0-9a-f]{64})\Z')


def export_humanview(source: HumanViewDataSource, output, *, allow_private_export=False,
                     max_bytes=256 * 1024 * 1024):
    """Export the selected projection to a new, offline index.html directory.

    Caller must explicitly acknowledge that exported originals can include private
    model/role information. FileWorkspace's immutable-publication and hash checks
    remain authoritative. New publications during export are not included.
    Failure removes only this call's new directory, never existing user files.
    """
    if not isinstance(source, HumanViewDataSource):
        raise TypeError('Expected a scoped HumanViewDataSource')
    if allow_private_export is not True:
        raise PermissionError('Explicit allow_private_export=True is required; this is not a public/redacted export')
    if type(max_bytes) is not int or not 1 <= max_bytes <= 2 * 1024**3:
        raise ValueError('max_bytes must be 1..2147483648')
    output = Path(output)
    # mkdir exclusive; no accidental overwrite/merging with previous evidence.
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    written, inventory = 0, []

    def write(relative, data):
        nonlocal written
        if written + len(data) > max_bytes:
            raise ValueError('Offline export exceeds max_bytes; select fewer runs/roles or explicitly raise limit')
        with (output / relative).open('xb') as stream:
            os.chmod(output / relative, 0o600)
            stream.write(data)
        written += len(data)
        inventory.append({'path': relative, 'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest()})

    try:
        (output / 'files').mkdir(mode=0o700)
        # Freeze the indexed set. Immutable files are rechecked on every read;
        # this lock excludes in-process refresh, not external producers.
        with source._lock:
            source.refresh(force=True)
            metadata = source.metadata()
            indexed = sorted(source._records.values(), key=lambda r: r['sequence'])
            identities = [record['id'] for record in indexed]
            details, summaries, saved = {}, [], {}
            for identity in identities:
                detail = source.record(identity)
                summaries.append({k: detail[k] for k in (
                    'id', 'sequence', 'record_id', 'kind', 'created_at', 'run_id',
                    'attempt_id', 'agent_id', 'decision_id', 'tick', 'source')})
                for descriptor in detail['files'] + detail['images']:
                    match = _FILE_ID.fullmatch(descriptor['url'])
                    if not match:
                        raise ValueError('Unexpected archive file identifier')
                    fid = match[1]
                    media = descriptor['url'].startswith('/api/media/')
                    key = fid, media
                    if key not in saved:
                        blob, mime = source.file_bytes(fid, media=media)
                        # Never retain executable extensions from arbitrary archive
                        # names. Raster types are validated by the workspace reader.
                        suffix = _MIMES[mime] if media else '.bin'
                        relative = 'files/' + fid + suffix
                        write(relative, blob)
                        saved[key] = relative
                    descriptor['url'] = saved[key]
                detail['raw']['original_files'] = 'Exact original bytes in files/; this export is private, not redacted.'
                details[identity] = detail
        metadata['live'] = {'mode': 'offline_snapshot', 'meaning': 'Frozen archive, no networking or inference'}
        metadata['warnings'].append('PRIVATE OFFLINE EXPORT / 私有离线包：不是公开脱敏数据；分享前核查所有角色原始内容。')
        metadata['retention']['description'] = 'Frozen copies of selected originals; no live updates. 私有授权投影快照，未录制内容不会重建。'
        metadata['scope']['description'] += ' Exported copies preserve this scope but have no access-control server.'
        payload = {'schema': 'agentark.offline_humanview/0.1', 'meta': metadata,
                   'events': summaries, 'records': details}
        text = json.dumps(payload, ensure_ascii=True, allow_nan=False, separators=(',', ':'))
        text = text.replace('<', '\\u003c').replace('>', '\\u003e').replace('&', '\\u0026')
        resource = files('agentark_godot.humanview_static')
        page = resource.joinpath('index.html').read_text()
        page = page.replace('href="/styles.css"', 'href="styles.css"').replace('src="/app.js"', 'src="app.js"').replace('href="/"', 'href="index.html"')
        page = page.replace('<head>', '<head><meta http-equiv="Content-Security-Policy" content="default-src \'none\'; script-src \'self\'; style-src \'self\'; img-src \'self\' data:; connect-src \'none\'; base-uri \'none\'; form-action \'none\'">')
        page = page.replace('Own/public/evaluator scopes are enforced by the server, not by these controls. 可见范围由服务端限制。', 'Private exported projection; all included bytes are accessible to anyone holding this folder. 私有离线投影，持有此目录即可读取全部内容。')
        page = page.replace('<script defer src="app.js"></script>', '<script id="offline-data" type="application/json">' + text + '</script><script defer src="app.js"></script>')
        write('index.html', page.encode('utf-8'))
        write('app.js', resource.joinpath('app.js').read_bytes())
        write('styles.css', resource.joinpath('styles.css').read_bytes())
        write('README.txt', ("Open index.html in a modern browser. No server, internet, model or Godot is needed.\n"
             "This is a PRIVATE scoped archive, NOT automatically safe for public release.\n"
             "It displays only recorded observations/images/actions/feedback/model calls.\n"
             "It does not re-simulate gameplay, create missing video, or claim exact replay validation.\n"
             "Some records/images may be absent due to original capture/retention policies.\n"
             "Original non-image files use .bin for safe download; their original names appear in the UI.\n"
             "请打开 index.html。此包为私有数据，分享前请检查模型和各角色记录。\n").encode())
        receipt = {'schema': 'agentark.offline_export/0.1', 'scope': metadata['scope'],
                   'records': len(details), 'bytes_before_manifest': written, 'files': list(inventory),
                   'exact_replay_performed': False}
        write('manifest.json', (json.dumps(receipt, ensure_ascii=False, indent=2) + '\n').encode())
        return receipt
    except BaseException:
        shutil.rmtree(output)
        raise
