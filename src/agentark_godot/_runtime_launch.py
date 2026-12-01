"""Offline selection of loose projects or the distributed runtime pack.

The marker selects launch arguments only. It does not certify the executable,
pack contents, encryption, or protocol compatibility.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import stat


_MARKER = 'arkarena-runtime.json'
_DESCRIPTOR = {'schema': 'arkarena.runtime-launch/1', 'main_pack': 'arkarena.pck'}
_MAX_MARKER_BYTES = 4096


def _unique_object(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError('Duplicate runtime marker field')
        value[key] = item
    return value


def _regular_local_file(path: Path, root: Path):
    # The two runtime files must be physically inside the selected directory.
    # Reject links/reparse points even if their current target happens to be local.
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or path.resolve(strict=True) != root / path.name
            or getattr(info, 'st_file_attributes', 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise ValueError('Runtime marker and pack must be regular local files')
    return info


def project_arguments(*, project: str | Path | None = None,
                      packaged: bool = False,
                      main_pack: str | Path | None = None) -> list[str]:
    """Resolve the existing launch API without executing or modifying anything.

    Explicit packaged/main_pack calls retain their historical behavior. Only an
    ordinary project-directory call opts into automatic marker discovery.
    """
    if packaged:
        return [] if main_pack is None else ['--main-pack', str(Path(main_pack).resolve())]
    if project is None:
        raise ValueError('project is required for an editor runtime')
    root = Path(project).resolve()
    arguments = ['--path', str(root)]
    if main_pack is not None:
        return arguments + ['--main-pack', str(Path(main_pack).resolve())]
    marker = root / _MARKER
    if not os.path.lexists(marker):
        return arguments
    try:
        _regular_local_file(marker, root)
        with marker.open('rb') as stream:
            encoded = stream.read(_MAX_MARKER_BYTES + 1)
        if len(encoded) > _MAX_MARKER_BYTES:
            raise ValueError('Runtime marker exceeds byte limit')
        value = json.loads(encoded.decode('utf-8'), object_pairs_hook=_unique_object)
        if value != _DESCRIPTOR:
            raise ValueError('Invalid runtime marker schema or fields')
        pack = root / _DESCRIPTOR['main_pack']
        if _regular_local_file(pack, root).st_size == 0:
            raise ValueError('Empty runtime pack')
    except (OSError, ValueError, RecursionError):
        # Keep diagnostics bounded and do not leak parser text or external paths.
        raise ValueError('Invalid runtime launch marker or adjacent arkarena.pck') from None
    return ['--main-pack', str(pack)]
