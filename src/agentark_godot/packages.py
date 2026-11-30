"""Trusted task package tooling. Integrity checking is not code sandboxing."""
from __future__ import annotations
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import struct
import zipfile
from .numeric_json import MAX_FRAME_BYTES, measure, parse_json

SCHEMA = "agentark.task/0.1"
NAME = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


def read_manifest(path: str | Path) -> tuple[dict, str]:
    """Validate values and hash the SAME bounded original UTF-8 byte read.

    This trusted evaluator relationship is not an adversarial manifest sandbox.
    The runtime checks the raw hash and consumes these codec-carried values.
    """
    with Path(path).open('rb') as stream:
        raw = stream.read(MAX_FRAME_BYTES + 1)
    return validate_manifest(parse_json(raw)), hashlib.sha256(raw).hexdigest()


def validate_manifest(data: dict) -> dict:
    # Reject unsupported values before path/schema checks or any JSON copying.
    measure(data)
    if not isinstance(data, dict) or data.get("schema") != SCHEMA:
        raise ValueError("Unsupported task schema")
    for key in ("id", "version", "entry", "agents", "modes", "determinism", "action_schema"):
        if key not in data:
            raise ValueError(f"Missing manifest field: {key}")
    if not isinstance(data["id"], str) or not NAME.fullmatch(data["id"]):
        raise ValueError("Invalid task ID")
    if not isinstance(data['version'], str) or not data['version']:
        raise ValueError('Invalid task version')
    agents = data["agents"]
    if not isinstance(agents, list) or not 1 <= len(agents) <= 16 or any(not isinstance(a, str) or not NAME.fullmatch(a) for a in agents) or len(set(agents)) != len(agents):
        raise ValueError("Invalid agent roster")
    if not isinstance(data['modes'], list) or not data['modes'] or any(m not in ('sync','async') for m in data['modes']):
        raise ValueError('Invalid modes')
    if data["determinism"] not in ("exact_same_runtime", "not_guaranteed"):
        raise ValueError("Invalid determinism scope")
    if not isinstance(data['action_schema'], dict):
        raise ValueError('Missing action schema')
    if 'presentation' in data:
        from .presentation import validate_presentation
        validate_presentation(data['presentation'])
    entry = data['entry']
    if not isinstance(entry, str) or not entry.endswith('.gd'):
        raise ValueError('Entry must be a GDScript path')
    relative = entry.removeprefix('res://')
    if PurePosixPath(relative).is_absolute() or '..' in PurePosixPath(relative).parts or '\\' in relative:
        raise ValueError('Unsafe entry path')
    if entry.startswith('res://') and not entry.startswith(f"res://tasks/{data['id']}/"):
        raise ValueError('Entry outside task namespace')
    for key, upper in [('max_ticks',100000),('max_action_age_ticks',10000)]:
        if key in data and (type(data[key]) is not int or not 1 <= data[key] <= upper):
            raise ValueError(f'Invalid {key}')
    if 'min_task_sdk' in data and (not isinstance(data['min_task_sdk'],str) or not re.fullmatch(r'[0-9]{1,3}\.[0-9]{1,3}',data['min_task_sdk'])):
        raise ValueError('Invalid minimum Task SDK')
    if 'presentation' in data and tuple(map(int, data.get('min_task_sdk', '0.1').split('.'))) < (0, 5):
        raise ValueError('Task presentation requires minimum Task SDK 0.5')
    if 'action_modes' in data and (type(data['action_modes']) is not list or not data['action_modes'] or
            any(type(v) is not str or v not in ('legacy','func','code') for v in data['action_modes']) or
            len(set(data['action_modes'])) != len(data['action_modes'])):
        raise ValueError('Invalid action modes')
    if 'code_profile' in data and data['code_profile'] != 'native_gdscript_trusted':
        raise ValueError('Unsupported native code profile')
    if 'code_replay' in data and (data['code_replay'] != 'effective_commands' or
            data.get('code_profile') != 'native_gdscript_trusted' or data['determinism'] != 'exact_same_runtime'):
        raise ValueError('Invalid effective-command replay contract')
    simulation=data.get('simulation','explicit_state')
    if simulation not in ('explicit_state','native_physics'):
        raise ValueError('Unsupported simulation profile')
    from .lifecycle import is_native_input_barrier
    native_barrier = is_native_input_barrier(data)
    native_replay = data.get('native_replay') == 'fixed_step_isolated_v1'
    if 'native_replay' in data and (not native_replay or simulation != 'native_physics'
            or native_barrier or data['modes'] != ['async']
            or data['determinism'] != 'exact_same_runtime'
            or data.get('code_replay') != 'effective_commands'):
        raise ValueError('Invalid isolated fixed-step native replay profile')
    if simulation=='native_physics' and not native_barrier and (data['modes']!=['async'] or (data['determinism']!='not_guaranteed' and not native_replay)):
        raise ValueError('Native physics requires async and a declared determinism profile')
    from .lifecycle import validate_lifecycle
    validate_lifecycle(data)
    from .temporal import validate_temporal_capture
    from .errors import ProtocolError
    try:
        validate_temporal_capture(data)
    except ProtocolError as exc:
        raise ValueError(str(exc)) from exc
    if data.get('presentation', {}).get('schema') == 'agentark.presentation/0.2':
        if tuple(map(int, data.get('min_task_sdk', '0.1').split('.'))) < (0, 11):
            raise ValueError('Presentation 0.2 requires minimum Task SDK 0.11')
        from .presentation import resolve_presentation
        resolve_presentation(data)
    from .human_render_context import validate_descriptor
    validate_descriptor(data)
    from .roster import validate_roster
    validate_roster(data)
    return data


def validate_glb(data: bytes) -> None:
    """Only self-contained glTF2 GLB; external dependencies would escape inventory."""
    if len(data)<20 or data[:4]!=b'glTF':
        raise ValueError('Invalid GLB header')
    version,length=struct.unpack_from('<II',data,4)
    if version!=2 or length!=len(data):
        raise ValueError('Invalid GLB version/length')
    chunk_length,kind=struct.unpack_from('<II',data,12)
    if kind!=0x4E4F534A or 20+chunk_length>len(data):
        raise ValueError('Missing GLB JSON chunk')
    document=json.loads(data[20:20+chunk_length].decode().rstrip(' \x00'))
    for section in ('buffers','images'):
        for item in document.get(section,[]):
            if 'uri' in item:
                raise ValueError('External/data URI assets unsupported; use embedded GLB buffers')


def tree_identity(manifest_path: Path) -> str:
    root = manifest_path.parent
    h = hashlib.sha256()
    for file in sorted(root.rglob('*')):
        if file.is_symlink():
            raise ValueError('Task source must not contain symlinks')
        if file.is_file() and not any(p.startswith('.') for p in file.relative_to(root).parts):
            blob=file.read_bytes()
            if file.suffix.lower()=='.glb':validate_glb(blob)
            h.update(file.relative_to(root).as_posix().encode() + b'\0')
            h.update(hashlib.sha256(blob).digest())
    return h.hexdigest()


def build_pack(task_dir: str | Path, output: str | Path) -> Path:
    root, output = Path(task_dir).resolve(), Path(output).resolve()
    if output.is_relative_to(root):
        raise ValueError('Output must be outside task source')
    manifest, _ = read_manifest(root/'manifest.json')
    if manifest['entry'].startswith('res://'):
        raise ValueError('Build expects a source-relative entry')
    if not (root / manifest['entry']).is_file():
        raise ValueError('Missing entry')
    manifest = dict(manifest, entry=f"res://tasks/{manifest['id']}/{manifest['entry']}")
    contents = {}
    for file in sorted(root.rglob('*')):
        if file.is_symlink():
            raise ValueError('Symlink in task')
        if file.is_file() and file.name != 'manifest.json' and not any(p.startswith('.') for p in file.relative_to(root).parts):
            blob=file.read_bytes()
            if file.suffix.lower()=='.glb':validate_glb(blob)
            contents[f"tasks/{manifest['id']}/{file.relative_to(root).as_posix()}"] = blob
    manifest['files'] = {name: hashlib.sha256(data).hexdigest() for name,data in contents.items()}
    # Inventory expansion is validated before creating an ordinary JSON copy.
    measure(manifest)
    contents['manifest.json'] = json.dumps(manifest,sort_keys=True,indent=2).encode()
    if len(contents['manifest.json']) > MAX_FRAME_BYTES:
        raise ValueError('Oversized package manifest')
    output.parent.mkdir(parents=True,exist_ok=True)
    with zipfile.ZipFile(output,'w',zipfile.ZIP_DEFLATED) as archive:
        for name,data in sorted(contents.items()):
            info=zipfile.ZipInfo(name, date_time=(2026,1,1,0,0,0))
            info.compress_type=zipfile.ZIP_DEFLATED
            archive.writestr(info,data)
    return output


def inspect_pack(path: str | Path) -> dict:
    with zipfile.ZipFile(path) as z:
        infos=z.infolist()
        names=[i.filename for i in infos]
        if len(names)!=len(set(names)) or sum(i.file_size for i in infos)>1024**3:
            raise ValueError('Duplicate entries or oversized pack')
        for i in infos:
            p=PurePosixPath(i.filename)
            if p.is_absolute() or '..' in p.parts or '\\' in i.filename or ((i.external_attr>>16)&0o170000)==0o120000:
                raise ValueError('Unsafe pack entry')
        if z.getinfo('manifest.json').file_size > MAX_FRAME_BYTES:
            raise ValueError('Oversized package manifest')
        with z.open('manifest.json') as stream:
            raw_manifest = stream.read(MAX_FRAME_BYTES + 1)
        manifest=validate_manifest(parse_json(raw_manifest))
        files=manifest.get('files',{})
        if set(names)!={'manifest.json',*files}:
            raise ValueError('Package content inventory mismatch')
        for name,digest in files.items():
            if not name.startswith(f"tasks/{manifest['id']}/"):
                raise ValueError('File outside task namespace')
            blob=z.read(name)
            if hashlib.sha256(blob).hexdigest()!=digest:
                raise ValueError('Package checksum mismatch')
            if name.lower().endswith('.glb'):validate_glb(blob)
        return manifest
