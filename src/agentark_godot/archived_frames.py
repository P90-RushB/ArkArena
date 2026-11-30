"""Bounded read-only presentation of committed, own-role temporal originals.

Only WorkspaceView owns admission and cumulative quotas. This module is not a
runtime capture API, raw filesystem reader, or source of gameplay authority.
Pillow is optional and is imported only when producing a contact sheet.
"""
from __future__ import annotations

import base64
from dataclasses import replace
from io import BytesIO
from math import isqrt

from .errors import ProtocolError
from .numeric_json import encode_frame
from .temporal import validate_temporal_index
from .workspace import WorkspaceError, _fail, _image_info, _parse, _path, _sha


MAX_SAMPLES = 12
MAX_SOURCE_BYTES = 12 * 1024 * 1024
MAX_SOURCE_PIXELS = 12 * 1024 * 1024
MAX_OUTPUT_BYTES = 8 * 1024 * 1024
MAX_SHEET_PIXELS = 2 * 1024 * 1024
COMMIT_SCHEMA = 'agentark.temporal_index_commit/0.1'


def _read(view, path, scope, bound):
    """Check the admitted size before allocating the immutable payload."""
    parts = _path(path)
    if len(parts) < 3 or parts[0] != 'records':
        _fail('temporal_history_scope_mismatch')
    record = view._records.get(parts[1])
    if record is None:
        _fail('file_not_in_scope')
    if record['scope'] != scope:
        _fail('temporal_history_scope_mismatch')
    item = next((row for row in record['files'] if row['path'] == '/'.join(parts[2:])), None)
    if item is None:
        _fail('file_not_in_scope')
    if item['bytes'] > bound:
        _fail('temporal_frame_source_quota')
    result = view._data(path)
    if result['provenance'] != scope:
        _fail('temporal_history_scope_mismatch')
    return result


def _index(view, path):
    parts = _path(path)
    if len(parts) != 3 or parts[0] != 'records' or parts[2] != 'index.json':
        _fail('temporal_index_path_required')
    record = view._records.get(parts[1])
    if record is None:
        _fail('file_not_in_scope')
    scope = dict(record['scope'])
    if (scope['source'] != 'temporal_history' or scope['decision_id'] is not None or
            scope['run_id'] != view.workspace.run_id or scope['agent_id'] != view.workspace.agent_id):
        _fail('temporal_history_scope_mismatch')
    source = _read(view, path, scope, 2 * 1024 * 1024)
    index = _parse(source['data'])
    try:
        validate_temporal_index(index, binding={key: scope[key] for key in
                                               ('run_id', 'attempt_id', 'agent_id')})
    except (ProtocolError, ValueError, TypeError):
        _fail('temporal_history_index_invalid')
    if index['capture_state'] != 'sealed_complete':
        _fail('temporal_history_incomplete')
    digest = _sha(encode_frame(index))
    # The existing publisher writes these canonical, content-addressed records
    # only after the stopped runtime commit. No arbitrary commit-like file can
    # promote a raw index, and future publications remain outside this view.
    if parts[1] != 'temporal-index-' + digest:
        _fail('temporal_history_index_mismatch')
    marker_path = 'records/temporal-commit-' + digest + '/commit.json'
    marker = _read(view, marker_path, scope, 4096)
    expected = {'schema': COMMIT_SCHEMA,
                **{key: scope[key] for key in ('run_id', 'attempt_id', 'agent_id')},
                'channel': index['channel'], 'record_id': parts[1], 'path': path, 'digest': digest}
    if _parse(marker['data']) != expected:
        _fail('temporal_history_commit_invalid')
    return index, source, marker, digest


def _pil():
    try:
        from PIL import Image, ImageDraw, ImageFont
    except ImportError:
        raise WorkspaceError('contact_sheet_unavailable',
                             'Contact sheets require the optional media dependency; use format="frames".') from None
    return Image, ImageDraw, ImageFont


def _raster_chunks(data):
    """Discard non-pixel ancillary PNG chunks before the optional decoder.

    The original is already CRC/deflate-validated. Text, ICC and EXIF metadata
    are irrelevant to the derived sheet and must not inflate decoder memory.
    Palette transparency remains part of the source pixels.
    """
    chunks = [data[:8]]
    cursor = 8
    while cursor < len(data):
        end = cursor + int.from_bytes(data[cursor:cursor + 4], 'big') + 12
        if data[cursor + 4:cursor + 8] in (b'IHDR', b'PLTE', b'tRNS', b'IDAT', b'IEND'):
            chunks.append(data[cursor:end])
        cursor = end
    return b''.join(chunks)


class _BoundedOutput(BytesIO):
    def __init__(self, bound):
        super().__init__()
        self.bound = bound

    def write(self, data):
        if self.tell() + len(data) > self.bound:
            _fail('tool_image_quota')
        return super().write(data)


def _sheet(rows, originals, index, limits, byte_bound):
    Image, ImageDraw, ImageFont = _pil()
    columns = min(3, isqrt(len(rows) - 1) + 1)
    tile_width = min(320, max(224, 12 + max(row['width'] for row in rows)))
    tile_height = min(240, max(80, 12 + max(row['height'] for row in rows)))
    label_height = 24
    width = columns * tile_width
    heading = 'Archived frames (derived) | attempt=' + index['attempt_id'] + ' | channel=' + index['channel']
    font = ImageFont.load_default(size=14)
    heading_lines, line = [], ''
    for character in heading:
        if font.getlength(line + character) > width - 12:
            heading_lines.append(line)
            line = ''
        line += character
    heading_lines.append(line)
    header = 10 + len(heading_lines) * 18
    height = header + ((len(rows) + columns - 1) // columns) * (tile_height + label_height)
    if width * height > min(limits.max_image_pixels, MAX_SHEET_PIXELS):
        _fail('image_pixel_quota')
    sheet = Image.new('RGB', (width, height), '#181c24')
    try:
        draw = ImageDraw.Draw(sheet)
        for line_number, text in enumerate(heading_lines):
            draw.text((6, 4 + line_number * 18), text, font=font, fill='white')
        for number, (row, data) in enumerate(zip(rows, originals)):
            x = (number % columns) * tile_width
            y = header + (number // columns) * (tile_height + label_height)
            try:
                with Image.open(BytesIO(_raster_chunks(data))) as image:
                    image.load()
                    thumbnail = image.convert('RGBA')
                    try:
                        thumbnail.thumbnail((tile_width - 8, tile_height - 8), Image.Resampling.LANCZOS)
                        sheet.paste(thumbnail, (x + (tile_width - thumbnail.width) // 2,
                                               y + (tile_height - thumbnail.height) // 2), thumbnail)
                    finally:
                        thumbnail.close()
            except (OSError, ValueError, SyntaxError):
                _fail('invalid_image')
            draw.text((x + 6, y + tile_height),
                      f"#{row['seq']} | tick {row['capture_tick']} | {row['kind']}",
                      font=font, fill='white')
        with _BoundedOutput(byte_bound) as output:
            sheet.save(output, format='PNG')
            return output.getvalue()
    finally:
        sheet.close()


def view_frames(view, index_path, *, start_tick, end_tick, samples, format):
    """Internal operation: caller holds the view lock and charges one call."""
    if type(samples) is not int or not 1 <= samples <= MAX_SAMPLES:
        _fail('invalid_frame_samples')
    if type(format) is not str or format not in ('contact_sheet', 'frames'):
        _fail('invalid_frame_format')
    if any(value is not None and (type(value) is not int or value < 0) for value in (start_tick, end_tick)):
        _fail('invalid_frame_range')
    if start_tick is not None and end_tick is not None and start_tick > end_tick:
        _fail('invalid_frame_range')
    index, source, marker, digest = _index(view, index_path)
    available = index['frames']
    matching = [row for row in available if
                (start_tick is None or row['capture_tick'] >= start_tick) and
                (end_tick is None or row['capture_tick'] <= end_tick)]
    count = min(samples, len(matching))
    positions = ([] if not count else [len(matching) - 1] if count == 1 else
                 [i * (len(matching) - 1) // (count - 1) for i in range(count)])
    selected = [matching[position] for position in positions]
    limits = view.workspace.limits
    image_count = count if format == 'frames' else min(1, count)
    if view._images + image_count > limits.max_images:
        _fail('tool_image_quota')
    # Validate declared processing bounds before any selected PNG is read or
    # decompressed. Cumulative image quotas charge returned images only once.
    if (sum(row['byte_length'] for row in selected) > MAX_SOURCE_BYTES or
            sum(row['width'] * row['height'] for row in selected) > MAX_SOURCE_PIXELS):
        _fail('temporal_frame_source_quota')
    source_limits = replace(limits, max_image_bytes=min(limits.max_image_bytes, 1024 * 1024),
                            max_image_pixels=min(limits.max_image_pixels, 1024 * 1024))
    originals, rows, images = [], [], []
    for row in selected:
        if row['width'] * row['height'] > source_limits.max_image_pixels:
            _fail('image_pixel_quota')
        parts = _path(row['path'])
        if (len(parts) != 4 or parts[0] != 'records' or parts[2] != 'frames' or
                parts[3] != '%06d.png' % row['seq']):
            _fail('temporal_frame_path_mismatch')
        item = _read(view, row['path'], source['provenance'],
                     min(row['byte_length'], source_limits.max_image_bytes))
        data = item['data']
        if len(data) != row['byte_length'] or item['sha256'] != row['png_sha256']:
            _fail('temporal_frame_integrity_error')
        mime, width, height = _image_info(data, source_limits)
        if mime != 'image/png' or (width, height) != (row['width'], row['height']):
            _fail('temporal_frame_integrity_error')
        originals.append(data)
        rows.append({**row, 'record_digest': item['record_digest']})
        images.append({'mime_type': mime, 'width': width, 'height': height,
                       'bytes': len(data), 'sha256': item['sha256']})
    output_bound = min(MAX_OUTPUT_BYTES, limits.max_total_image_bytes - view._image_bytes)
    if format == 'contact_sheet' and count:
        payloads = [_sheet(rows, originals, index, limits, min(output_bound, limits.max_image_bytes))]
        data = payloads[0]
        mime, width, height = _image_info(data, limits)
        images = [{'mime_type': mime, 'width': width, 'height': height,
                   'bytes': len(data), 'sha256': _sha(data)}]
    else:
        payloads = originals
    if sum(map(len, payloads)) > output_bound:
        _fail('tool_image_quota')
    result = {'format': format, 'index_path': index_path, 'index_digest': digest,
              'record_digest': source['record_digest'], 'provenance': source['provenance'],
              'commit_path': marker['path'], 'commit_sha256': marker['sha256'],
              'attempt_id': index['attempt_id'], 'channel': index['channel'],
              'capture_state': index['capture_state'], 'delivery_state': index['delivery_state'],
              'derived': format == 'contact_sheet', 'authority': 'none',
              'available_count': len(available),
              'available_range': {'start_tick': available[0]['capture_tick'], 'end_tick': available[-1]['capture_tick']},
              'matching_count': len(matching), 'selected_count': count, 'sampled': count < len(matching),
              'selected': rows,
              'sampling': {'method': 'even_row_positions_inclusive_endpoints', 'single_sample': 'latest',
                           'duplicates': 'preserved', 'requested_samples': samples,
                           'start_tick': start_tick, 'end_tick': end_tick, 'positions': positions},
              'images': images}
    # Image descriptors count as text; only base64 payloads are excluded. All
    # output quotas are checked before either cumulative counter is updated.
    view._text(result)
    view._images += len(images)
    view._image_bytes += sum(map(len, payloads))
    for image, data in zip(images, payloads):
        image['data'] = base64.b64encode(data).decode('ascii')
    return result
