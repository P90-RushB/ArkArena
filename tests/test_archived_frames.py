"""No-engine, portable admission/media regression tests for archived viewing."""
import base64
from dataclasses import replace
import hashlib
from io import BytesIO
import json
from pathlib import Path
import struct
import tempfile
import unittest
from unittest.mock import patch
import zlib

from agentark_godot import archived_frames
from agentark_godot.numeric_json import encode_frame
from agentark_godot.workspace import (FileWorkspace, RecordSnapshot, WorkspaceError,
                                     WorkspaceScope)


def png(width=16, height=12, color=(42, 100, 205)):
    def chunk(kind, data):
        return struct.pack('>I', len(data)) + kind + data + struct.pack('>I', zlib.crc32(kind + data) & 0xffffffff)
    return (b'\x89PNG\r\n\x1a\n' + chunk(b'IHDR', struct.pack('>IIBBBBB', width, height, 8, 2, 0, 0, 0)) +
            chunk(b'IDAT', zlib.compress((b'\x00' + bytes(color) * width) * height)) + chunk(b'IEND', b''))


def publish_archive(workspace, *, attempt='attempt-1', scope=None, committed=True,
                    mutate_index=None, mutate_marker=None, frame_scope=None, data=None):
    """Synthetic admitted closed archive; repeated pixels and duplicate end tick."""
    scope = scope or WorkspaceScope(workspace.run_id, attempt, workspace.agent_id, source='temporal_history')
    data = png() if data is None else data
    record_id = 'temporal-test-' + attempt
    frames = []
    files = []
    for seq, (tick, kind) in enumerate(((0, 'initial'), (10, 'periodic'), (20, 'periodic'),
                                       (30, 'periodic'), (40, 'periodic'), (40, 'terminal')), 1):
        name = 'frames/%06d.png' % seq
        frames.append({'seq': seq, 'capture_tick': tick, 'kind': kind, 'camera': 'player',
                       'path': 'records/' + record_id + '/' + name, 'width': 16, 'height': 12,
                       'byte_length': len(data), 'png_sha256': hashlib.sha256(data).hexdigest()})
        files.append((name, data))
    workspace.publish(RecordSnapshot(record_id, tuple(files)), frame_scope or scope)
    index = {'schema': 'agentark.temporal_index/0.1', 'run_id': workspace.run_id,
             'attempt_id': attempt, 'agent_id': workspace.agent_id, 'channel': 'motion',
             'capture_state': 'sealed_complete', 'capture_error': '', 'delivery_state': 'durable', 'frames': frames}
    if mutate_index:
        mutate_index(index)
    digest = hashlib.sha256(encode_frame(index)).hexdigest()
    ident = 'temporal-index-' + digest
    path = 'records/' + ident + '/index.json'
    workspace.publish(RecordSnapshot(ident, (('index.json', json.dumps(index).encode()),)), scope)
    if committed:
        marker = {'schema': archived_frames.COMMIT_SCHEMA, 'run_id': workspace.run_id, 'attempt_id': attempt,
                  'agent_id': workspace.agent_id, 'channel': 'motion', 'record_id': ident, 'path': path, 'digest': digest}
        if mutate_marker:
            mutate_marker(marker)
        workspace.publish(RecordSnapshot('temporal-commit-' + digest,
                                         (('commit.json', json.dumps(marker).encode()),)), scope)
    return path, index, data


class ArchivedFramesTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        # A new child lets the Windows workspace create its private ACL.
        # macOS may give TemporaryDirectory a symlinked /var prefix.
        self.root = Path(temporary.name).resolve() / 'workspace'
        self.workspace = FileWorkspace(self.root, run_id='run-1', agent_id='own')

    def view(self, attempts=('attempt-1',)):
        view = self.workspace.begin(allowed_attempt_ids=attempts)
        self.addCleanup(view.close)
        return view

    def assert_code(self, code, call):
        with self.assertRaises(WorkspaceError) as raised:
            call()
        self.assertEqual(raised.exception.code, code)

    def test_originals_even_selection_and_single_quota_charge(self):
        path, index, original = publish_archive(self.workspace)
        view = self.view()
        result = view.view_frames(path, samples=4, format='frames')
        self.assertEqual([row['seq'] for row in result['selected']], [1, 2, 4, 6])
        self.assertEqual(result['sampling']['positions'], [0, 1, 3, 5])
        self.assertEqual([base64.b64decode(image['data']) for image in result['images']], [original] * 4)
        self.assertEqual(result['available_range'], {'start_tick': 0, 'end_tick': 40})
        self.assertEqual((result['available_count'], result['matching_count'], result['selected_count']), (6, 6, 4))
        self.assertEqual((result['attempt_id'], result['channel']), ('attempt-1', 'motion'))
        self.assertEqual((result['capture_state'], result['delivery_state']), ('sealed_complete', 'durable'))
        self.assertTrue(result['sampled'])
        self.assertEqual((view._calls, view._images, view._image_bytes), (1, 4, 4 * len(original)))
        self.assertGreater(view._text_bytes, 0)
        self.assertFalse(result['derived'])
        self.assertEqual(result['authority'], 'none')

    def test_inclusive_bounds_keep_distinct_rows_with_duplicate_pixels_and_tick(self):
        path, _, _ = publish_archive(self.workspace)
        result = self.view().view_frames(path, start_tick=40, end_tick=40, samples=12, format='frames')
        self.assertEqual([row['seq'] for row in result['selected']], [5, 6])
        self.assertEqual([row['kind'] for row in result['selected']], ['periodic', 'terminal'])
        self.assertEqual(len(result['images']), 2)
        self.assertFalse(result['sampled'])

    def test_one_selects_latest_and_empty_range_returns_no_images(self):
        path, _, _ = publish_archive(self.workspace)
        view = self.view()
        result = view.view_frames(path, end_tick=25, samples=1, format='frames')
        self.assertEqual([row['seq'] for row in result['selected']], [3])
        empty = view.view_frames(path, start_tick=100)
        self.assertEqual((empty['images'], empty['selected'], empty['matching_count']), ([], [], 0))
        self.assertEqual(view._images, 1)

    def test_contact_sheet_decodable_labeled_and_one_image(self):
        try:
            from PIL import Image
        except ImportError:
            self.skipTest('optional media dependency not installed')
        path, _, _ = publish_archive(self.workspace)
        view = self.view()
        result = view.view_frames(path)
        self.assertTrue(result['derived'])
        self.assertEqual(len(result['images']), 1)
        raw = base64.b64decode(result['images'][0]['data'])
        with Image.open(BytesIO(raw)) as image:
            image.load()
            self.assertEqual(image.size, (result['images'][0]['width'], result['images'][0]['height']))
            self.assertEqual(image.width, 448)  # Two columns for four small source frames.
            self.assertLess(image.height, 300)
            self.assertNotEqual(image.getpixel((0, 0)), (255, 255, 255))
            self.assertGreater(len(image.crop((0, 0, image.width, 28)).getcolors(65536)), 1)
        self.assertEqual((view._calls, view._images, view._image_bytes), (1, 1, len(raw)))

    def test_missing_optional_decoder_only_disables_contact_sheet(self):
        path, _, _ = publish_archive(self.workspace)
        view = self.view()
        with patch.dict('sys.modules', {'PIL': None}):
            self.assert_code('contact_sheet_unavailable', lambda: view.view_frames(path))
            self.assertEqual(len(view.view_frames(path, format='frames')['images']), 4)

    def test_invalid_argument_types_fail_closed(self):
        path, _, _ = publish_archive(self.workspace)
        for args in ({'samples': True}, {'samples': 0}, {'samples': 13}, {'samples': 1.0},
                     {'start_tick': True}, {'end_tick': -1}, {'start_tick': 11, 'end_tick': 10},
                     {'format': 'originals'}, {'format': []}):
            with self.subTest(args=args), self.assertRaises(WorkspaceError):
                self.view().view_frames(path, **args)

    def test_raw_notes_and_unadmitted_attempts_rejected(self):
        path, _, _ = publish_archive(self.workspace)
        for invalid in ('notes/index.json', 'raw/index.json', '../index.json', '/tmp/index.json'):
            with self.subTest(path=invalid), self.assertRaises(WorkspaceError):
                self.view().view_frames(invalid)
        self.assert_code('file_not_in_scope', lambda: self.view(('attempt-other',)).view_frames(path))

    def test_marker_missing_and_view_before_publication_cannot_read_later_marker(self):
        path, index, _ = publish_archive(self.workspace, committed=False)
        view = self.view()
        self.assert_code('file_not_in_scope', lambda: view.view_frames(path))
        digest = hashlib.sha256(encode_frame(index)).hexdigest()
        marker = {'schema': archived_frames.COMMIT_SCHEMA, 'run_id': 'run-1', 'attempt_id': 'attempt-1',
                  'agent_id': 'own', 'channel': 'motion', 'record_id': path.split('/')[1], 'path': path, 'digest': digest}
        self.workspace.publish(RecordSnapshot('temporal-commit-' + digest,
            (('commit.json', json.dumps(marker).encode()),)), WorkspaceScope('run-1', 'attempt-1', 'own', source='temporal_history'))
        self.assert_code('file_not_in_scope', lambda: view.view_frames(path))
        self.assertEqual(len(self.view().view_frames(path, format='frames')['images']), 4)

    def test_foreign_marker_scope_or_linkage_rejected(self):
        path, _, _ = publish_archive(self.workspace, mutate_marker=lambda marker: marker.update(agent_id='peer'))
        self.assert_code('temporal_history_commit_invalid', lambda: self.view().view_frames(path))

    def test_non_temporal_source_rejected(self):
        path, _, _ = publish_archive(self.workspace, scope=WorkspaceScope('run-1', 'attempt-1', 'own', source='raw'))
        self.assert_code('temporal_history_scope_mismatch', lambda: self.view().view_frames(path))

    def test_selected_frame_foreign_attempt_rejected_even_if_both_admitted(self):
        path, _, _ = publish_archive(self.workspace,
            frame_scope=WorkspaceScope('run-1', 'attempt-other', 'own', source='temporal_history'))
        self.assert_code('temporal_history_scope_mismatch',
                         lambda: self.view(('attempt-1', 'attempt-other')).view_frames(path))

    def test_incomplete_index_rejected(self):
        path, _, _ = publish_archive(self.workspace, mutate_index=lambda index:
            index.update(capture_state='sealed_incomplete', capture_error='temporal_capacity'))
        self.assert_code('temporal_history_incomplete', lambda: self.view().view_frames(path))

    def test_wrong_frame_hash_rejected(self):
        path, _, _ = publish_archive(self.workspace, mutate_index=lambda index:
            index['frames'][0].update(png_sha256='0' * 64))
        self.assert_code('temporal_frame_integrity_error', lambda: self.view().view_frames(path, format='frames'))

    def test_wrong_frame_dimensions_rejected(self):
        path, _, _ = publish_archive(self.workspace, mutate_index=lambda index:
            index['frames'][0].update(width=17))
        self.assert_code('temporal_frame_integrity_error', lambda: self.view().view_frames(path))

    def test_wrong_frame_sequence_path_rejected(self):
        def swap(index):
            one, two = index['frames'][:2]
            one['path'], two['path'] = two['path'], one['path']
        path, _, _ = publish_archive(self.workspace, mutate_index=swap)
        self.assert_code('temporal_frame_path_mismatch', lambda: self.view().view_frames(path))

    def test_structurally_corrupt_png_rejected(self):
        path, _, _ = publish_archive(self.workspace, data=png()[:-1] + b'!')
        self.assert_code('invalid_image', lambda: self.view().view_frames(path))

    def test_record_corruption_after_admission_rejected(self):
        path, _, _ = publish_archive(self.workspace)
        view = self.view()
        record = self.workspace.directory / 'records' / (hashlib.sha256(b'temporal-test-attempt-1').hexdigest() + '.record')
        with record.open('r+b') as stream:
            stream.seek(-1, 2)
            stream.write(b'!')
        self.assert_code('record_integrity_error', lambda: view.view_frames(path, samples=1))

    def test_output_image_quota_checks_without_partial_charge(self):
        path, _, _ = publish_archive(self.workspace)
        self.workspace.limits = replace(self.workspace.limits, max_images=3)
        view = self.view()
        self.assert_code('tool_image_quota', lambda: view.view_frames(path, format='frames'))
        self.assertEqual((view._images, view._image_bytes, view._text_bytes), (0, 0, 0))
        self.assertEqual(view._calls, 1)
        self.assertEqual(len(view.view_frames(path, samples=3, format='frames')['images']), 3)
        self.assert_code('tool_image_quota', lambda: view.view_frames(path, samples=1, format='frames'))

    def test_output_byte_and_text_quota_are_atomic(self):
        path, _, original = publish_archive(self.workspace)
        self.workspace.limits = replace(self.workspace.limits, max_total_image_bytes=len(original))
        view = self.view()
        self.assert_code('tool_image_quota', lambda: view.view_frames(path, samples=2, format='frames'))
        self.assertEqual(view._images, 0)
        self.workspace.limits = replace(self.workspace.limits, max_total_text_bytes=1)
        self.assert_code('tool_text_quota', lambda: view.view_frames(path, samples=1, format='frames'))
        self.assertEqual((view._images, view._image_bytes, view._text_bytes), (0, 0, 0))

    def test_source_byte_and_pixel_caps(self):
        path, _, original = publish_archive(self.workspace)
        view = self.view()
        with patch.object(archived_frames, 'MAX_SOURCE_BYTES', len(original)):
            self.assert_code('temporal_frame_source_quota', lambda: view.view_frames(path))
        with patch.object(archived_frames, 'MAX_SOURCE_PIXELS', 1):
            self.assert_code('temporal_frame_source_quota', lambda: view.view_frames(path))
        self.assertEqual((view._images, view._image_bytes, view._text_bytes), (0, 0, 0))

    def test_existing_view_image_and_frame_query_share_quota(self):
        path, index, _ = publish_archive(self.workspace)
        self.workspace.limits = replace(self.workspace.limits, max_images=1)
        view = self.view()
        view.view_image(index['frames'][0]['path'])
        self.assert_code('tool_image_quota', lambda: view.view_frames(path, samples=1, format='frames'))

    def test_closed_and_exhausted_calls_still_apply(self):
        path, _, _ = publish_archive(self.workspace)
        self.workspace.limits = replace(self.workspace.limits, max_calls=1)
        view = self.view()
        view.view_frames(path, samples=1, format='frames')
        self.assert_code('tool_call_quota', lambda: view.view_frames(path))
        view.close()
        self.assert_code('workspace_view_closed', lambda: view.view_frames(path))

    def test_read_only_workspace_and_records_unchanged(self):
        path, _, _ = publish_archive(self.workspace)
        def snapshot():
            return {str(file.relative_to(self.root)): hashlib.sha256(file.read_bytes()).hexdigest()
                    for file in self.root.rglob('*') if file.is_file()}
        before = snapshot()
        readonly = FileWorkspace(self.root, run_id='run-1', agent_id='own', read_only=True)
        view = readonly.begin(allowed_attempt_ids=('attempt-1',))
        try:
            self.assertEqual(len(view.view_frames(path, format='frames')['images']), 4)
        finally:
            view.close()
        self.assertEqual(snapshot(), before)


if __name__ == '__main__':
    unittest.main()
