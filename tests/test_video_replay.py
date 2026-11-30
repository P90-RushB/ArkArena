import json
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase, skipUnless

from agentark_godot.match_server import read_video_replay
from agentark_godot.spectator import viewer_routes


@skipUnless(find_spec('mcp'), 'Requires the optional match extra')
class VideoReplayTests(IsolatedAsyncioTestCase):
    async def test_public_video_ranges_and_spectator_only_chat(self):
        from httpx import ASGITransport, AsyncClient
        from starlette.applications import Starlette

        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / 'video-replay.json').write_text(json.dumps({
                'schema': 'arkarena.video_replay/1',
                'title': 'Match replay', 'result': 'Player 1 wins',
                'models': {'player_1': 'Model X'}, 'commentary_visibility': 'spectators',
                'commentary': [{'seq': 1, 'game': 1, 'turn': 0, 'agent': 'player_1', 'text': 'Ready.'}],
                'highlights': [{'seconds': 2, 'label': 'Player 2 eliminated'}],
                'private_source': 'source must not be served',
            }), encoding='utf-8')
            (directory / 'replay.mp4').write_bytes(b'0123456789')
            (directory / 'private-record.json').write_text('private', encoding='utf-8')
            snapshot, video = read_video_replay(directory)
            routes = viewer_routes(snapshot.copy, board=False, watch_token='viewer', video=video)
            transport = ASGITransport(app=Starlette(routes=routes))
            async with AsyncClient(transport=transport, base_url='http://test') as client:
                page = await client.get('/')
                self.assertIn('<video', page.text)
                self.assertIn("media-src 'self'", page.headers['content-security-policy'])
                chunk = await client.get('/replay.mp4', headers={'Range': 'bytes=3-5'})
                self.assertEqual((chunk.status_code, chunk.content), (206, b'345'))
                self.assertEqual(chunk.headers['content-type'], 'video/mp4')
                self.assertEqual(chunk.headers['content-range'], 'bytes 3-5/10')
                score = (await client.get('/api/match')).json()
                self.assertNotIn('commentary', score)
                self.assertNotIn('private_source', score)
                self.assertEqual(score['video']['highlights'][0]['seconds'], 2)
                self.assertEqual((await client.get('/private-record.json')).status_code, 404)
                self.assertEqual((await client.get('/api/commentary')).status_code, 401)
                allowed = await client.get('/api/commentary', headers={'Authorization': 'Bearer viewer'})
                self.assertEqual(allowed.json()['events'][0]['text'], 'Ready.')
