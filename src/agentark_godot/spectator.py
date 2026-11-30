"""Read-only HTTP projections for match and evaluation audiences."""

import asyncio
from contextlib import contextmanager, suppress
import json
import os
from pathlib import Path
from secrets import compare_digest, token_urlsafe
import socket

AVATAR_FAMILIES = ('gpt', 'claude', 'gemini', 'deepseek', 'qwen', 'doubao', 'kimi', 'grok')


def new_viewer_token(visibility):
    return token_urlsafe(32) if visibility == 'spectators' else None


def viewer_url(origin, token):
    return origin + '/' + ('#watch=' + token if token else '')


def _avatar_pack(directory):
    root = Path(directory or os.environ.get('ARKARENA_AVATAR_DIR', 'local_save/model-avatars')).resolve()
    images = {}
    for family in AVATAR_FAMILIES:
        image = (root / (family + '.png')).resolve()
        if image.parent == root and image.is_file():
            images[family] = image
    if not images:
        return {}, {}
    manifest = root / 'credits.json'
    credits = json.loads(manifest.read_text(encoding='utf-8-sig')) if manifest.is_file() else {}
    entries = {}
    for family in images:
        credit = credits.get(family, {})
        entries[family] = {
            'artist': credit.get('artist', ''),
            'source': credit.get('source', ''),
            'license': credit.get('license', ''),
        }
    return images, entries


def viewer_routes(snapshot, *, board=True, watch_token=None, avatar_dir=None, video=None):
    from starlette.responses import FileResponse, JSONResponse
    from starlette.routing import Route

    assets = Path(__file__).parent / 'match_static'
    avatars, avatar_credits = _avatar_pack(avatar_dir)
    media_policy = "media-src 'self'; " if video is not None else ''
    headers = {
        'Cache-Control': 'no-store',
        'Referrer-Policy': 'no-referrer',
        'X-Content-Type-Options': 'nosniff',
        'Content-Security-Policy': ("default-src 'none'; script-src 'self'; style-src 'self'; "
                                    f"img-src 'self'; {media_policy}connect-src 'self'; frame-ancestors 'none'"),
    }

    def asset(file_name):
        async def read(request):
            return FileResponse(assets / file_name, headers=headers)
        return read

    async def score_sheet(request):
        state = snapshot()
        state.pop('commentary', None)
        if avatar_credits:
            state['avatars'] = avatar_credits
        return JSONResponse(state, headers=headers)

    async def avatar(request):
        image = avatars.get(request.path_params['family'])
        if image is None:
            return JSONResponse({'error': 'avatar_not_found'}, status_code=404, headers=headers)
        return FileResponse(image, media_type='image/png', headers=headers)

    async def commentary(request):
        state = snapshot()
        if state['commentary_visibility'] == 'off':
            return JSONResponse({'events': []}, headers=headers)
        if state['commentary_visibility'] == 'spectators':
            bearer = request.headers.get('Authorization', '').encode()
            if not watch_token or not compare_digest(bearer, ('Bearer ' + watch_token).encode()):
                return JSONResponse({'error': 'spectator_authorization_required'}, status_code=401, headers=headers)
        return JSONResponse({'events': state.get('commentary', [])}, headers=headers)

    files = ['match.css', 'match_chat.js']
    if board:
        files.append('match.js')
    routes = [Route('/api/match', score_sheet), Route('/api/commentary', commentary),
              Route('/avatars/{family}.png', avatar)]
    page = 'index.html' if board else 'commentary.html'
    if video is not None:
        page = 'video.html'
        files.append('video.js')

        async def replay_video(request):
            return FileResponse(video, media_type='video/mp4', headers=headers)

        routes.append(Route('/replay.mp4', replay_video))
    return [Route('/', asset(page)), *routes,
            *(Route('/' + name, asset(name)) for name in files)]


async def start_evaluation_viewer(feed):
    """Start a local spectator view without replacing the evaluator's signal handlers."""
    import uvicorn
    from starlette.applications import Starlette
    from starlette.middleware.trustedhost import TrustedHostMiddleware

    token = new_viewer_token(feed.visibility)
    app = Starlette(routes=viewer_routes(feed.snapshot, board=False, watch_token=token))
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=['127.0.0.1'])

    class EvaluationViewer(uvicorn.Server):
        @contextmanager
        def capture_signals(self):
            yield

    server = EvaluationViewer(uvicorn.Config(app, access_log=False, log_level='warning', proxy_headers=False))
    listener = socket.socket()
    try:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
        task = asyncio.create_task(server.serve(sockets=[listener]))
        async with asyncio.timeout(10):
            while not server.started:
                if task.done():
                    await task
                    raise RuntimeError('Spectator server did not start')
                await asyncio.sleep(.02)
    except BaseException:
        if 'task' in locals():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        listener.close()
        raise

    async def close():
        server.should_exit = True
        try:
            await task
        finally:
            listener.close()

    return viewer_url('http://127.0.0.1:' + str(port), token), close
