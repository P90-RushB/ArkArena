"""Host a Gomoku MCP match or serve a read-only ArkArena replay."""

import argparse
import asyncio
from contextlib import suppress
from html import escape
from pathlib import Path
from typing import Annotated
from urllib.parse import urlsplit

from .commentary import VISIBILITIES, instructions
from .spectator import new_viewer_token, viewer_routes, viewer_url

def match_app(room, origin, *, watch_token=None, avatar_dir=None, human_seat=None):
    from mcp.server.auth.middleware.auth_context import get_access_token
    from mcp.server.auth.settings import AuthSettings, ClientRegistrationOptions, RevocationOptions
    from mcp.server.fastmcp import FastMCP
    from mcp.server.fastmcp.exceptions import ToolError
    from mcp.server.transport_security import TransportSecuritySettings
    from mcp.types import ToolAnnotations
    from pydantic import Field
    from starlette.requests import Request
    from starlette.responses import HTMLResponse, RedirectResponse

    from .match_auth import SCOPE, SeatAuthorization
    from .match_room import MatchError, MoveReceipt, Observation, SEATS

    seats = SeatAuthorization(origin, tuple(role for role in SEATS if role != human_seat))
    endpoint = urlsplit(origin)
    hostnames = [endpoint.netloc]
    if endpoint.scheme == 'https' and endpoint.port is None:
        hostnames.append(endpoint.netloc + ':443')
    mcp = FastMCP(
        'ArkArena Gomoku',
        instructions=(
            'Call join_match once. Then call get_observation with wait_seconds=15 until your_turn is true, '
            'submit_action with the observed turn_id, and continue until the match finishes or is interrupted. '
            'Rows run top to bottom (y), columns left to right (x), both zero-based. '
            'Board values are 0 empty, 1 black and -1 white. Five or more in a line wins. '
            + instructions(room.public.commentary_visibility, mcp=True)
        ),
        auth_server_provider=seats,
        auth=AuthSettings(issuer_url=origin, resource_server_url=seats.resource, required_scopes=[SCOPE],
                          validate_token_resource=True,
                          client_registration_options=ClientRegistrationOptions(
                              enabled=True, valid_scopes=[SCOPE], default_scopes=[SCOPE],
                          ), revocation_options=RevocationOptions(enabled=True)),
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True, allowed_hosts=hostnames, allowed_origins=[origin],
        ),
        stateless_http=True,
        json_response=True,
    )

    def seat():
        token = get_access_token()
        role = token.subject if token else None
        if role not in seats.direct:
            raise ToolError('seat_authorization_required')
        return role

    async def complete(operation):
        try:
            return await room.run_to_completion(operation)
        except MatchError as error:
            raise ToolError(str(error)) from None

    play_hint = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False)

    @mcp.tool(annotations=play_hint)
    async def join_match() -> Observation:
        """Mark your authorized seat ready. The match starts when both seats are ready."""
        return await complete(room.join(seat()))

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False))
    async def get_observation(wait_seconds: Annotated[int, Field(strict=True, ge=0, le=15)] = 0) -> Observation:
        """Read your current state. Optionally wait briefly for your turn or the result."""
        return await room.observe(seat(), wait_seconds)

    @mcp.tool(annotations=play_hint)
    async def submit_action(
        turn_id: Annotated[int, Field(strict=True, ge=0, le=224)],
        x: Annotated[int, Field(strict=True, ge=0, le=14)],
        y: Annotated[int, Field(strict=True, ge=0, le=14)],
        intent: Annotated[str | None, Field(max_length=160)] = None,
    ) -> MoveReceipt:
        """Place one stone at (x, y) for the observed turn_id. Keep the same arguments when retrying."""
        return await complete(room.submit(seat(), turn_id, x, y, intent))

    @mcp.custom_route('/connect/{key}', methods=['GET', 'POST'])
    async def connect(request: Request):
        headers = {
            'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer',
            'Content-Security-Policy': "default-src 'none'; form-action 'self'; frame-ancestors 'none'",
        }
        key = request.path_params['key']
        pending = seats.request(key)
        if not pending:
            return HTMLResponse('这次连接已过期，请在 App 中重新连接。', 400, headers)
        failed = False
        if request.method == 'POST':
            if request.headers.get('origin') not in (None, origin):
                return HTMLResponse('授权来源无效。', 403, headers)
            if not request.headers.get('content-type', '').startswith('application/x-www-form-urlencoded'):
                return HTMLResponse('授权请求格式无效。', 415, headers)
            async with request.form(max_fields=1, max_part_size=1024) as form:
                invite = form.get('invite', '')
            redirect = seats.redeem(key, invite.strip()) if isinstance(invite, str) else None
            if redirect:
                return RedirectResponse(redirect, 303, headers=headers)
            failed = True
        callback = escape(urlsplit(str(pending[2].redirect_uri)).hostname or '')
        message = '<p role="alert">邀请无效或已使用。</p>' if failed else ''
        return HTMLResponse(
            '<!doctype html><html lang="zh-CN"><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width, initial-scale=1">'
            '<title>ArkArena 参赛授权</title><h1>授权参赛席位</h1>'
            f'<p>授权后将返回 {callback}。请使用房主发给你的席位邀请。</p>{message}'
            '<form method="post"><label>席位邀请 <input type="password" name="invite" '
            'maxlength="128" required autocomplete="off"></label> <button>授权</button></form></html>',
            400 if failed else 200, headers,
        )

    app = mcp.streamable_http_app()
    app.routes.extend(viewer_routes(lambda: room.public.model_dump(mode='json'), watch_token=watch_token,
                                    avatar_dir=avatar_dir))
    return app, seats


def parse_origin(value, port):
    if value is None:
        return f'http://127.0.0.1:{port}'
    parsed = urlsplit(value)
    if (parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password
            or parsed.path not in ('', '/') or parsed.query or parsed.fragment):
        raise ValueError('--public-url must be an HTTPS origin without a path')
    if parsed.port == 443:
        raise ValueError('Omit the default port :443 from --public-url')
    return 'https://' + parsed.netloc.lower()


def read_commentary(saved):
    from dataclasses import asdict
    from pydantic import TypeAdapter
    from .commentary import IntentEvent

    visibility = saved['commentary_visibility']
    if visibility not in VISIBILITIES:
        raise ValueError('Invalid commentary visibility')
    models = TypeAdapter(dict[str, str]).validate_python(saved['models'])
    events = TypeAdapter(list[IntentEvent]).validate_python(saved.get('commentary', []))
    return {'models': models, 'commentary_visibility': visibility,
            'commentary': [asdict(event) for event in events] if visibility != 'off' else []}


def read_video_replay(directory):
    import json
    from pydantic import Field, TypeAdapter
    from typing_extensions import TypedDict

    class Highlight(TypedDict):
        seconds: Annotated[float, Field(ge=0, allow_inf_nan=False)]
        label: Annotated[str, Field(min_length=1, max_length=160)]

    directory = directory.resolve(strict=True)
    metadata, video = directory / 'video-replay.json', directory / 'replay.mp4'
    for file in (metadata, video):
        if file.resolve(strict=True) != file or not file.is_file():
            raise ValueError('Replay requires regular video-replay.json and replay.mp4 files')
    saved = json.loads(metadata.read_bytes())
    if saved.get('schema') != 'arkarena.video_replay/1':
        raise ValueError('Unsupported video replay format')
    snapshot = read_commentary(saved)
    snapshot['names'] = TypeAdapter(dict[str, str]).validate_python(saved.get('names', {}))
    text = TypeAdapter(Annotated[str, Field(min_length=1, max_length=160)])
    snapshot['video'] = {
        'title': text.validate_python(saved['title']),
        'result': text.validate_python(saved['result']),
        'highlights': TypeAdapter(list[Highlight]).validate_python(saved['highlights']),
    }
    return snapshot, video


async def serve(options, origin):
    import uvicorn
    from starlette.applications import Starlette
    from starlette.middleware.trustedhost import TrustedHostMiddleware

    from .match_room import MatchRoom, PublicMatch

    async def run(app):
        app.add_middleware(TrustedHostMiddleware, allowed_hosts=[urlsplit(origin).hostname])
        server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=options.port,
                                               access_log=False, proxy_headers=False))
        await server.serve()

    if options.video_replay:
        snapshot, video = read_video_replay(options.video_replay)
        watch_token = new_viewer_token(snapshot['commentary_visibility'])
        print(f'观看比赛录像 {viewer_url(origin, watch_token)}', flush=True)
        await run(Starlette(routes=viewer_routes(snapshot.copy, board=False, watch_token=watch_token,
                                               avatar_dir=options.avatar_dir, video=video)))
        return

    if options.commentary_replay:
        import json
        snapshot = read_commentary(json.loads(options.commentary_replay.read_bytes()))
        watch_token = new_viewer_token(snapshot['commentary_visibility'])
        print(f'观看发言回放 {viewer_url(origin, watch_token)}', flush=True)
        await run(Starlette(routes=viewer_routes(snapshot.copy, board=False, watch_token=watch_token,
                                               avatar_dir=options.avatar_dir)))
        return

    if options.replay:
        public = PublicMatch.model_validate_json(options.replay.read_bytes())
        if public.status in ('waiting', 'playing'):
            public = public.model_copy(update={'status': 'interrupted', 'turn': None, 'reason': 'match_interrupted'})
        watch_token = new_viewer_token(public.commentary_visibility)
        print(f'观看回放 {viewer_url(origin, watch_token)}', flush=True)
        await run(Starlette(routes=viewer_routes(lambda: public.model_dump(mode='json'), watch_token=watch_token,
                                               avatar_dir=options.avatar_dir)))
        return

    from .client import Arena

    arena = await Arena.launch(project=options.project, executable=options.godot,
                               packaged=options.packaged, transcript_mode='diagnostics')
    try:
        await arena.load_pack(options.task_pack)
        if arena.task_manifest.get('id') != 'gomoku' or tuple(arena.task_manifest.get('agents', ())) != ('black', 'white'):
            raise ValueError('Supply a trusted ArkArena Gomoku task pack')
        models = {seat: model for seat, model in (('black', options.black_model), ('white', options.white_model)) if model}
        room = MatchRoom(arena, options.record, {'black': options.black_name, 'white': options.white_name},
                         models=models, commentary=options.commentary)
        watch_token = new_viewer_token(options.commentary)
        app, seats = match_app(room, origin, watch_token=watch_token, avatar_dir=options.avatar_dir)
        room.create_record()
        print(f'观战 {viewer_url(origin, watch_token)}\nMCP {origin}/mcp', flush=True)
        print('以下凭证只发给对应席位的操作者。', flush=True)
        for invite, seat in seats.invites.items():
            print(f'{seat} OAuth 邀请 {invite}\n{seat} Bearer {seats.direct[seat]}', flush=True)
        watch = asyncio.create_task(room.watch())
        try:
            await run(app)
        finally:
            watch.cancel()
            with suppress(asyncio.CancelledError):
                await watch
            await room.close()
    finally:
        await arena.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--record', type=Path, help='New file for the public score sheet')
    modes.add_argument('--replay', type=Path, help='Open an existing public score sheet')
    modes.add_argument('--commentary-replay', type=Path, help='Open an evaluation commentary record')
    modes.add_argument('--video-replay', type=Path, help='Open a spectator video replay directory')
    parser.add_argument('--task-pack', type=Path)
    parser.add_argument('--godot', default='godot')
    runtime = parser.add_mutually_exclusive_group()
    runtime.add_argument('--project', type=Path)
    runtime.add_argument('--packaged', action='store_true')
    parser.add_argument('--port', default=8765, type=int)
    parser.add_argument('--black-name', default='黑方', help='Public display name of the black player')
    parser.add_argument('--white-name', default='白方', help='Public display name of the white player')
    parser.add_argument('--black-model', help='Exact model name for the black player')
    parser.add_argument('--white-model', help='Exact model name for the white player')
    parser.add_argument('--avatar-dir', type=Path, help='Local model portrait directory')
    parser.add_argument('--commentary', choices=VISIBILITIES, default='off', help='Who can read optional pre-action comments')
    parser.add_argument('--public-url', help='HTTPS origin served by a local reverse proxy')
    options = parser.parse_args(argv)
    if options.record and (not options.task_pack or not (options.project or options.packaged)):
        parser.error('--record requires --task-pack and either --project or --packaged')
    if not 1 <= options.port <= 65535:
        parser.error('--port must be between 1 and 65535')
    if any(not name.strip() or len(name) > 48 for name in (options.black_name, options.white_name)):
        parser.error('Display names must be 1 to 48 characters')
    if any(model is not None and (not model.strip() or len(model) > 160)
           for model in (options.black_model, options.white_model)):
        parser.error('Model names must be 1 to 160 characters')
    try:
        import mcp
    except ImportError:
        parser.error('Install the ArkArena SDK with the match extra: pip install ".[match]"')
    try:
        origin = parse_origin(options.public_url, options.port)
    except ValueError as error:
        parser.error(str(error))
    asyncio.run(serve(options, origin))


if __name__ == '__main__':
    main()
