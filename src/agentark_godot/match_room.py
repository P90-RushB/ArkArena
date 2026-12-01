"""A two-seat Gomoku room backed by the trusted Godot runtime."""

import asyncio
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from .commentary import IntentEvent, instructions, normalize_intent, recent_intents
from .errors import ActionRejected
from .own_history import OwnEventArchiver
from .workspace import FileWorkspace, WorkspaceScope


Seat = Literal['black', 'white']
SEATS = ('black', 'white')
LOG = logging.getLogger(__name__)


class PublicMove(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True)
    turn_id: int = Field(ge=0, lt=225)
    seat: Seat
    x: int = Field(ge=0, le=14)
    y: int = Field(ge=0, le=14)


class PublicMatch(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True)
    schema_version: Literal['arkarena.gomoku/1'] = 'arkarena.gomoku/1'
    size: Literal[15] = 15
    names: dict[Seat, str] = Field(default_factory=dict)
    models: dict[Seat, str] = Field(default_factory=dict)
    commentary_visibility: Literal['off', 'spectators', 'everyone'] = 'off'
    commentary: tuple[IntentEvent, ...] = ()
    status: Literal['waiting', 'playing', 'finished', 'interrupted'] = 'waiting'
    ready: tuple[Seat, ...] = ()
    turn: Seat | None = None
    winner: Seat | None = None
    reason: str | None = None
    moves: tuple[PublicMove, ...] = ()


class Observation(BaseModel):
    seat: Seat
    status: Literal['waiting', 'playing', 'finished', 'interrupted']
    ready: tuple[Seat, ...]
    turn_id: int
    turn: Seat | None
    your_turn: bool
    board: list[list[int]]
    size: int
    last_move: PublicMove | None
    winner: Seat | None
    reason: str | None
    commentary_visibility: Literal['off', 'spectators', 'everyone'] = 'off'
    commentary_prompt: str = ''
    peer_intents: list[IntentEvent] = Field(default_factory=list)


class MoveReceipt(BaseModel):
    settled: Literal[True] = True
    move: PublicMove


class MatchError(Exception):
    pass


class MatchRoom:
    def __init__(self, arena, record: Path, names=None, *, models=None, commentary='off',
                 viewer_display='character', viewer_locale=None):
        if viewer_locale is not None and viewer_locale not in ('en', 'zh-CN'):
            raise ValueError('Unsupported viewer locale')
        self.arena = arena
        self.record = record
        self.public = PublicMatch(names=names or {}, models=models or {}, commentary_visibility=commentary)
        self.board = [[0] * self.public.size for _ in range(self.public.size)]
        self.turn_id = 0
        self.changed = asyncio.Condition()
        self.in_flight = set()
        self.archive_root = None
        self.archiver = None
        self.viewer_display = viewer_display
        self.viewer_locale = viewer_locale

    async def close(self):
        await asyncio.gather(*self.in_flight, return_exceptions=True)
        if self.archive_root is not None:
            self.archive_root.cleanup()

    def _prepare_archive(self):
        self.archive_root = TemporaryDirectory(prefix='arkarena-match-history-')
        workspace = Path(self.archive_root.name) / 'workspace'
        self.archiver = OwnEventArchiver(
            self.arena, episode=self.arena.episode,
            workspaces={seat: FileWorkspace(workspace, run_id='match', agent_id=seat) for seat in SEATS},
            scopes={seat: WorkspaceScope('match', 'game', seat) for seat in SEATS},
        )

    def create_record(self):
        self.record.parent.mkdir(parents=True, exist_ok=True)
        with self.record.open('x', encoding='utf-8') as file:
            self._write(file, self.public)

    @staticmethod
    def _write(file, public):
        file.write(public.model_dump_json() + '\n')
        file.flush()
        os.fsync(file.fileno())

    def _publish(self, **changes):
        public = self.public.model_copy(update=changes)
        with NamedTemporaryFile(dir=self.record.parent, prefix='.match-', suffix='.tmp',
                                mode='w', encoding='utf-8', delete=False) as file:
            temporary = Path(file.name)
            try:
                self._write(file, public)
                file.close()
                os.replace(temporary, self.record)
            finally:
                file.close()
                temporary.unlink(missing_ok=True)
        self.public = public
        self.changed.notify_all()

    def _interrupt(self, reason):
        try:
            self._publish(status='interrupted', turn=None, reason=reason)
        except OSError:
            self.public = self.public.model_copy(update={
                'status': 'interrupted', 'turn': None, 'reason': 'record_unavailable',
            })
            self.changed.notify_all()

    async def run_to_completion(self, operation):
        """Finish a started mutation even if its caller loses the HTTP connection."""
        task = asyncio.create_task(operation)
        self.in_flight.add(task)

        def finish(completed):
            self.in_flight.discard(completed)
            if not completed.cancelled():
                completed.exception()

        task.add_done_callback(finish)
        return await asyncio.shield(task)

    async def join(self, seat: Seat):
        async with self.changed:
            ready = tuple(role for role in SEATS if role == seat or role in self.public.ready)
            if self.public.status == 'waiting' and ready != self.public.ready:
                try:
                    if ready == SEATS:
                        config = {'viewer_display': self.viewer_display, 'barrier_timeout': 180}
                        if self.viewer_locale is not None:
                            config['locale'] = self.viewer_locale
                        await self.arena.reset(config=config)
                        observation = await self.arena.agent('black').observe(purpose='passive')
                        state = observation['observation']['state']
                        if (observation['tick'] != 0 or state['size'] != self.public.size
                                or state['turn'] != 'black' or state['board'] != self.board):
                            raise MatchError('unexpected_initial_board')
                        self._prepare_archive()
                        self.turn_id = observation['tick']
                        self._publish(ready=ready, status='playing', turn='black')
                    else:
                        self._publish(ready=ready)
                except Exception:
                    LOG.exception('Could not start the Gomoku room')
                    self._interrupt('could_not_start')
                    raise MatchError('could_not_start') from None
            return self._observation(seat)

    def _observation(self, seat):
        public = self.public
        return Observation(seat=seat, status=public.status, ready=public.ready,
                           turn_id=self.turn_id, turn=public.turn, your_turn=public.turn == seat,
                           board=self.board, size=public.size, last_move=public.moves[-1] if public.moves else None,
                           winner=public.winner, reason=public.reason,
                           commentary_visibility=public.commentary_visibility,
                           commentary_prompt=instructions(public.commentary_visibility, mcp=True),
                           peer_intents=recent_intents(public.commentary, seat, public.commentary_visibility))

    async def observe(self, seat: Seat, wait_seconds: int = 0):
        async with self.changed:
            if wait_seconds:
                def ready():
                    return self.public.turn == seat or self.public.status in ('finished', 'interrupted')

                try:
                    async with asyncio.timeout(wait_seconds):
                        await self.changed.wait_for(ready)
                except TimeoutError:
                    pass
            return self._observation(seat)

    async def submit(self, seat: Seat, turn_id: int, x: int, y: int, intent: str | None = None):
        async with self.changed:
            if not (0 <= x < self.public.size and 0 <= y < self.public.size):
                raise MatchError('invalid_coordinate')
            if not 0 <= turn_id < self.public.size ** 2:
                raise MatchError('stale_turn')
            move = PublicMove(turn_id=turn_id, seat=seat, x=x, y=y)
            if 0 <= turn_id < len(self.public.moves) and self.public.moves[turn_id] == move:
                return MoveReceipt(move=move)
            if self.public.status != 'playing':
                raise MatchError('match_' + self.public.status)
            if turn_id != self.turn_id:
                raise MatchError('stale_turn')
            if seat != self.public.turn:
                raise MatchError('not_your_turn')
            if self.board[y][x] != 0:
                raise MatchError('occupied')
            # Keep the live delivery buffer below its backpressure watermark.
            # The existing archiver commits through the normal locked workspace
            # before acknowledging any runtime history. These facts stay private.
            if turn_id % 32 == 0:
                try:
                    await self.archiver.flush()
                except Exception:
                    LOG.exception('Could not archive private Gomoku runtime events')
                    self._interrupt('archive_unavailable')
                    raise MatchError('archive_unavailable') from None
            view = self.arena.agent(seat)
            try:
                observation = await view.observe(purpose='eligible_decision')
                if observation['tick'] != turn_id:
                    raise RuntimeError('Unexpected runtime turn')
                try:
                    await view.acknowledge(observation)
                    text = normalize_intent(intent) if self.public.commentary_visibility != 'off' else None
                    past = self.public.commentary
                    if text and (not past or past[-1].turn != turn_id):
                        event = IntentEvent(len(past) + 1, 1, turn_id, seat, text)
                        self._publish(commentary=(*past, event))
                    await view.act(observation, {'mode': 'func', 'name': 'place', 'arguments': {'x': x, 'y': y}})
                except ActionRejected as error:
                    raise MatchError(error.code) from None
                settled = await self.arena.wait_for_boundary(turn_id, episode=observation['episode'])
                frame = await view.observe(purpose='passive')
                state = frame['observation']['state']
                if settled['tick'] != turn_id + 1 or state['ply'] != turn_id + 1 or state['board'][y][x] != (1 if seat == 'black' else -1):
                    raise RuntimeError('Runtime did not confirm the submitted move')
                status, turn, winner, reason = self._outcome(settled, state)
                self._publish(moves=(*self.public.moves, move), status=status, turn=turn,
                              winner=winner, reason=reason)
                self.board = state['board']
                self.turn_id = settled['tick']
            except MatchError:
                raise
            except Exception:
                LOG.exception('Could not confirm the Gomoku move')
                self._interrupt('move_outcome_uncertain')
                raise MatchError('move_outcome_uncertain') from None
            return MoveReceipt(move=move)

    @staticmethod
    def _outcome(status, state):
        if status['terminated'] and state['terminal']:
            return 'finished', None, state['winner'] or None, state['reason']
        if status['truncated']:
            return 'interrupted', None, None, status.get('reason') or 'runtime_stopped'
        return 'playing', state['turn'], None, None

    async def watch(self):
        while True:
            await asyncio.sleep(1)
            async with self.changed:
                if self.public.status != 'playing':
                    continue
                try:
                    status = await self.arena.status()
                    if status['truncated'] or status['terminated']:
                        self._interrupt(status.get('reason') or 'runtime_stopped')
                except Exception:
                    self._interrupt('runtime_unavailable')
