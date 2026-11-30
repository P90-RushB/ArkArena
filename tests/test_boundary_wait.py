import asyncio
import unittest
from unittest.mock import AsyncMock
from agentark_godot import Arena
from agentark_godot.errors import RuntimeFailure

class BoundaryWaitTests(unittest.IsolatedAsyncioTestCase):
    def arena(self, values):
        arena=Arena();arena.episode='ep';arena.status=AsyncMock(side_effect=values)
        return arena
    async def test_waits_for_commit_not_admission(self):
        a=self.arena([{'episode':'ep','tick':1},{'episode':'ep','tick':2}])
        self.assertEqual((await a.wait_for_boundary(1))['tick'],2)
    async def test_terminal_reset_timeout_and_invalid(self):
        a=self.arena([{'episode':'ep','tick':1,'truncated':True}])
        self.assertTrue((await a.wait_for_boundary(1))['truncated'])
        a=self.arena([{'episode':'new','tick':2}])
        with self.assertRaises(RuntimeFailure):await a.wait_for_boundary(1)
        a=self.arena([]);a.status=AsyncMock(return_value={'episode':'ep','tick':1})
        with self.assertRaises(TimeoutError):await a.wait_for_boundary(1,timeout=.02)
        for options in ({'after_tick':True},{'after_tick':0,'timeout':0},{'after_tick':0,'poll_interval':float('nan')}):
            with self.assertRaises(ValueError):await a.wait_for_boundary(**options)
    async def test_cancellation_does_not_mutate_or_retry(self):
        a=self.arena([]);a.status=AsyncMock(return_value={'episode':'ep','tick':0})
        t=asyncio.create_task(a.wait_for_boundary(0));await asyncio.sleep(.01);t.cancel()
        with self.assertRaises(asyncio.CancelledError):await t
