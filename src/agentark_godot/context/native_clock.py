# SPDX-License-Identifier: Apache-2.0
"""Immutable named operator clocks; none changes task or game authority.

The durable run binding selects once. Old strict records omit this extension;
only explicitly versioned functional records serialize the non-strict choices.
The reserved GAME clock is numerically equal to, but never aliases, NO-GAME.
"""
from __future__ import annotations

from dataclasses import dataclass
import math

STRICT_CLOCK_NAME = 'strict_90_120_v1'
FUNCTIONAL_CLOCK_NAME = 'no_game_functional_180_600_v1'
GAME_CLOCK_NAME = 'game_functional_180_600_v1'
CLOCK_SCHEMA = 'agentark.native_operator_clock/1'


@dataclass(frozen=True, slots=True)
class NativeClockPolicy:
    name: str

    def __post_init__(self):
        if type(self.name) is not str or self.name not in (
                STRICT_CLOCK_NAME, FUNCTIONAL_CLOCK_NAME, GAME_CLOCK_NAME):
            raise ValueError('unknown native operator clock policy')

    @property
    def is_strict(self):
        self.__post_init__()
        return self.name == STRICT_CLOCK_NAME

    @property
    def completion_limit(self):
        return 90.0 if self.is_strict else 180.0

    @property
    def decision_limit(self):
        return 120.0 if self.is_strict else 600.0

    def record(self):
        return {'schema': CLOCK_SCHEMA, 'name': self.name,
                'completion_seconds': self.completion_limit,
                'decision_seconds': self.decision_limit}


STRICT_CLOCK = NativeClockPolicy(STRICT_CLOCK_NAME)
FUNCTIONAL_CLOCK = NativeClockPolicy(FUNCTIONAL_CLOCK_NAME)
GAME_CLOCK = NativeClockPolicy(GAME_CLOCK_NAME)


def resolve_clock_policy(value=STRICT_CLOCK):
    """Resolve only an exact immutable policy or its explicit owned name."""
    if type(value) is NativeClockPolicy:
        value.__post_init__()
        return value
    if type(value) is str:
        if value == STRICT_CLOCK_NAME:
            return STRICT_CLOCK
        if value == FUNCTIONAL_CLOCK_NAME:
            return FUNCTIONAL_CLOCK
        if value == GAME_CLOCK_NAME:
            return GAME_CLOCK
    raise ValueError('unknown native operator clock policy')


def clock_policy_from_record(value):
    """Exact fixed schema; no inferred policy from durations or extra fields."""
    if type(value) is not dict or set(value) != {
            'schema', 'name', 'completion_seconds', 'decision_seconds'}:
        raise ValueError('invalid native operator clock record')
    policy = resolve_clock_policy(value['name'])
    expected = policy.record()
    if any(type(value[key]) is not type(item) or value[key] != item
           for key, item in expected.items()):
        raise ValueError('invalid native operator clock record')
    return policy


def validated_timeout(value, *, ceiling, clip_to_ceiling=False):
    """Validate before arithmetic/coercion; requested durations use exact caps.

    Historical elapsed-clock audit tolerances remain at their existing call sites.
    An operation observed at its absolute deadline remains expired.
    """
    if (type(value) not in (int, float) or type(ceiling) not in (int, float)
            or type(clip_to_ceiling) is not bool):
        raise ValueError('invalid native operator timeout')
    try:
        finite = math.isfinite(value) and math.isfinite(ceiling)
    except OverflowError:
        raise ValueError('invalid native operator timeout') from None
    if not finite or value <= 0 or ceiling <= 0 or value > ceiling and not clip_to_ceiling:
        raise ValueError('invalid native operator timeout')
    return min(value, ceiling) if clip_to_ceiling else value
