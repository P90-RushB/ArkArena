"""Native bridge *interface* integration; no launch, socket, or default transport.

The old r15e worker protocol still prescribes 1500/4000 characters. It is not a
qualified generic transport. This adapter is offline-contract-tested only.
"""
import asyncio
from types import SimpleNamespace
from .context_policy import CapacityError, SummaryResult, sha


def plain(value):
    if isinstance(value, SimpleNamespace):
        return {k: plain(v) for k, v in vars(value).items() if k != 'model_fields_set'}
    if isinstance(value, list): return [plain(x) for x in value]
    if isinstance(value, dict): return {k: plain(v) for k, v in value.items()}
    return value


class NativeSummaryAdapter:
    def __init__(self, *, model, bridge, remaining_seconds, max_summary_chars,
                 transport_summary_chars):
        if bridge.compactor is not None or bridge.budget is not model.budget:
            raise ValueError('Old compactor must be disabled and exact shared budget retained')
        if not model.budget.stop_on_uncertain:
            raise ValueError('Uncertain request must block future admission')
        if not callable(remaining_seconds):
            raise ValueError('Original owner remaining-clock callback required')
        if any(type(v) is not int or v < 1 for v in (max_summary_chars, transport_summary_chars)) or max_summary_chars > transport_summary_chars:
            raise ValueError('Summary output exceeds declared transport capability')
        self.model, self.bridge, self.budget = model, bridge, model.budget
        self.remaining_seconds = remaining_seconds
        self.max_summary_chars = max_summary_chars
        self.held = False

    async def __call__(self, messages, *, stage, archive, guard, expected_body=None):
        if type(stage) is not str or stage not in ('leaf', 'merge'):
            raise ValueError('Summary stage must be leaf or merge; no admission')
        if self.held:
            raise RuntimeError('summary_adapter_held_after_failure')
        if self.bridge.budget is not self.budget or self.model.budget is not self.budget or self.bridge.compactor is not None:
            raise RuntimeError('Original bridge/model shared budget binding changed')
        guard()
        prepared = self.model.prepare_request(messages, [])
        body = prepared.serialized_body
        if expected_body is not None and body != expected_body:
            raise CapacityError('Summary body differs from measured archived request; no admission')
        left = self.remaining_seconds()
        if type(left) not in (int, float) or not 0 < left <= self.model.timeout:
            raise ValueError('Original deadline remaining bound invalid')
        number = await self.model.budget.reserve(agent=self.model.agent)
        try:
            guard()
            left = self.remaining_seconds()
            if type(left) not in (int, float) or not 0 < left <= self.model.timeout:
                raise ValueError('Original deadline expired during admission')
            returned = await self.bridge._native_request(body, purpose='summary', timeout=left,
                audit={'profile': 'generic-capacity-v1', 'stage': stage, 'request_sha256': sha(body),
                       'budget_request_number': number})
            value = plain(returned)
            archive('summary-original', value)
            guard()
            if asyncio.current_task().cancelling():
                raise asyncio.CancelledError
            choices = value.get('choices', []) if isinstance(value, dict) else []
            if len(choices) != 1 or choices[0].get('finish_reason') != 'stop':
                raise CapacityError('One complete summary required')
            msg = choices[0].get('message', {})
            text = msg.get('content')
            if msg.get('tool_calls') or msg.get('refusal') or not isinstance(text, str) or not text.strip() or len(text) > self.max_summary_chars:
                raise CapacityError('Invalid summary; no truncation/retry')
            # Preserve real usage/unknown handling. Action is separately charged
            # by BudgetedChatModel, summary exactly once here, on the same object.
            await self.model.budget.settle(number, status='completed', usage=value.get('usage'))
            if self.model.budget.uncertain:
                raise RuntimeError('Shared budget uncertain after summary; context commit forbidden')
            return SummaryResult(text, number, self.budget)
        except BaseException as exc:
            self.held = True
            receipt = self.model.budget.receipts[number - 1]
            if receipt['status'] == 'in_flight':
                await self.model.budget.settle(number,
                    status='cancelled' if isinstance(exc, asyncio.CancelledError) else 'failed',
                    uncertain=True, code='generic_summary_failure')
            raise
