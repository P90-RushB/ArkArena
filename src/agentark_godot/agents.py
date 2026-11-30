"""Public harness choices over the same private input/tool/evaluator boundary.

SimpleAgent is the existing generic context harness with a shared-budget summary
adapter. CodexAgent adds the CLI native tool/context loop in a role-private workspace.
All game execution remains exclusively owned by the evaluator.
"""
from __future__ import annotations
from dataclasses import replace

from .generic_harness.harness import GenericHarness
from .generic_harness.context_policy import Capacity, ContextPolicy, SummaryResult, DEFAULT_SUMMARY_PROMPT, DEFAULT_MERGE_PROMPT
from .providers import ProviderError
from .provider_adapters import CodexCLIModel


class _ModelSummary:
    def __init__(self, model):
        self.model = model
        self.budget = model.budget

    async def __call__(self, messages, *, stage, archive, guard, expected_body=None):
        prepared = self.model.prepare_request(messages, [])
        if expected_body is not None and prepared.serialized_body != expected_body:
            raise ProviderError('summary_body_changed')
        guard()
        before = self.budget.attempts
        result = await self.model.complete_prepared(prepared,
            archive_callback=lambda value: archive('summary-original', value))
        guard()
        action = result.get('action')
        if not isinstance(action, dict) or set(action) != {'summary'} or not isinstance(action['summary'], str):
            raise ProviderError('invalid_summary')
        # ContextPolicy validates the receipt and shared budget. Concurrent calls
        # on another lane may interleave; choose this agent's completed receipt.
        candidates = [r for r in self.budget.receipts[before:]
                      if r['agent'] == self.model.agent and r['status'] == 'completed']
        if len(candidates) != 1:
            raise ProviderError('ambiguous_summary_receipt')
        return SummaryResult(action['summary'], candidates[0]['request'], self.budget)


class SimpleAgent(GenericHarness):
    """Provider-independent bounded context, private notes/files, structured tools.

    Summaries are explicit additional model calls charged to the same budget.
    They are fallible notes; role-owned originals remain in durable workspaces.
    No transcript truncation is silently substituted for failed compaction.
    """
    def __init__(self, model, *, context_capacity=None, summary_capacity=None, max_summary_calls=16,
                 max_summary_chars=8192, request_guard=None, **kwargs):
        if context_capacity is not None and not isinstance(context_capacity, Capacity):
            raise ValueError('context_capacity must be Capacity')
        if summary_capacity is not None and not isinstance(summary_capacity, Capacity):
            raise ValueError('summary_capacity must be Capacity')
        reserve = model.budget.max_output_tokens_per_call
        context_capacity = context_capacity or Capacity(output_reserve_tokens=reserve)
        summary_capacity = summary_capacity or Capacity(max_text_utf8_bytes=64 * 1024, output_reserve_tokens=reserve)
        if min(context_capacity.output_reserve_tokens, summary_capacity.output_reserve_tokens) < reserve:
            raise ValueError('Context and summary reserves must cover provider output cap')
        # Legacy chars setting becomes a conservative UTF-8 text-byte bound for
        # the whole prepared request, including tools and protected current input.
        history_limit = kwargs.get('max_history_chars', 24000)
        if type(history_limit) is not int or not 1 <= history_limit <= 1000000:
            raise ValueError('max_history_chars must be 1..1000000')
        context_capacity = replace(context_capacity,
            max_text_utf8_bytes=min(context_capacity.max_text_utf8_bytes, history_limit))
        summary_instruction = ' Return exactly JSON {"action":{"summary":"your summary"}}; no tools or game action.'
        policy = ContextPolicy(capacity=context_capacity, summary_capacity=summary_capacity, summarizer=_ModelSummary(model),
            summary_prompt=DEFAULT_SUMMARY_PROMPT.replace('Return only a plain-text model note.', '') + summary_instruction,
            merge_prompt=DEFAULT_MERGE_PROMPT.replace('Return plain text only.', '') + summary_instruction,
            max_summary_calls=max_summary_calls, max_summary_chars=max_summary_chars)
        super().__init__(model, context_policy=policy,
            request_guard=request_guard or (lambda: None), **kwargs)


class _NativeSessionPolicy(ContextPolicy):
    """Codex owns accumulated native context; only new delta is admitted here."""
    async def _prepare(self, messages, *, protected_start, tools, model, archive,
                       archive_request, guard, request_suffix=(), summary_calls_used=0):
        guard()
        body = self.body(model, messages + list(request_suffix), tools)
        self.validate_actual_body(body)
        self.last_audit = {'triggered': False, 'summary_calls': 0,
                           'native_session': True, 'delta': self.capacity.measure(body)}
        return messages, protected_start


class CodexAgent(SimpleAgent):
    """Native Codex tool/context loop plus role-private bounded host tools.

    Native shell/file tools operate in a fresh per-harness working directory, which
    persists within that harness, until model.close(). New attempts cannot inherit
    native files unless the evaluator explicitly reuses the harness. Only projected input is materialized. Codex
    manages its native tool/context loop across turns through session resume.
    GenericHarness owns append-only host conversation and game actions. Explicit
    per_turn mode instead uses full projected messages and outer summaries.
    This is a trusted cooperative profile, NOT hostile/source-blind isolation.
    """
    def __init__(self, model, **kwargs):
        if not isinstance(model, CodexCLIModel) or not model.native_tools:
            raise ValueError('CodexAgent requires CodexCLIModel(native_tools=True)')
        if model.thread_mode == 'per_agent' and set(kwargs) & {'summary_capacity', 'max_summary_calls', 'max_summary_chars'}:
            raise ValueError('Persistent Codex manages its own cumulative context')
        super().__init__(model, **kwargs)
        if model.thread_mode == 'per_agent':
            old = self.context_policy
            self.context_policy = _NativeSessionPolicy(capacity=old.capacity,
                summary_capacity=old.summary_capacity, summarizer=old.summarizer)

    async def act(self, item):
        token = self.model.native_scope.set(self)
        try:
            return await super().act(item)
        finally:
            self.model.native_scope.reset(token)
