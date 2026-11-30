"""Small opt-in factory for the existing SDK rollout's AttemptContext contract.

No task IDs, agent names, attempt counts, launcher, or transport selection here.
Calling this factory does not authorize any runtime/model operation.
"""
from .harness import GenericHarness
from ..rollout import AttemptContext


def make_harness(context, *, model, policy, request_guard,
                 max_tool_rounds=4, history_media=None, experience_delivery="eager"):
    if not isinstance(context, AttemptContext):
        raise TypeError('Existing SDK AttemptContext required')
    if getattr(policy.summarizer, 'budget', None) is not model.budget:
        raise ValueError('Action and summary must share the exact request budget')
    return GenericHarness(model, context_policy=policy, request_guard=request_guard,
        max_tool_rounds=max_tool_rounds, workspace=context.workspace,
        workspace_scope=context.scope, allowed_attempt_ids=context.allowed_attempt_ids,
        experience=context.history, notes_namespace=context.notes_namespace,
        history_media=history_media, experience_delivery=experience_delivery)
