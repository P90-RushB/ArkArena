# SPDX-License-Identifier: Apache-2.0
"""Opt-in pure context planning; deliberately not wired into the legacy harness.

Plans are not durable memory, admitted calls, delivery evidence, or authority.
Actual execution, encoding, receipts, privacy, lifecycle, and activation require
the separately reviewed later implementation gates.
"""
from .types import (
    CapacityError, ContextError, ContextInput, CurrentInput, EventIdentity,
    HistoryState, ImagePart, Message, PinnedContract, Scope, SelectedSource,
    SelectionManifest, SourceEvent, TextPart, ToolCall, ToolSpec,
)
from .history import ResourceLimits, append_delta, import_history
from .budget import (
    BudgetLimits, Capabilities, Estimator, Measurements, RequestEnvelope,
    SummaryBounds, measure, measure_summary_bound,
)
from .planning import (
    CompactionPlan, ContextPolicy, RawFit, SourceAtom, SourceLeaf, SourceRef,
    SummaryCapacity, atomize, pack_atoms, plan_context, slice_text, validate_coverage,
)

__all__ = [
    "CapacityError", "ContextError", "ContextInput", "CurrentInput", "EventIdentity",
    "HistoryState", "ImagePart", "Message", "PinnedContract", "Scope", "SelectedSource",
    "SelectionManifest", "SourceEvent", "TextPart", "ToolCall", "ToolSpec", "ResourceLimits",
    "append_delta", "import_history", "BudgetLimits", "Capabilities", "Estimator", "Measurements",
    "RequestEnvelope", "SummaryBounds", "measure", "measure_summary_bound", "CompactionPlan",
    "ContextPolicy", "RawFit", "SourceAtom", "SourceLeaf", "SourceRef", "SummaryCapacity",
    "atomize", "pack_atoms", "plan_context", "slice_text", "validate_coverage",
]
