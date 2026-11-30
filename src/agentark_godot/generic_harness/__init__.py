"""Opt-in task-independent capacity and durable-history harness.

Importing this package neither launches a model nor changes the legacy harness.
"""
from ..harness import AgentInput, project_input
from .context_policy import Capacity, CapacityError, ContextPolicy, SummaryResult
from .harness import GenericHarness
from .factory import make_harness
from .native_summary_adapter import NativeSummaryAdapter

__all__ = ["AgentInput", "project_input", "Capacity", "CapacityError", "ContextPolicy",
           "SummaryResult", "GenericHarness", "make_harness", "NativeSummaryAdapter"]
