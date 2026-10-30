"""Compatibility imports for callers of the original core module.

Implementation lives in policy, quality, profiling and explanation so each
responsibility can be used independently without changing the public API.
"""
from .policy import FIELDS, POLICY_VERSION, RULES, money
from .quality import evaluate
from .profiling import profile
from .explanation import explain

__all__ = ["FIELDS", "POLICY_VERSION", "RULES", "money", "evaluate", "profile", "explain"]
