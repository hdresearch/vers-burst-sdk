"""Zero-dependency Python SDK for Vers Burst sub-millisecond KVM microVM sandboxes."""
from __future__ import annotations

from .client import (
    DEFAULT_BASE_URL,
    BranchResult,
    Burst,
    BurstError,
    ExecResult,
    ServiceSummary,
    SessionStatus,
    StopServiceResult,
    UndoResult,
    VersShell,
    VersShellError,
)

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "DEFAULT_BASE_URL",
    "BranchResult",
    "Burst",
    "BurstError",
    "ExecResult",
    "ServiceSummary",
    "SessionStatus",
    "StopServiceResult",
    "UndoResult",
    "VersShell",
    "VersShellError",
]
