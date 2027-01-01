from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from pydantic import BaseModel

from nexus._internal.core.runtime.context_store_types import ContextId
from nexus._internal.utils.exceptions import NexusException


@dataclass(frozen=True)
class CommunicatorProcessedCallback[Output: BaseModel]:
    """
    Callback used by runtimes that can emit successfully processed payloads.

    Called when a pending request completed successfully and produced a validated response payload.
    Receives the request context id and the validated model instance that should be
    emitted on the communicator `processed` output. When the request's stored input is unavailable,
    the payload is discarded and an error is emitted on the `error` output instead.
    """

    emit_processed: Callable[[ContextId, Output], None]


@dataclass(frozen=True)
class CommunicatorErrorCallback:
    """
    Callback used by runtimes to report failures for pending requests.

    Called when a pending request cannot be completed successfully (send failure, timeout,
    invalid callback body, remote execution error, etc.). Receives the request context id
    and a `NexusException` that should be emitted on the communicator `processed` output
    as an error, or on the `error` output when the request's stored input is unavailable.
    """

    emit_executor_error: Callable[[ContextId, NexusException], None]


@dataclass(frozen=True)
class CommunicatorCallbackCheck[Output: BaseModel]:
    """
    Check run on a callback's validated output before the callback completes its pending request.

    Receives the request context id and the validated output. Raises `CallbackRejectedException` to reject the
    callback; the request then keeps waiting for a valid callback until it times out.
    """

    check: Callable[[ContextId, Output], None]
