# pyright: basic

import datetime
from dataclasses import dataclass, field

import pytest
from pydantic import BaseModel

from nexus._internal.actors.executor_communicator.callback_http_server_runtime import CallbackHttpServerRuntime
from nexus._internal.actors.executor_communicator.runtime_callbacks import (
    CommunicatorCallbackCheck,
    CommunicatorErrorCallback,
    CommunicatorProcessedCallback,
)
from nexus.v1 import (
    AsyncHttpNeuronResponseEnvelope,
    CallbackRejectedException,
    ContextId,
    InMemoryPendingAsyncHttpRequestStore,
    NexusException,
    PendingAsyncHttpRequest,
    RemoteExecutionException,
    RequestId,
)

REQUEST_ID = RequestId("request-1")
CTX_ID = ContextId("ctx-1")


class Output(BaseModel):
    text: str


@dataclass
class Harness:
    store: InMemoryPendingAsyncHttpRequestStore = field(default_factory=InMemoryPendingAsyncHttpRequestStore)
    processed: list[tuple[ContextId, Output]] = field(default_factory=list)
    errors: list[tuple[ContextId, NexusException]] = field(default_factory=list)
    checked: list[tuple[ContextId, Output]] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.store.put(
            PendingAsyncHttpRequest(
                request_id=REQUEST_ID,
                ctx_id=CTX_ID,
                expires_at=datetime.datetime.now(tz=datetime.UTC) + datetime.timedelta(minutes=1),
            )
        )

    def post(self, body: str | bytes, *, with_check: bool = False) -> tuple[int, str]:
        return CallbackHttpServerRuntime._process_callback(
            body=body.encode() if isinstance(body, str) else body,
            communicator_id="communicator",
            output_model=Output,
            pending_request_store=self.store,
            processed_callback=CommunicatorProcessedCallback(
                emit_processed=lambda ctx_id, output: self.processed.append((ctx_id, output))
            ),
            error_callback=CommunicatorErrorCallback(
                emit_executor_error=lambda ctx_id, error: self.errors.append((ctx_id, error))
            ),
            callback_check=CommunicatorCallbackCheck(check=self._check) if with_check else None,
        )

    def _check(self, ctx_id: ContextId, output: Output) -> None:
        self.checked.append((ctx_id, output))
        if output.text == "boom":
            raise RuntimeError("check crashed")
        if output.text != "signed":
            raise CallbackRejectedException(f"bad signature on {output.text!r}")

    @property
    def pending(self) -> bool:
        return self.store.get(REQUEST_ID) is not None


def _envelope(**fields: object) -> str:
    return AsyncHttpNeuronResponseEnvelope.model_validate({"request_id": REQUEST_ID, **fields}).model_dump_json()


@pytest.mark.parametrize(
    ("body", "with_check", "expected_status"),
    [
        pytest.param(_envelope(), False, 400, id="no-output-no-error"),
        pytest.param(_envelope(output={"unexpected": 1}), False, 400, id="output-fails-schema"),
        pytest.param(_envelope(output={"unexpected": 1}), True, 400, id="output-fails-schema-before-check"),
        pytest.param(_envelope(output={"text": "forged"}), True, 403, id="rejected-by-check"),
        pytest.param(_envelope(error="failed"), True, 403, id="error-cannot-be-verified"),
    ],
)
def test_failing_callback_keeps_request_pending(body: str, with_check: bool, expected_status: int) -> None:
    harness = Harness()

    status, _ = harness.post(body, with_check=with_check)

    assert status == expected_status
    assert harness.pending
    assert harness.processed == []
    assert harness.errors == []


def test_schema_failure_does_not_reach_the_check() -> None:
    harness = Harness()

    harness.post(_envelope(output={"unexpected": 1}), with_check=True)

    assert harness.checked == []


def test_rejection_reason_is_returned_to_the_caller() -> None:
    harness = Harness()

    _, body = harness.post(_envelope(output={"text": "forged"}), with_check=True)

    assert body == "Callback rejected: bad signature on 'forged'\n"


def test_crashing_check_propagates_and_keeps_request_pending() -> None:
    harness = Harness()

    with pytest.raises(RuntimeError, match="check crashed"):
        harness.post(_envelope(output={"text": "boom"}), with_check=True)

    assert harness.pending


def test_valid_callback_after_failing_ones_completes_request() -> None:
    harness = Harness()
    harness.post(_envelope(output={"unexpected": 1}), with_check=True)
    harness.post(_envelope(output={"text": "forged"}), with_check=True)

    status, _ = harness.post(_envelope(output={"text": "signed"}), with_check=True)

    assert status == 202
    assert not harness.pending
    assert harness.processed == [(CTX_ID, Output(text="signed"))]
    assert harness.checked == [(CTX_ID, Output(text="forged")), (CTX_ID, Output(text="signed"))]
    assert harness.errors == []


def test_valid_callback_without_check_completes_request() -> None:
    harness = Harness()

    status, _ = harness.post(_envelope(output={"text": "anything"}))

    assert status == 202
    assert not harness.pending
    assert harness.processed == [(CTX_ID, Output(text="anything"))]


def test_error_callback_without_check_completes_request_with_remote_error() -> None:
    harness = Harness()

    status, _ = harness.post(_envelope(error="failed"))

    assert status == 202
    assert not harness.pending
    assert len(harness.errors) == 1
    ctx_id, error = harness.errors[0]
    assert ctx_id == CTX_ID
    assert isinstance(error, RemoteExecutionException)


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(b"not json", id="invalid-json"),
        pytest.param('{"output": {"text": "signed"}}', id="missing-request-id"),
    ],
)
def test_invalid_envelope_is_rejected(body: str | bytes) -> None:
    harness = Harness()

    status, _ = harness.post(body, with_check=True)

    assert status == 400
    assert harness.pending
    assert harness.checked == []


def test_unknown_request_id_is_rejected_before_the_check() -> None:
    harness = Harness()
    body = AsyncHttpNeuronResponseEnvelope(request_id=RequestId("other"), output={"text": "signed"}).model_dump_json()

    status, _ = harness.post(body, with_check=True)

    assert status == 404
    assert harness.checked == []
    assert harness.pending


def test_second_valid_callback_is_unknown() -> None:
    harness = Harness()
    harness.post(_envelope(output={"text": "signed"}), with_check=True)

    status, _ = harness.post(_envelope(output={"text": "signed"}), with_check=True)

    assert status == 404
    assert len(harness.processed) == 1


def test_request_completed_while_checked_is_unknown() -> None:
    harness = Harness()

    def check_while_request_expires(ctx_id: ContextId, output: Output) -> None:
        harness.store.pop(REQUEST_ID)

    status, _ = CallbackHttpServerRuntime._process_callback(
        body=_envelope(output={"text": "signed"}).encode(),
        communicator_id="communicator",
        output_model=Output,
        pending_request_store=harness.store,
        processed_callback=CommunicatorProcessedCallback(
            emit_processed=lambda ctx_id, output: harness.processed.append((ctx_id, output))
        ),
        error_callback=CommunicatorErrorCallback(
            emit_executor_error=lambda ctx_id, error: harness.errors.append((ctx_id, error))
        ),
        callback_check=CommunicatorCallbackCheck(check=check_while_request_expires),
    )

    assert status == 404
    assert harness.processed == []
    assert harness.errors == []
