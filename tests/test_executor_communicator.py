# pyright: basic

import datetime
import queue
import threading
from collections.abc import Callable
from ipaddress import IPv4Address
from typing import cast, override

import httpx
import pytest
from fake_pylon_client import FailingMtlsAsyncPylonClientProvider, FakeAsyncPylonClientProvider
from pydantic import BaseModel
from pylon_client.artanis import Port
from pylon_client.artanis.v1 import AxonInfo, AxonProtocol, Neuron
from transform_test_utils import TransformActorTestSetupFactory
from utils import build_neuron, empty_context_store, wait_until

from nexus._internal.actors.executor_communicator.async_http_neuron_communicator import (
    AsyncHttpNeuronCommunicatorActor,
)
from nexus.v1 import (
    AsyncHttpNeuronCommunicator,
    AsyncHttpNeuronResponseEnvelope,
    AsyncHttpNeuronService,
    CallbackCheck,
    CallbackRejectedException,
    ContextId,
    EmbeddedExecutorCommunicator,
    EmbeddedExecutorFailureException,
    ExecutorFailureException,
    HttpBindEndpoint,
    InMemoryPendingAsyncHttpRequestStore,
    InternalStateCorruptionException,
    MinerMtlsVerificationException,
    PendingAsyncHttpRequest,
    PendingAsyncHttpRequestStore,
    PipeToBus,
    ProcessedInput,
    RemoteExecutionException,
    RemoteRequestFailedException,
    RemoteResponseTimeoutException,
    RequestId,
    Routed,
    UnsupportedAxonProtocolException,
)

DEFAULT_SERVICE_PATH = "/process"
DEFAULT_RESPONSE_PATH = "/response"
DEFAULT_CALLBACK_TIMEOUT = datetime.timedelta(seconds=5)
DEFAULT_SEND_TIMEOUT = datetime.timedelta(seconds=1.0)
DEFAULT_TOTAL_PROCESSING_TIMEOUT = datetime.timedelta(seconds=2.0)


class CommunicatorInput(BaseModel):
    text: str


class CommunicatorOutput(BaseModel):
    text: str


type Communicator = AsyncHttpNeuronCommunicator[CommunicatorInput, CommunicatorOutput]
type Service = AsyncHttpNeuronService[CommunicatorInput, CommunicatorOutput]
type Processor = Callable[[CommunicatorInput], CommunicatorOutput]
type ResponseListener = tuple[HttpBindEndpoint, str]
type ServiceFactory = Callable[..., Service]
type CommunicatorFactory = Callable[..., Communicator]


def build_test_neuron(*, port: Port, protocol: AxonProtocol = AxonProtocol.HTTP) -> Neuron:
    neuron = build_neuron(uid=1, hotkey=f"neuron-{port}", validator_permit=False)
    return neuron.model_copy(
        update={
            "axon_info": AxonInfo(ip=IPv4Address("127.0.0.1"), port=Port(port), protocol=protocol),
        }
    )


def _local_response_listener(
    *,
    next_unused_local_port: Callable[[], Port],
) -> tuple[HttpBindEndpoint, str]:
    port = next_unused_local_port()
    return HttpBindEndpoint(host=IPv4Address("127.0.0.1"), port=port), f"http://127.0.0.1:{int(port)}"


@pytest.fixture
def response_listener(unused_local_port: Callable[[], Port]) -> ResponseListener:
    return _local_response_listener(next_unused_local_port=unused_local_port)


@pytest.fixture
def async_http_neuron_service_factory() -> ServiceFactory:
    def _build(
        *,
        processor: Processor | None = None,
        callback_timeout: datetime.timedelta = DEFAULT_CALLBACK_TIMEOUT,
        path: str = DEFAULT_SERVICE_PATH,
        port: Port | None = None,
    ) -> Service:
        return AsyncHttpNeuronService[CommunicatorInput, CommunicatorOutput](
            path=path,
            port=port or Port(0),
            input_model=CommunicatorInput,
            output_model=CommunicatorOutput,
            processor=processor or (lambda payload: CommunicatorOutput(text=payload.text.upper())),
            callback_timeout=callback_timeout,
        )

    return _build


@pytest.fixture
def communicator_factory(
    response_listener: ResponseListener,
) -> CommunicatorFactory:
    response_bind, callback_base_url = response_listener
    callback_bind_ip = cast(IPv4Address, response_bind.host)

    def _build(
        *,
        communicator_id: str,
        send_timeout: datetime.timedelta = DEFAULT_SEND_TIMEOUT,
        total_processing_timeout: datetime.timedelta = DEFAULT_TOTAL_PROCESSING_TIMEOUT,
        callback_url_override: str | None = None,
        target_path: str = DEFAULT_SERVICE_PATH,
        response_path: str = DEFAULT_RESPONSE_PATH,
        pending_request_store: PendingAsyncHttpRequestStore | None = None,
        callback_check: CallbackCheck[CommunicatorInput, CommunicatorOutput] | None = None,
    ) -> Communicator:
        return AsyncHttpNeuronCommunicator[CommunicatorInput, CommunicatorOutput](
            communicator_id,
            target_path=target_path,
            send_timeout=send_timeout,
            total_processing_timeout=total_processing_timeout,
            callback_bind_ip=callback_bind_ip,
            callback_port=response_bind.port,
            callback_path=response_path,
            callback_base_url=callback_url_override or callback_base_url,
            input_model=CommunicatorInput,
            output_model=CommunicatorOutput,
            async_pylon_client_provider=FakeAsyncPylonClientProvider(),
            pending_request_store=pending_request_store,
            callback_check=callback_check,
        )

    return _build


def test_async_http_neuron_communicator_emits_processed_on_valid_response(
    async_http_neuron_service_factory: ServiceFactory,
    communicator_factory: CommunicatorFactory,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    service = async_http_neuron_service_factory()

    with service.running():
        communicator = communicator_factory(communicator_id="communicator-happy-path")
        setup = transform_actor_test_setup_factory(communicator)
        neuron = build_test_neuron(port=service.bound_port)

        with setup.running():
            routed_input = Routed(input=CommunicatorInput(text="hello"), target=neuron)
            setup.send(
                input_payload=routed_input,
            )
            wait_until(lambda: len(setup.processed_collector.received_events) == 1, timeout=3.0)

        processed_payload = setup.processed_collector.received_events[0].payload
        assert processed_payload == ProcessedInput(
            input=routed_input,
            output=CommunicatorOutput(text="HELLO"),
        )
        assert len(setup.error_collector.received_events) == 0


def test_async_http_neuron_communicator_emits_error_when_target_request_fails(
    communicator_factory: CommunicatorFactory,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
    unused_local_port: Callable[[], Port],
) -> None:
    unavailable_port = unused_local_port()
    communicator = communicator_factory(
        communicator_id="communicator-send-failure",
        send_timeout=datetime.timedelta(seconds=0.2),
        total_processing_timeout=datetime.timedelta(seconds=1.0),
    )
    setup = transform_actor_test_setup_factory(communicator)
    neuron = build_test_neuron(port=unavailable_port)
    routed_input = Routed(input=CommunicatorInput(text="hello"), target=neuron)

    with setup.running():
        setup.send(input_payload=routed_input)
        wait_until(lambda: len(setup.processed_collector.received_events) == 1, timeout=2.0)

    assert len(setup.error_collector.received_events) == 0
    failure = setup.processed_collector.received_events[0].payload
    assert isinstance(failure.output, ExecutorFailureException)
    assert failure.input == routed_input
    assert isinstance(failure.output.executor_error, RemoteRequestFailedException)


def test_async_http_neuron_communicator_emits_timeout_when_no_callback_is_received(
    async_http_neuron_service_factory: ServiceFactory,
    communicator_factory: CommunicatorFactory,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    service = async_http_neuron_service_factory(
        callback_timeout=datetime.timedelta(seconds=0.1),
    )

    with service.running():
        communicator = communicator_factory(
            communicator_id="communicator-timeout",
            total_processing_timeout=datetime.timedelta(seconds=0.3),
            callback_url_override="http://invalid-url-so-service-doesnt-connect:65530",
        )
        setup = transform_actor_test_setup_factory(communicator)
        neuron = build_test_neuron(port=service.bound_port)
        routed_input = Routed(input=CommunicatorInput(text="hello"), target=neuron)

        with setup.running():
            setup.send(input_payload=routed_input)
            wait_until(lambda: len(setup.processed_collector.received_events) == 1, timeout=2.0)

        assert len(setup.error_collector.received_events) == 0
        failure = setup.processed_collector.received_events[0].payload
        assert isinstance(failure.output, ExecutorFailureException)
        assert failure.input == routed_input
        assert isinstance(failure.output.executor_error, RemoteResponseTimeoutException)


def test_async_http_neuron_communicator_emits_timeout_on_error_source_when_stored_input_is_lost(
    async_http_neuron_service_factory: ServiceFactory,
    communicator_factory: CommunicatorFactory,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    service = async_http_neuron_service_factory(
        callback_timeout=datetime.timedelta(seconds=0.1),
    )
    input_key = "communicator-lost-input-saved-input"

    with service.running():
        communicator = communicator_factory(
            communicator_id="communicator-lost-input",
            total_processing_timeout=datetime.timedelta(seconds=0.5),
            callback_url_override="http://invalid-url-so-service-doesnt-connect:65530",
        )
        setup = transform_actor_test_setup_factory(communicator)
        neuron = build_test_neuron(port=service.bound_port)
        context_store = setup.runtime.context_store

        def input_stored() -> bool:
            with context_store.get_context(ctx_id) as context:
                return input_key in context.copy_user_data()

        with setup.running():
            ctx_id = setup.send(input_payload=Routed(input=CommunicatorInput(text="hello"), target=neuron))
            wait_until(input_stored)
            with context_store.get_context(ctx_id) as context:
                context.set_user_data(input_key, None)
            wait_until(lambda: len(setup.error_collector.received_events) == 1, timeout=2.0)

        assert len(setup.processed_collector.received_events) == 0
        assert setup.error_collector.received_events[0].ctx_id == ctx_id
        assert isinstance(setup.error_collector.received_events[0].payload, RemoteResponseTimeoutException)


def test_async_http_neuron_communicator_emits_error_when_stored_input_is_lost_before_response(
    async_http_neuron_service_factory: ServiceFactory,
    communicator_factory: CommunicatorFactory,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    processing_started = threading.Event()
    input_removed = threading.Event()

    def processor(payload: CommunicatorInput) -> CommunicatorOutput:
        processing_started.set()
        input_removed.wait(timeout=2.0)
        return CommunicatorOutput(text=payload.text.upper())

    service = async_http_neuron_service_factory(processor=processor)

    with service.running():
        communicator = communicator_factory(communicator_id="communicator-lost-input-response")
        setup = transform_actor_test_setup_factory(communicator)
        neuron = build_test_neuron(port=service.bound_port)

        with setup.running():
            ctx_id = setup.send(input_payload=Routed(input=CommunicatorInput(text="hello"), target=neuron))
            assert processing_started.wait(timeout=2.0)
            with setup.runtime.context_store.get_context(ctx_id) as context:
                context.set_user_data("communicator-lost-input-response-saved-input", None)
            input_removed.set()
            wait_until(lambda: len(setup.error_collector.received_events) == 1, timeout=3.0)

        assert len(setup.processed_collector.received_events) == 0
        assert setup.error_collector.received_events[0].ctx_id == ctx_id
        assert isinstance(setup.error_collector.received_events[0].payload, InternalStateCorruptionException)


def test_async_http_neuron_communicator_drops_request_outcome_for_unknown_context(
    communicator_factory: CommunicatorFactory,
    caplog: pytest.LogCaptureFixture,
) -> None:
    pipe_to_bus: PipeToBus = queue.Queue()
    communicator = communicator_factory(communicator_id="communicator-unknown-context")
    actor = AsyncHttpNeuronCommunicatorActor(
        spec=communicator, pipe_to_bus=pipe_to_bus, context_store=empty_context_store()
    )

    with caplog.at_level("ERROR"):
        actor._report_request_failure(ContextId("unknown"), RemoteResponseTimeoutException("timed out"))
        actor._report_request_result(ContextId("unknown"), CommunicatorOutput(text="late"))

    # An event for an unknown context would crash the event bus loop.
    assert pipe_to_bus.empty()
    assert [record.getMessage() for record in caplog.records] == [
        "Dropping request outcome for unknown ctx=unknown in communicator=communicator-unknown-context."
    ] * 2


def test_async_http_neuron_communicator_emits_remote_error_when_service_processing_fails(
    async_http_neuron_service_factory: ServiceFactory,
    communicator_factory: CommunicatorFactory,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    service = async_http_neuron_service_factory(
        processor=lambda _: (_ for _ in ()).throw(RuntimeError("service boom")),
    )

    with service.running():
        communicator = communicator_factory(communicator_id="communicator-remote-error")
        setup = transform_actor_test_setup_factory(communicator)
        neuron = build_test_neuron(port=service.bound_port)
        routed_input = Routed(input=CommunicatorInput(text="hello"), target=neuron)

        with setup.running():
            setup.send(input_payload=routed_input)
            wait_until(lambda: len(setup.processed_collector.received_events) == 1, timeout=2.0)

        assert len(setup.error_collector.received_events) == 0
        failure = setup.processed_collector.received_events[0].payload
        assert isinstance(failure.output, ExecutorFailureException)
        assert failure.input == routed_input
        assert isinstance(failure.output.executor_error, RemoteExecutionException)


def test_async_http_neuron_communicator_rejects_non_http_axon_protocol(
    communicator_factory: CommunicatorFactory,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    communicator = communicator_factory(communicator_id="communicator-protocol-check")
    setup = transform_actor_test_setup_factory(communicator)
    neuron = build_test_neuron(port=Port(1234), protocol=AxonProtocol.TCP)
    routed_input = Routed(input=CommunicatorInput(text="hello"), target=neuron)

    with setup.running():
        setup.send(input_payload=routed_input)
        wait_until(lambda: len(setup.error_collector.received_events) == 1, timeout=2.0)

    assert len(setup.processed_collector.received_events) == 0
    failure = setup.error_collector.received_events[0].payload
    assert isinstance(failure, UnsupportedAxonProtocolException)
    assert failure.expected_protocol == AxonProtocol.HTTP
    assert failure.actual_protocol == AxonProtocol.TCP


def test_embedded_executor_communicator_actor_emits_processed_on_happy_path(
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    communicator = EmbeddedExecutorCommunicator[CommunicatorInput, CommunicatorOutput](
        "embedded-communicator-happy-path",
        input_model=CommunicatorInput,
        output_model=CommunicatorOutput,
        executor_func=lambda payload: CommunicatorOutput(text=payload.text.upper()),
    )
    setup = transform_actor_test_setup_factory(communicator)
    routed_input = Routed(input=CommunicatorInput(text="hello"), target=build_test_neuron(port=Port(1234)))

    with setup.running():
        setup.send(input_payload=routed_input)
        wait_until(lambda: len(setup.processed_collector.received_events) == 1, timeout=2.0)

    assert len(setup.error_collector.received_events) == 0
    processed_payload = setup.processed_collector.received_events[0].payload
    assert processed_payload == ProcessedInput(
        input=routed_input,
        output=CommunicatorOutput(text="HELLO"),
    )


def test_embedded_executor_communicator_actor_emits_executor_failure_on_execution_error(
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    def fail_executor(_: CommunicatorInput) -> CommunicatorOutput:
        raise RuntimeError("executor boom")

    communicator = EmbeddedExecutorCommunicator[CommunicatorInput, CommunicatorOutput](
        "embedded-communicator-failure-path",
        input_model=CommunicatorInput,
        output_model=CommunicatorOutput,
        executor_func=fail_executor,
    )
    setup = transform_actor_test_setup_factory(communicator)
    routed_input = Routed(input=CommunicatorInput(text="hello"), target=build_test_neuron(port=Port(1234)))

    with setup.running():
        setup.send(input_payload=routed_input)
        wait_until(lambda: len(setup.processed_collector.received_events) == 1, timeout=2.0)

    assert len(setup.error_collector.received_events) == 0
    failure = setup.processed_collector.received_events[0].payload
    assert failure.input == routed_input
    assert isinstance(failure.output, ExecutorFailureException)
    assert isinstance(failure.output.executor_error, EmbeddedExecutorFailureException)
    assert isinstance(failure.output.executor_error.__cause__, RuntimeError)


def test_async_http_neuron_communicator_emits_error_on_mtls_verification_failure(
    unused_local_port: Callable[[], Port],
    response_listener: ResponseListener,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
) -> None:
    response_bind, callback_base_url = response_listener
    callback_bind_ip = cast(IPv4Address, response_bind.host)

    communicator = AsyncHttpNeuronCommunicator[CommunicatorInput, CommunicatorOutput](
        "communicator-mtls-failure",
        target_path=DEFAULT_SERVICE_PATH,
        send_timeout=DEFAULT_SEND_TIMEOUT,
        total_processing_timeout=DEFAULT_TOTAL_PROCESSING_TIMEOUT,
        callback_bind_ip=callback_bind_ip,
        callback_port=response_bind.port,
        callback_path=DEFAULT_RESPONSE_PATH,
        callback_base_url=callback_base_url,
        input_model=CommunicatorInput,
        output_model=CommunicatorOutput,
        async_pylon_client_provider=FailingMtlsAsyncPylonClientProvider(),
    )
    setup = transform_actor_test_setup_factory(communicator)
    neuron = build_test_neuron(port=unused_local_port())
    routed_input = Routed(input=CommunicatorInput(text="hello"), target=neuron)

    with setup.running():
        setup.send(input_payload=routed_input)
        wait_until(lambda: len(setup.processed_collector.received_events) == 1, timeout=2.0)

    assert len(setup.error_collector.received_events) == 0
    failure = setup.processed_collector.received_events[0].payload
    assert isinstance(failure.output, ExecutorFailureException)
    assert isinstance(failure.output.executor_error, MinerMtlsVerificationException)


class RecordingPendingRequestStore(InMemoryPendingAsyncHttpRequestStore):
    def __init__(self) -> None:
        super().__init__()
        self.request_ids: list[RequestId] = []

    @override
    def put(self, request: PendingAsyncHttpRequest) -> None:
        super().put(request)
        self.request_ids.append(request.request_id)


def test_async_http_neuron_communicator_accepts_valid_callback_after_rejected_one(
    async_http_neuron_service_factory: ServiceFactory,
    communicator_factory: CommunicatorFactory,
    transform_actor_test_setup_factory: TransformActorTestSetupFactory,
    response_listener: ResponseListener,
) -> None:
    release_service = threading.Event()
    checked: list[tuple[Routed[CommunicatorInput], CommunicatorOutput]] = []

    def process(payload: CommunicatorInput) -> CommunicatorOutput:
        release_service.wait(timeout=3.0)
        return CommunicatorOutput(text=payload.text.upper())

    def check(request: Routed[CommunicatorInput], output: CommunicatorOutput) -> None:
        checked.append((request, output))
        if output.text != request.input.text.upper():
            raise CallbackRejectedException(f"forged output {output.text!r}")

    store = RecordingPendingRequestStore()
    service = async_http_neuron_service_factory(processor=process)
    _, callback_base_url = response_listener

    with service.running():
        communicator = communicator_factory(
            communicator_id="communicator-callback-check",
            total_processing_timeout=datetime.timedelta(seconds=5.0),
            pending_request_store=store,
            callback_check=check,
        )
        setup = transform_actor_test_setup_factory(communicator)
        neuron = build_test_neuron(port=service.bound_port)
        routed_input = Routed(input=CommunicatorInput(text="hello"), target=neuron)

        with setup.running():
            setup.send(input_payload=routed_input)
            wait_until(lambda: len(store.request_ids) == 1, timeout=2.0)
            forged = AsyncHttpNeuronResponseEnvelope(request_id=store.request_ids[0], output={"text": "FORGED"})
            forged_response = httpx.post(
                f"{callback_base_url}{DEFAULT_RESPONSE_PATH}",
                content=forged.model_dump_json(),
                headers={"Content-Type": "application/json"},
            )
            release_service.set()
            wait_until(lambda: len(setup.processed_collector.received_events) == 1, timeout=3.0)

        assert forged_response.status_code == 403
        assert setup.processed_collector.received_events[0].payload == ProcessedInput(
            input=routed_input,
            output=CommunicatorOutput(text="HELLO"),
        )
        assert [request for request, _ in checked] == [routed_input, routed_input]
        assert len(setup.error_collector.received_events) == 0
