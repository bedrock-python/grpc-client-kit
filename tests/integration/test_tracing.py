"""Client spans on a live channel: a span ends once, however the caller leaves the stream.

A stream that is cancelled and never touched again gives the interceptor no iterator to notice it
with. Only a real call has the done callback that says it is over.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

import grpc.aio
import pytest
from opentelemetry.trace import StatusCode

from grpc_client_kit.interceptors import flatten_interceptors
from grpc_client_kit.interceptors.tracing import AsyncClientTracingInterceptor
from tests.unit.interceptors.conftest import FakeTracer

from .calls import EVERY_KIND, RpcKind
from .echo_bench import ClientFactory, EchoStub
from .waiting import eventually


async def _open_unary_stream(stub: EchoStub) -> grpc.aio.Call:
    call = stub.stream(b"go")
    async for _ in call:
        break
    return call


async def _open_stream_stream(stub: EchoStub) -> grpc.aio.Call:
    call = stub.chat()
    await call.write(b"ab")
    await call.read()
    return call


@pytest.mark.parametrize("open_call", [_open_unary_stream, _open_stream_stream])
async def test__tracing__stream_cancelled_and_not_drained__ends_the_span(
    make_client: ClientFactory,
    open_call: Callable[[EchoStub], Awaitable[grpc.aio.Call]],
) -> None:
    # Arrange
    tracer = FakeTracer()
    chain = flatten_interceptors([AsyncClientTracingInterceptor("echo", tracer=tracer)])
    stub = await make_client(chain).connect()
    call = await open_call(stub)
    (span,) = tracer.spans
    assert span.ended == 0

    # Act
    call.cancel()

    # Assert
    await eventually(lambda: span.ended == 1, message="the span of a cancelled stream never ended")
    assert [status.status_code for status in span.statuses] == [StatusCode.ERROR]
    assert span.statuses[0].description == "Cancelled"


@pytest.mark.parametrize("kind", EVERY_KIND)
async def test__tracing__every_rpc_kind__ends_the_span_exactly_once(
    make_client: ClientFactory,
    kind: RpcKind,
) -> None:
    # Arrange
    tracer = FakeTracer()
    chain = flatten_interceptors([AsyncClientTracingInterceptor("echo", tracer=tracer)])
    client = make_client(chain)
    stub = await client.connect()

    # Act
    response = await kind.invoke(stub)

    # Assert
    assert response == kind.expected
    (span,) = tracer.spans
    await eventually(lambda: span.ended == 1, message="the span never ended")
    # Closing the channel runs whatever done callbacks are left, and a second end would show here.
    await stub.channel.close()
    assert span.ended == 1
    assert [status.status_code for status in span.statuses] == [StatusCode.OK]
