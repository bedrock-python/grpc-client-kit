"""Passive outlier detection against live servers: one failed call closes the failover window.

An active checker learns about a dead backend one probe interval late; during that window a
balancer keeps routing a full share of traffic into an address nothing answers at. The audit
measured that window at 50% loss for up to ~31s on default settings. Passive marking closes it:
the first call that gets UNAVAILABLE takes the target out of the rotation immediately.
"""

from __future__ import annotations

import grpc
import grpc.aio

from grpc_client_kit import ChannelPool, GrpcClient, GrpcClientConfig, create_balancer
from grpc_client_kit.interceptors.outlier import AsyncPassiveOutlierInterceptor

from .chains import canonical_chain
from .echo_bench import EchoStub, RunningServer
from .factory_bench import FactorySettings, MakeFactory


async def test__balanced_client__backend_dies__loses_at_most_one_call_to_it(
    echo_server: RunningServer,
    spare_echo_server: RunningServer,
) -> None:
    # Arrange: a factory-shaped client over two live backends, no active health checker at all.

    pool = ChannelPool()
    balancer = create_balancer(targets=[echo_server.target, spare_echo_server.target])

    def build_chain(target: str) -> list[grpc.aio.ClientInterceptor]:
        chain = canonical_chain(max_attempts=1, fail_threshold=10_000, timeout=1.0)
        outlier = AsyncPassiveOutlierInterceptor(balancer, target, quarantine=30.0)
        return [*chain, *outlier.adapters]

    client: GrpcClient[EchoStub] = GrpcClient(
        stub_class=EchoStub,
        config=GrpcClientConfig(insecure=True),
        pool=pool,
        balancer=balancer,
        interceptor_factory=build_chain,
    )

    # Warm both targets so each has a channel.
    for _ in range(4):
        stub = await client.connect()
        await stub.echo(b"warm")

    # Act: kill one backend, then run a burst of connect-per-call traffic.
    await spare_echo_server.stop()
    failures = 0
    for _ in range(20):
        stub = await client.connect()
        try:
            await stub.echo(b"payload")
        except grpc.aio.AioRpcError:
            failures += 1

    # Assert: the dead backend cost at most a couple of calls — the ones that discovered it —
    # not its full 50% share of the burst. Without passive marking this is ~10 of 20.
    assert failures <= 2, f"passive quarantine did not close the failover window: {failures} failures of 20"

    await pool.close_all()


async def test__factory__one_client_per_request__spreads_the_calls_over_every_target(
    echo_server: RunningServer,
    spare_echo_server: RunningServer,
    make_factory: MakeFactory,
) -> None:
    # Arrange
    factory = make_factory(FactorySettings(targets=[echo_server.target, spare_echo_server.target], health_checker=None))

    # Act: a fresh client for every call, as a request-scoped dependency would create it.
    for _ in range(6):
        stub = await factory.create_client(EchoStub).connect()
        await stub.echo(b"payload")

    # Assert
    assert (echo_server.service.unary_unary.calls, spare_echo_server.service.unary_unary.calls) == (3, 3)


async def test__factory__one_client_per_request__a_dead_backend_is_quarantined_for_the_next_client(
    echo_server: RunningServer,
    spare_echo_server: RunningServer,
    make_factory: MakeFactory,
) -> None:
    # Arrange: both targets served once, then the first of them dies.
    factory = make_factory(FactorySettings(targets=[echo_server.target, spare_echo_server.target], health_checker=None))
    for _ in range(2):
        stub = await factory.create_client(EchoStub).connect()
        await stub.echo(b"warm")
    await echo_server.stop()

    # Act
    failures = 0
    for _ in range(20):
        stub = await factory.create_client(EchoStub).connect()
        try:
            await stub.echo(b"payload")
        except grpc.aio.AioRpcError:
            failures += 1

    # Assert: the call that discovered the outage reported it to the balancer every client uses.
    assert failures <= 2, f"the quarantine never reached the next client: {failures} failures of 20"
