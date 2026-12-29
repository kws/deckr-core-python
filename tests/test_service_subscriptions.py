from __future__ import annotations

from collections.abc import Mapping
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import anyio
import pytest

from deckr.contracts.messages import service_address
from deckr.services import (
    ResourceServiceClient,
    ServiceBackendStatus,
    ServiceDescriptor,
    ServiceExchangePattern,
    ServiceMessageBody,
    ServiceMessageDefinition,
    ServiceMessageDirection,
    ServiceMessageIntent,
    ServiceMessageStatus,
    ServiceSubscriptionMessage,
    ServiceSubscriptionState,
    ServiceUnavailable,
    ServiceViewFamily,
    ServiceViewRef,
    ServiceViewWriter,
    SharedResourceSubscriptionManager,
    service_reply,
)


@pytest.mark.asyncio
async def test_shared_resource_subscription_does_not_replay_stale_latest_after_drop() -> (
    None
):
    async with anyio.create_task_group() as tg:
        use_calls: list[dict[str, Any]] = []
        leases: list[Any] = []
        descriptor = AsyncMock(return_value=_descriptor())
        ensure_resources = AsyncMock()
        release_resources = AsyncMock()
        request = AsyncMock(return_value=_ok_reply("play"))

        @asynccontextmanager
        async def use(
            service_descriptor: ServiceDescriptor,
            *,
            operations=(),
            views=(),
            timeout_seconds=None,
        ):
            del timeout_seconds
            lease = _lease(service_descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            leases.append(lease)
            use_calls.append({"operations": frozenset(operations), "views": views})
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(_lease, _view):
            yield {"volume": 12}
            await anyio.sleep_forever()

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=descriptor,
            use=use,
            watch_view=watch_view,
            request=request,
            ensure_resources=ensure_resources,
            release_resources=release_resources,
        )
        manager = _manager(services)

        first = await manager.open_session({"Kitchen"})
        await _next_state(first, ServiceSubscriptionState.READY)
        await first.drop({"Kitchen"})
        await _wait_until(lambda: release_resources.await_count == 1)

        second = await manager.open_session({"Kitchen"})
        message = await second.messages.receive()

        assert message.state is ServiceSubscriptionState.PENDING
        assert message.payload is None
        assert release_resources.await_args.args[1] == frozenset({"Kitchen"})

        await first.aclose()
        await second.aclose()
        await manager.aclose()
        tg.cancel_scope.cancel()


@pytest.mark.asyncio
async def test_shared_resource_subscription_replacement_sets_retained_union() -> None:
    async with anyio.create_task_group() as tg:
        leases: list[Any] = []
        set_calls: list[frozenset[str]] = []
        set_lease_closed: list[bool] = []
        descriptor = AsyncMock(return_value=_descriptor())

        @asynccontextmanager
        async def use(
            service_descriptor: ServiceDescriptor,
            *,
            operations=(),
            views=(),
            timeout_seconds=None,
        ):
            del operations, views, timeout_seconds
            lease = _lease(service_descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            leases.append(lease)
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(_lease, view: ServiceViewRef):
            zone = view.key.rsplit("/", 1)[-1]
            yield {"volume": 20 if zone == "Bedroom" else 12}
            await anyio.sleep_forever()

        async def record_set_resources(lease, resources: frozenset[str]) -> None:
            set_calls.append(resources)
            set_lease_closed.append(lease.closed)

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=descriptor,
            use=use,
            watch_view=watch_view,
            request=AsyncMock(return_value=_ok_reply("play")),
            set_resources=AsyncMock(side_effect=record_set_resources),
        )
        manager = _manager(services, replacement=True)

        first = await manager.open_session({"Kitchen"})
        await _next_state(first, ServiceSubscriptionState.READY)
        second = await manager.open_session({"Bedroom"})
        await _next_state(second, ServiceSubscriptionState.READY)

        await _wait_until(
            lambda: set_calls
            == [
                frozenset({"Kitchen"}),
                frozenset({"Bedroom", "Kitchen"}),
            ]
        )

        await first.set(set())
        await _wait_until(lambda: set_calls[-1:] == [frozenset({"Bedroom"})])

        await second.set(set())
        await _wait_until(lambda: set_calls[-1:] == [frozenset()])

        assert set_calls == [
            frozenset({"Kitchen"}),
            frozenset({"Bedroom", "Kitchen"}),
            frozenset({"Bedroom"}),
            frozenset(),
        ]
        assert set_lease_closed == [False, False, False, False]

        await first.aclose()
        await second.aclose()
        await manager.aclose()
        tg.cancel_scope.cancel()


@pytest.mark.asyncio
async def test_shared_resource_subscription_replacement_reapplies_after_reconnect() -> (
    None
):
    async with anyio.create_task_group() as tg:
        leases: list[Any] = []
        set_calls: list[frozenset[str]] = []
        descriptor = AsyncMock(return_value=_descriptor())

        @asynccontextmanager
        async def use(
            service_descriptor: ServiceDescriptor,
            *,
            operations=(),
            views=(),
            timeout_seconds=None,
        ):
            del operations, views, timeout_seconds
            lease = _lease(service_descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            leases.append(lease)
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(lease, _view):
            if lease.contract.contract_id == "contract-1":
                yield {"volume": 12}
                raise ServiceUnavailable("contract_cancelled", "cancelled")
            yield {"volume": 13}
            await anyio.sleep_forever()

        async def record_set_resources(_lease, resources: frozenset[str]) -> None:
            set_calls.append(resources)

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=descriptor,
            use=use,
            watch_view=watch_view,
            request=AsyncMock(return_value=_ok_reply("play")),
            set_resources=AsyncMock(side_effect=record_set_resources),
        )
        manager = _manager(services, replacement=True)

        session = await manager.open_session({"Kitchen"})
        await _next_state(session, ServiceSubscriptionState.READY)
        ready = await _next_payload(session, {"volume": 13})

        assert set_calls == [
            frozenset({"Kitchen"}),
            frozenset({"Kitchen"}),
        ]
        assert ready.state is ServiceSubscriptionState.READY

        await session.aclose()
        await manager.aclose()
        tg.cancel_scope.cancel()


@pytest.mark.asyncio
async def test_shared_resource_subscription_lease_monitor_reconnects_without_view_change() -> (
    None
):
    async with anyio.create_task_group() as tg:
        leases: list[Any] = []
        descriptor = AsyncMock(return_value=_descriptor())
        first_refresh = AsyncMock(
            side_effect=ServiceUnavailable("contract_cancelled", "cancelled")
        )

        @asynccontextmanager
        async def use(
            service_descriptor: ServiceDescriptor,
            *,
            operations=(),
            views=(),
            timeout_seconds=None,
        ):
            del operations, views, timeout_seconds
            lease = _lease(service_descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            if not leases:
                lease.require_authority = first_refresh
            leases.append(lease)
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(lease, _view):
            yield {"volume": 12 if lease.contract.contract_id == "contract-1" else 13}
            await anyio.sleep_forever()

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=descriptor,
            use=use,
            watch_view=watch_view,
            request=AsyncMock(return_value=_ok_reply("play")),
            set_resources=AsyncMock(),
        )
        manager = _manager(services, replacement=True)

        session = await manager.open_session({"Kitchen"})
        first_ready = await _next_state(session, ServiceSubscriptionState.READY)
        second_ready = await _next_payload(session, {"volume": 13})

        assert first_ready.payload == {"volume": 12}
        assert second_ready.payload == {"volume": 13}
        assert [lease.contract.generation for lease in leases] == [1, 1]
        assert len({lease.contract.contract_id for lease in leases}) == 2

        await session.aclose()
        await manager.aclose()
        tg.cancel_scope.cancel()


@pytest.mark.asyncio
async def test_shared_resource_subscription_active_request_requires_retained_resource() -> (
    None
):
    async with anyio.create_task_group() as tg:
        leases: list[Any] = []
        descriptor = AsyncMock(return_value=_descriptor())
        request = AsyncMock(return_value=_ok_reply("play"))

        @asynccontextmanager
        async def use(
            service_descriptor: ServiceDescriptor,
            *,
            operations=(),
            views=(),
            timeout_seconds=None,
        ):
            del operations, views, timeout_seconds
            lease = _lease(service_descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            leases.append(lease)
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(_lease, _view):
            yield {"volume": 12}
            await anyio.sleep_forever()

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=descriptor,
            use=use,
            watch_view=watch_view,
            request=request,
            ensure_resources=AsyncMock(),
            release_resources=AsyncMock(),
        )
        manager = _manager(services)

        session = await manager.open_session({"Kitchen"})
        await _next_state(session, ServiceSubscriptionState.READY)

        watched = await manager.request_on_active_lease(
            "play",
            {"zone": "Kitchen"},
            required_resource="Kitchen",
        )
        unwatched = await manager.request_on_active_lease(
            "play",
            {"zone": "Bedroom"},
            required_resource="Bedroom",
        )

        assert watched is not None
        assert watched.status == ServiceMessageStatus.OK
        assert unwatched is None
        request.assert_awaited_once()
        assert request.await_args.args[1] == "play"

        await session.aclose()
        await manager.aclose()
        tg.cancel_scope.cancel()


@pytest.mark.asyncio
async def test_shared_resource_subscription_required_resource_must_be_retained() -> (
    None
):
    async with anyio.create_task_group() as tg:
        use_calls: list[dict[str, Any]] = []
        leases: list[Any] = []
        descriptor = AsyncMock(return_value=_descriptor())
        request = AsyncMock(return_value=_ok_reply("play"))

        @asynccontextmanager
        async def use(
            service_descriptor: ServiceDescriptor,
            *,
            operations=(),
            views=(),
            timeout_seconds=None,
        ):
            del timeout_seconds
            lease = _lease(service_descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            leases.append(lease)
            use_calls.append({"operations": frozenset(operations), "views": views})
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(_lease, _view):
            yield {"volume": 12}
            await anyio.sleep_forever()

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=descriptor,
            use=use,
            watch_view=watch_view,
            request=request,
            ensure_resources=AsyncMock(),
            release_resources=AsyncMock(),
        )
        manager = _manager(services)

        session = await manager.open_session({"Kitchen"})
        await _next_state(session, ServiceSubscriptionState.READY)

        with pytest.raises(ServiceUnavailable) as exc_info:
            await manager.request(
                "play",
                {"zone": "Bedroom"},
                required_resource="Bedroom",
            )

        assert exc_info.value.code == "service_subscription_request_unavailable"
        request.assert_not_awaited()
        assert len(use_calls) == 1

        await session.aclose()
        await manager.aclose()
        tg.cancel_scope.cancel()


def test_shared_resource_subscription_constructor_validation() -> None:
    services = SimpleNamespace()
    kwargs = {
        "services": services,
        "name": "demo-zones",
        "descriptor": AsyncMock(return_value=_descriptor()),
        "ensure_resources": AsyncMock(),
        "release_resources": AsyncMock(),
        "view_for_resource": lambda descriptor, zone: ServiceViewRef(
            "demo_views",
            f"service/{descriptor.service_id}/zones/{zone}",
        ),
        "message_from_view": _message_from_view,
    }

    with pytest.raises(ValueError, match="ensure_resources or set_resources"):
        SharedResourceSubscriptionManager(
            **{
                **kwargs,
                "ensure_resources": None,
                "release_resources": None,
            }
        )
    with pytest.raises(ValueError, match="replacement mode"):
        SharedResourceSubscriptionManager(
            **kwargs,
            set_resources=AsyncMock(),
        )


@pytest.mark.asyncio
async def test_shared_resource_subscription_unknown_and_closed_session_noops() -> None:
    async with anyio.create_task_group() as tg:
        leases: list[Any] = []

        @asynccontextmanager
        async def use(
            service_descriptor: ServiceDescriptor,
            *,
            operations=(),
            views=(),
            timeout_seconds=None,
        ):
            del operations, views, timeout_seconds
            lease = _lease(service_descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            leases.append(lease)
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(_lease, _view):
            yield {"volume": 12}
            await anyio.sleep_forever()

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=AsyncMock(return_value=_descriptor()),
            ensure_resources=AsyncMock(),
            release_resources=AsyncMock(),
            watch_view=watch_view,
            use=use,
            request=AsyncMock(return_value=_ok_reply("play")),
        )
        manager = _manager(services)

        await manager.ensure("missing", {"Kitchen"})
        await manager.drop("missing", {"Kitchen"})
        await manager.set("missing", {"Kitchen"})
        await manager.close_session("missing")

        session = await manager.open_session({"Kitchen"})
        session_id = session._session_id  # noqa: SLF001
        await _next_state(session, ServiceSubscriptionState.READY)
        await session.aclose()
        await _wait_until(lambda: services.release_resources.await_count == 1)
        ensure_count = services.ensure_resources.await_count
        release_count = services.release_resources.await_count

        await manager.ensure(session_id, {"Kitchen"})
        await manager.drop(session_id, {"Kitchen"})
        await manager.set(session_id, {"Kitchen"})

        assert services.ensure_resources.await_count == ensure_count
        assert services.release_resources.await_count == release_count
        await manager.aclose()
        tg.cancel_scope.cancel()


@pytest.mark.asyncio
async def test_shared_resource_subscription_nonterminal_unavailable_does_not_reconnect() -> (
    None
):
    async with anyio.create_task_group() as tg:
        leases: list[Any] = []
        descriptor = AsyncMock(return_value=_descriptor())

        @asynccontextmanager
        async def use(
            service_descriptor: ServiceDescriptor,
            *,
            operations=(),
            views=(),
            timeout_seconds=None,
        ):
            del operations, views, timeout_seconds
            lease = _lease(service_descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            leases.append(lease)
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(_lease, _view):
            yield {"volume": 12}
            raise ServiceUnavailable("service_backend_unavailable", "backend down")

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=descriptor,
            use=use,
            watch_view=watch_view,
            request=AsyncMock(return_value=_ok_reply("play")),
            ensure_resources=AsyncMock(),
            release_resources=AsyncMock(),
        )
        manager = _manager(services)

        session = await manager.open_session({"Kitchen"})
        unavailable = await _next_state(session, ServiceSubscriptionState.UNAVAILABLE)
        await anyio.sleep(0)

        assert unavailable.error is not None
        assert unavailable.error.code == "service_backend_unavailable"
        assert descriptor.await_count == 1

        await session.aclose()
        await manager.aclose()
        tg.cancel_scope.cancel()


@pytest.mark.asyncio
async def test_shared_resource_subscription_keeps_slow_subscribers_and_prunes_closed() -> (
    None
):
    services = SimpleNamespace(
        _task_group=SimpleNamespace(start_soon=lambda *args, **kwargs: None),
        descriptor=AsyncMock(return_value=_descriptor()),
        ensure_resources=AsyncMock(),
        release_resources=AsyncMock(),
        watch_view=lambda _lease, _view: None,
        use=lambda *args, **kwargs: None,
    )
    manager = _manager(services)

    full = await manager.open_session({"Kitchen"})
    await manager._emit(  # noqa: SLF001
        "Kitchen",
        ServiceSubscriptionMessage(
            resource="Kitchen",
            state=ServiceSubscriptionState.READY,
            payload={"volume": 12},
        ),
    )

    # The unread initial resource is resolved lazily, so a READY update racing
    # the first read replaces the stale PENDING value.
    assert (await full.messages.receive()).state is ServiceSubscriptionState.READY
    assert full._session_id in manager._subscribers  # noqa: SLF001

    closed = await manager.open_session({"Bedroom"})
    await closed.messages.aclose()
    await manager._emit(  # noqa: SLF001
        "Bedroom",
        ServiceSubscriptionMessage(
            resource="Bedroom",
            state=ServiceSubscriptionState.READY,
            payload={"volume": 20},
        ),
    )

    assert closed._session_id not in manager._subscribers  # noqa: SLF001

    await full.aclose()
    await closed.aclose()


@pytest.mark.asyncio
async def test_shared_resource_subscription_slow_session_resnapshots_after_overflow() -> (
    None
):
    services = SimpleNamespace(
        _task_group=SimpleNamespace(start_soon=lambda *args, **kwargs: None),
        descriptor=AsyncMock(return_value=_descriptor()),
        ensure_resources=AsyncMock(),
        release_resources=AsyncMock(),
        watch_view=lambda _lease, _view: None,
        use=lambda *args, **kwargs: None,
    )
    manager = _manager(services)
    resources = {f"zone-{index:03d}" for index in range(257)}
    session = await manager.open_session(resources)

    with anyio.fail_after(1):
        initial = [await session.messages.receive() for _ in resources]
    assert {message.resource for message in initial} == resources
    assert all(message.state is ServiceSubscriptionState.PENDING for message in initial)

    for index, resource in enumerate(sorted(resources)):
        await manager._emit(  # noqa: SLF001
            resource,
            ServiceSubscriptionMessage(
                resource=resource,
                state=ServiceSubscriptionState.READY,
                payload={"sequence": index},
            ),
        )

    with anyio.fail_after(1):
        converged = [await session.messages.receive() for _ in resources]
    assert {message.resource for message in converged} == resources
    assert all(message.state is ServiceSubscriptionState.READY for message in converged)
    assert {
        message.payload["sequence"] for message in converged if message.payload
    } == set(range(257))

    await session.aclose()


@asynccontextmanager
async def _scope_manager(request):
    async with anyio.create_task_group() as tg:
        leases = []

        @asynccontextmanager
        async def use(descriptor, *, timeout_seconds):
            lease = _lease(descriptor, sequence=len(leases) + 1)
            _bind_fake_managed_service(lease, services)
            leases.append(lease)
            try:
                yield lease
            finally:
                lease.closed = True

        async def watch_view(lease, view):
            yield {"contract": lease.contract.contract_id, "key": view.key}
            await anyio.sleep_forever()

        services = SimpleNamespace(
            _task_group=tg,
            descriptor=AsyncMock(return_value=_descriptor()),
            use=use,
            request=request,
            watch_view=watch_view,
        )
        client = ResourceServiceClient(
            services,
            protocol=SimpleNamespace(),
            family="zones",
            scope_operation="setZoneScope",
            scope_parameter="zones",
            resource_parameter="zone",
            subscriber_prefix="demo",
        )
        services.set_resources = lambda lease, zones: client._set_resources(
            lease, "demo", zones
        )
        manager = _manager(services, replacement=True)
        try:
            yield manager, leases
        finally:
            await manager.aclose()


def _scope_rejection(code="unknown_resource"):
    return service_reply(
        _ok_reply("setZoneScope"),
        status=ServiceMessageStatus.REJECTED,
        code=code,
        message="Scope rejected",
        diagnostics={"zone": "Missing"},
    )


@pytest.mark.asyncio
async def test_rejected_scope_waits_for_a_different_union_and_blocks_commands():
    request = AsyncMock(
        side_effect=[
            _scope_rejection(),
            _ok_reply("setZoneScope"),
            _ok_reply("setZoneScope"),
        ]
    )
    async with _scope_manager(request) as (manager, leases):
        first = await manager.open_session({"Missing"})
        error = await _next_state(first, ServiceSubscriptionState.UNAVAILABLE)
        assert error.error.code == "unknown_resource"
        assert error.diagnostics == {"zone": "Missing"}
        other = await manager.open_session({"Missing"})
        await _next_state(other, ServiceSubscriptionState.UNAVAILABLE)
        await other.aclose()
        assert (
            await manager.request_on_active_lease("play", required_resource="Missing")
            is None
        )
        await anyio.sleep(0.15)
        request.assert_awaited_once()
        await first.set({"Kitchen"})
        await _next_state(first, ServiceSubscriptionState.READY)
        assert len(leases) == 1
        await first.aclose()
        await _wait_until(lambda: leases[0].closed)
        assert [c.args[2]["zones"] for c in request.await_args_list] == [
            ["Missing"],
            ["Kitchen"],
            [],
        ]


@pytest.mark.asyncio
async def test_rejected_replacement_preserves_accepted_resources_and_releases_drops():
    async def request(lease, operation, params, **kwargs):
        scopes.append(params["zones"])
        if "Missing" in params["zones"]:
            return _scope_rejection()
        return _ok_reply(operation)

    scopes = []
    async with _scope_manager(request) as (manager, leases):
        first = await manager.open_session({"Kitchen"})
        await _next_state(first, ServiceSubscriptionState.READY)
        second = await manager.open_session({"Bedroom"})
        await _next_state(second, ServiceSubscriptionState.READY)
        await second.set({"Missing"})
        await _next_state(second, ServiceSubscriptionState.UNAVAILABLE)
        assert scopes == [
            ["Kitchen"],
            ["Bedroom", "Kitchen"],
            ["Kitchen", "Missing"],
            ["Kitchen"],
        ]
        assert (
            await _next_state(first, ServiceSubscriptionState.READY)
        ).resource == "Kitchen"
        assert len(leases) == 1
        await second.aclose()
        await first.aclose()


@pytest.mark.asyncio
async def test_refused_removal_releases_old_scope_by_closing_the_agreement():
    request = AsyncMock(
        side_effect=[
            _ok_reply("setZoneScope"),
            _scope_rejection("removal_refused"),
            _ok_reply("setZoneScope"),
            _ok_reply("setZoneScope"),
        ]
    )
    async with _scope_manager(request) as (manager, leases):
        session = await manager.open_session({"Kitchen", "Bedroom"})
        await _next_state(session, ServiceSubscriptionState.READY)
        await session.set({"Kitchen"})
        await _next_payload(
            session,
            {"contract": "contract-2", "key": "service/demo-home/zones/Kitchen"},
        )
        assert leases[0].closed
        assert [c.args[2]["zones"] for c in request.await_args_list] == [
            ["Bedroom", "Kitchen"],
            ["Kitchen"],
            ["Kitchen"],
        ]
        await session.aclose()


@pytest.mark.asyncio
async def test_scope_correction_during_rejected_request_is_observed():
    started, release = anyio.Event(), anyio.Event()

    async def request(lease, operation, params, **kwargs):
        if params["zones"] == ["Missing"]:
            started.set()
            await release.wait()
            return _scope_rejection()
        return _ok_reply(operation)

    async with _scope_manager(request) as (manager, leases):
        session = await manager.open_session({"Missing"})
        with anyio.fail_after(1):
            await started.wait()
        await session.set({"Kitchen"})
        release.set()
        await _next_state(session, ServiceSubscriptionState.READY)
        assert len(leases) == 1
        await session.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["monitor", "reply", "unavailable"])
async def test_retry_after_authority_loss_or_transient_scope_failure(failure):
    if failure == "unavailable":
        first = service_reply(
            _ok_reply("setZoneScope"),
            status=ServiceMessageStatus.UNAVAILABLE,
            code="backend_unavailable",
            message="Try again",
        )
    else:
        first = _scope_rejection(
            "contract_cancelled" if failure == "reply" else "unknown_resource"
        )
    request = AsyncMock(
        side_effect=[first, _ok_reply("setZoneScope"), _ok_reply("setZoneScope")]
    )
    async with _scope_manager(request) as (manager, leases):
        session = await manager.open_session({"Kitchen"})
        if failure == "monitor":
            await _next_state(session, ServiceSubscriptionState.UNAVAILABLE)
            leases[0].require_authority.side_effect = ServiceUnavailable(
                "contract_cancelled", "cancelled"
            )
        ready = await _next_state(session, ServiceSubscriptionState.READY)
        assert ready.payload["contract"] == "contract-2"
        assert leases[0].closed
        assert len(leases) == 2
        await session.aclose()


async def _next_state(
    session,
    state: ServiceSubscriptionState,
) -> ServiceSubscriptionMessage[str]:
    with anyio.fail_after(1):
        while True:
            message = await session.messages.receive()
            if message.state is state:
                return message


async def _next_payload(
    session,
    payload: Mapping[str, Any],
) -> ServiceSubscriptionMessage[str]:
    with anyio.fail_after(1):
        while True:
            message = await session.messages.receive()
            if message.payload == payload:
                return message


async def _wait_until(predicate) -> None:
    with anyio.fail_after(1):
        while not predicate():
            await anyio.sleep(0)


def _manager(
    services: Any,
    *,
    replacement: bool = False,
) -> SharedResourceSubscriptionManager[str]:
    return SharedResourceSubscriptionManager(
        services,
        name="demo-zones",
        descriptor=services.descriptor,
        ensure_resources=None if replacement else services.ensure_resources,
        release_resources=None if replacement else services.release_resources,
        view_for_resource=lambda descriptor, zone: ServiceViewRef(
            "demo_views",
            f"service/{descriptor.service_id}/zones/{zone}",
        ),
        message_from_view=_message_from_view,
        set_resources=services.set_resources if replacement else None,
        service_use_timeout_seconds=1.0,
    )


def _message_from_view(
    resource: str,
    payload: Mapping[str, Any] | None,
) -> ServiceSubscriptionMessage[str]:
    if payload is None:
        return ServiceSubscriptionMessage(
            resource=resource,
            state=ServiceSubscriptionState.UNAVAILABLE,
        )
    return ServiceSubscriptionMessage(
        resource=resource,
        state=ServiceSubscriptionState.READY,
        payload=payload,
    )


def _lease(
    descriptor: ServiceDescriptor,
    *,
    sequence: int,
) -> Any:
    return SimpleNamespace(
        descriptor=descriptor,
        contract=SimpleNamespace(
            contract_id=f"contract-{sequence}",
            generation=1,
        ),
        closed=False,
        require_authority=AsyncMock(),
    )


def _bind_fake_managed_service(lease: Any, services: Any) -> None:
    async def request(*args, **kwargs):
        return await services.request(lease, *args, **kwargs)

    def watch_view(view):
        return services.watch_view(lease, view)

    async def refresh():
        await lease.require_authority()

    async def wait_for_authority_loss():
        while True:
            await anyio.sleep(0.001)
            try:
                await lease.require_authority()
            except ServiceUnavailable as exc:
                return exc

    lease.request = request
    lease.watch_view = watch_view
    lease._refresh = refresh
    lease._wait_for_authority_loss = wait_for_authority_loss


def _ok_reply(operation: str) -> ServiceMessageBody:
    return ServiceMessageBody(
        serviceNamespace="dev.deckr.demo.service",
        name=operation,
        intent=ServiceMessageIntent.COMMAND,
        exchangePattern=ServiceExchangePattern.REQUEST_REPLY,
        status=ServiceMessageStatus.OK,
        result={"ok": True},
    )


def _descriptor() -> ServiceDescriptor:
    return ServiceDescriptor(
        candidate=None,
        service_id="demo-home",
        namespace="dev.deckr.demo.service",
        endpoint=service_address("demo-home"),
        session_id="service-session",
        advertisement_profile="dev.deckr.demo.advertisement.v1",
        use_profile="dev.deckr.demo.use.v1",
        supported_operations=frozenset(
            {"retainResources", "releaseResources", "setZoneScope", "play"}
        ),
        supported_messages={
            name: ServiceMessageDefinition(
                operation=name,
                intent=ServiceMessageIntent.COMMAND,
                exchangePattern=ServiceExchangePattern.REQUEST_REPLY,
                direction=ServiceMessageDirection.CONSUMER_TO_SERVICE,
            )
            for name in {
                "retainResources",
                "releaseResources",
                "setZoneScope",
                "play",
            }
        },
        views={
            "zones": ServiceViewFamily(
                storeName="demo_views",
                keyPrefix="service/demo-home/zones/",
                writer=ServiceViewWriter.SERVICE,
            ),
        },
        backend_status=ServiceBackendStatus.AVAILABLE,
        diagnostics={},
    )
