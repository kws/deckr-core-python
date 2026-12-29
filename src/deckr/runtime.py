from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from types import TracebackType
from typing import TYPE_CHECKING

import anyio

if TYPE_CHECKING:
    from deckr.hardware import DeckrHardware, DeviceDescriptor, HardwareManagerContext
    from deckr.hardware.client_runtime import HardwareRuntime
    from deckr.services import (
        DeckrServices,
        ServiceBackendStatus,
        ServiceProtocol,
        ServiceProvider,
        ServiceViewStore,
    )

from deckr.beacon import BEACON_ADVERTISEMENT_STORE_POLICY, Beacon
from deckr.bindings.authority_stores import (
    RESERVED_AUTHORITY_BUCKET_POLICIES,
    ConcordMaintenanceStores,
    concord_maintenance_stores,
)
from deckr.bindings.nats import DeckrNatsSubstrate as NatsSubstrate
from deckr.concord import (
    CONCORD_CONTRACT_BUCKET_POLICY,
    CONCORD_TOKEN_BUCKET_POLICY,
    Concord,
    ConcordConflict,
    ConcordUnavailable,
)
from deckr.contracts.lanes import (
    CORE_LANE_CONTRACTS,
    MessageContract,
    MessageContractRegistry,
)
from deckr.contracts.messages import CORE_LANE_NAMES, SERVICES_LANE, EndpointAddress
from deckr.core.kv import JsonKvBucket, KvBucketPolicy, KvConflict, KvUnavailable
from deckr.core.restart import VerifiedRestart
from deckr.lanes import (
    EndpointSession,
    Lane,
    LaneRegistry,
    MessageBus,
    endpoint_session,
)


class Deckr:
    def __init__(
        self,
        *,
        lane_contracts: MessageContractRegistry | Sequence[MessageContract] = (),
        lanes: Sequence[str] = (),
        message_bus: MessageBus | None = None,
        restart: VerifiedRestart | None = None,
        session_reporter: Callable[[EndpointSession], Awaitable[None]] | None = None,
    ) -> None:
        self._restart = restart
        self._session_reporter = session_reporter
        self._endpoint_sessions: dict[int, EndpointSession] = {}
        self._lane_contracts = self._build_lane_contracts(
            lane_contracts,
            lanes=lanes,
        )
        self._message_bus = message_bus or NatsSubstrate(
            lane_contracts=self._lane_contracts
        )
        self._lanes = LaneRegistry.from_names(
            tuple(sorted(set(CORE_LANE_NAMES) | set(lanes))),
            message_contracts=self._lane_contracts,
        )
        self._task_group_cm: AbstractAsyncContextManager[anyio.abc.TaskGroup] | None = (
            None
        )
        self._task_group: anyio.abc.TaskGroup | None = None
        self._beacon: Beacon | None = None
        self._concord: Concord | None = None
        self._hardware: HardwareRuntime | None = None
        self._service_view_stores: dict[str, tuple[ServiceViewStore, int]] = {}

    @property
    def lane_contracts(self) -> MessageContractRegistry:
        return self._lane_contracts

    @property
    def lanes(self) -> LaneRegistry:
        return self._lanes

    @property
    def is_running(self) -> bool:
        return self._task_group is not None

    def lane(self, name: str) -> Lane:
        return self._lanes.require(name)

    @property
    def endpoint_sessions(self) -> tuple[EndpointSession, ...]:
        """Process-local sessions for supervisor diagnostics; not authority."""
        return tuple(self._endpoint_sessions.values())

    @asynccontextmanager
    async def endpoint(
        self,
        address: str | EndpointAddress,
        *,
        session_id: str | None = None,
        metadata: Mapping[str, str] | None = None,
    ) -> AsyncIterator[EndpointSession]:
        if len(self._endpoint_sessions) >= 256:
            raise RuntimeError("Deckr endpoint session limit reached")
        session = endpoint_session(
            address=address,
            session_id=session_id,
            metadata=metadata,
            message_bus=self._message_bus,
        )
        self._endpoint_sessions[id(session)] = session
        try:
            await self._prepare_restart_endpoint(session)
            if self._session_reporter is not None:
                await self._session_reporter(session)
            yield session
        finally:
            self._endpoint_sessions.pop(id(session), None)
            await session.aclose()

    async def prepare_restart(self) -> None:
        """Confirm cleanup for all named predecessors, including removed endpoints.

        Hosts call this before acknowledging the handoff or starting components.
        No temporary session is exposed or granted authority by this cleanup.
        """
        if self._restart is None:
            return
        for address in sorted({row[0] for row in self._restart.participants}):
            session = endpoint_session(
                address=address,
                session_id=None,
                metadata=None,
                message_bus=self._message_bus,
            )
            try:
                await self._prepare_restart_endpoint(session)
            finally:
                await session.aclose()

    async def _prepare_restart_endpoint(self, session: EndpointSession) -> None:
        if self._restart is None:
            return
        delay = 0.1
        while True:
            try:
                with anyio.fail_after(5):
                    await self.concord.bootstrap_owner(session)
                    await self.beacon.cleanup_restart(self._restart, session.address)
                return
            except (
                TimeoutError,
                ConcordUnavailable,
                ConcordConflict,
                KvUnavailable,
                KvConflict,
            ):
                await anyio.sleep(delay)
                delay = min(delay * 2, 5)

    @property
    def beacon(self) -> Beacon:
        if self._beacon is None:
            raise RuntimeError("Deckr runtime does not provide Beacon")
        return self._beacon

    @property
    def concord(self) -> Concord:
        if self._concord is None:
            raise RuntimeError("Deckr runtime does not provide Concord")
        return self._concord

    def kv_bucket(self, policy: KvBucketPolicy) -> JsonKvBucket:
        if policy.bucket in RESERVED_AUTHORITY_BUCKET_POLICIES:
            raise ValueError(
                f"KV bucket {policy.bucket!r} is reserved for a typed Deckr "
                "authority-store capability"
            )
        return self._raw_kv_bucket(policy)

    def _raw_kv_bucket(self, policy: KvBucketPolicy) -> JsonKvBucket:
        kv_bucket = getattr(self._message_bus, "kv_bucket", None)
        if kv_bucket is None:
            raise RuntimeError("Deckr message bus does not provide NATS KV buckets")
        return kv_bucket(policy)

    def _concord_maintenance_stores(
        self,
    ) -> ConcordMaintenanceStores[JsonKvBucket]:
        return concord_maintenance_stores(self._raw_kv_bucket)

    @asynccontextmanager
    async def open_service_view_store(
        self, store_name: str
    ) -> AsyncIterator[ServiceViewStore]:
        """Share a retained service view watch until the last component exits."""
        from deckr.services import ServiceViewStore

        if self._task_group is None:
            raise RuntimeError("Deckr runtime is not running")
        # Acquire and release without a checkpoint. Only teardown needs to
        # await, after removing the last reference from the running host.
        shared = self._service_view_stores.get(store_name)
        if shared is None:
            policy = KvBucketPolicy(
                bucket=store_name,
                ttl_seconds=None,
                description=f"Deckr service view {store_name}",
            )
            store = ServiceViewStore(bucket=self.kv_bucket(policy))
            store.start(self._task_group)
            users = 0
        else:
            store, users = shared
        self._service_view_stores[store_name] = (store, users + 1)
        try:
            await store.wait_current()
            yield store
        finally:
            _, users = self._service_view_stores[store_name]
            if users > 1:
                self._service_view_stores[store_name] = (store, users - 1)
            else:
                del self._service_view_stores[store_name]
                with anyio.CancelScope(shield=True):
                    await store.aclose()

    @asynccontextmanager
    async def services(
        self,
        endpoint: EndpointSession,
    ) -> AsyncIterator[DeckrServices]:
        self.lane(SERVICES_LANE)
        if self._task_group is None:
            raise RuntimeError("Deckr runtime is not running")
        if self._beacon is None or self._concord is None:
            raise RuntimeError("Deckr runtime does not provide service-use support")

        from deckr.services import DeckrServices

        services = DeckrServices(
            endpoint=endpoint,
            beacon=self._beacon,
            concord=self._concord,
            task_group=self._task_group,
            kv_bucket_for=self.kv_bucket,
        )
        try:
            yield services
        finally:
            await services.aclose()

    def service_provider(
        self,
        endpoint: EndpointSession,
        protocol: ServiceProtocol,
        *,
        service_id: str,
        backend_status: ServiceBackendStatus | str | None = None,
        diagnostics: Mapping[str, object] | None = None,
        labels: Mapping[str, str] | None = None,
    ) -> ServiceProvider:
        """Return the canonical provider-owned service lifecycle context."""

        if self._beacon is None or self._concord is None:
            raise RuntimeError("Deckr runtime does not provide service support")
        from deckr.services import ServiceBackendStatus, ServiceProvider

        return ServiceProvider(
            endpoint=endpoint,
            beacon=self._beacon,
            concord=self._concord,
            protocol=protocol,
            service_id=service_id,
            backend_status=(
                ServiceBackendStatus.AVAILABLE
                if backend_status is None
                else ServiceBackendStatus(backend_status)
            ),
            diagnostics=diagnostics,
            labels=labels,
        )

    def hardware(self, endpoint: EndpointSession) -> DeckrHardware:
        """Create an endpoint-owned client using this runtime's shared directory."""
        if self._task_group is None or self._beacon is None or self._concord is None:
            raise RuntimeError("Deckr runtime does not provide hardware support")
        if self._hardware is None:
            from deckr.hardware.client_runtime import HardwareRuntime

            self._hardware = HardwareRuntime(
                self._beacon, self._concord, self._task_group
            )
        return self._hardware.client(endpoint)

    def hardware_manager(
        self,
        endpoint: EndpointSession,
        *,
        manager_id: str,
        devices: Mapping[str, DeviceDescriptor] | None = None,
        labels: Mapping[str, str] | None = None,
        command_handler=None,
        reset_handler=None,
    ) -> HardwareManagerContext:
        """Own hardware claim bootstrap, discovery, subscriptions, and cleanup."""

        if self._task_group is None or self._beacon is None or self._concord is None:
            raise RuntimeError("Deckr runtime does not provide hardware support")
        from deckr.hardware import HardwareManagerContext, HardwareManagerRuntime

        runtime = HardwareManagerRuntime(
            endpoint=endpoint,
            beacon=self._beacon,
            concord=self._concord,
            manager_id=manager_id,
            initial_devices=devices,
            labels=labels,
            command_handler=command_handler,
            reset_handler=reset_handler,
        )
        return HardwareManagerContext(runtime, task_group=self._task_group)

    async def __aenter__(self) -> Deckr:
        if self._task_group is not None:
            raise RuntimeError("Deckr runtime is already running")
        connect = getattr(self._message_bus, "connect", None)
        if connect is not None:
            await connect()
        self._task_group_cm = anyio.create_task_group()
        self._task_group = await self._task_group_cm.__aenter__()
        start = getattr(self._message_bus, "start", None)
        if start is not None:
            start(self._task_group)
        kv_bucket = getattr(self._message_bus, "kv_bucket", None)
        if kv_bucket is not None:
            self._beacon = Beacon(kv_bucket(BEACON_ADVERTISEMENT_STORE_POLICY))
            self._beacon.start(self._task_group)
            self._concord = Concord(
                kv_bucket(CONCORD_CONTRACT_BUCKET_POLICY),
                kv_bucket(CONCORD_TOKEN_BUCKET_POLICY),
                restart=self._restart,
            )
            self._concord.start(self._task_group)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        result = None
        cleanup_errors: list[BaseException] = []

        if self._task_group is not None:
            self._task_group.cancel_scope.shield = True
            if self._hardware is not None:
                try:
                    await self._hardware.aclose()
                except BaseException as err:
                    cleanup_errors.append(err)
            if self._beacon is not None:
                try:
                    await self._beacon.aclose()
                except BaseException as err:
                    cleanup_errors.append(err)
            if self._concord is not None:
                try:
                    await self._concord.aclose()
                except BaseException as err:
                    cleanup_errors.append(err)
            self._task_group.cancel_scope.cancel()
            if self._task_group_cm is not None:
                try:
                    result = await self._task_group_cm.__aexit__(
                        exc_type,
                        exc,
                        traceback,
                    )
                except BaseException as err:
                    cleanup_errors.append(err)
        else:
            with anyio.CancelScope(shield=True):
                if self._beacon is not None:
                    try:
                        await self._beacon.aclose()
                    except BaseException as err:
                        cleanup_errors.append(err)
                if self._concord is not None:
                    try:
                        await self._concord.aclose()
                    except BaseException as err:
                        cleanup_errors.append(err)

        with anyio.CancelScope(shield=True):
            try:
                aclose = getattr(self._message_bus, "aclose", None)
                if aclose is not None:
                    try:
                        await aclose()
                    except BaseException as err:
                        cleanup_errors.append(err)
            finally:
                self._hardware = None
                self._beacon = None
                self._concord = None
                self._task_group = None
                self._task_group_cm = None

        if len(cleanup_errors) == 1:
            raise cleanup_errors[0]
        if cleanup_errors:
            raise BaseExceptionGroup("Deckr runtime cleanup failed", cleanup_errors)
        return result

    @staticmethod
    def _build_lane_contracts(
        lane_contracts: MessageContractRegistry | Sequence[MessageContract],
        *,
        lanes: Sequence[str],
    ) -> MessageContractRegistry:
        contracts = dict(CORE_LANE_CONTRACTS)
        if isinstance(lane_contracts, MessageContractRegistry):
            provided = tuple(lane_contracts.contracts.values())
        else:
            provided = tuple(lane_contracts)

        for contract in provided:
            if contract.lane in CORE_LANE_CONTRACTS:
                if CORE_LANE_CONTRACTS[contract.lane] != contract:
                    raise ValueError(
                        f"Deckr lane contract input must not override "
                        f"core lane contract {contract.lane!r}"
                    )
                continue
            existing = contracts.get(contract.lane)
            if existing is not None and existing != contract:
                raise ValueError(
                    f"Duplicate lane contract {contract.lane!r} declarations "
                    "must be identical"
                )
            contracts[contract.lane] = existing or contract

        extension_lanes = set(lanes) - set(CORE_LANE_NAMES)
        missing_contracts = sorted(
            lane for lane in extension_lanes if lane not in contracts
        )
        if missing_contracts:
            names = ", ".join(repr(lane) for lane in missing_contracts)
            raise ValueError(f"Extension lane(s) require lane contracts: {names}")

        unlisted_contracts = sorted(
            lane
            for lane in contracts
            if lane not in CORE_LANE_CONTRACTS and lane not in lanes
        )
        if unlisted_contracts:
            names = ", ".join(repr(lane) for lane in unlisted_contracts)
            raise ValueError(
                f"Extension lane contract(s) require explicit lanes: {names}"
            )

        from deckr.bindings.messages import with_deckr_body_codec

        return MessageContractRegistry(
            with_deckr_body_codec(contract) for contract in contracts.values()
        )
