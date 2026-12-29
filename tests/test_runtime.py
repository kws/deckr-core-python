from __future__ import annotations

from inspect import signature

import anyio
import pytest

from deckr.beacon import DEFAULT_BEACON_ADVERTISEMENT_STORE_NAME
from deckr.concord import (
    DEFAULT_CONCORD_CONTRACT_BUCKET_NAME,
    DEFAULT_CONCORD_TOKEN_BUCKET_NAME,
    Concord,
)
from deckr.concord_maintenance import DEFAULT_CONCORD_MAINTENANCE_BUCKET_NAME
from deckr.contracts.lanes import (
    DEFAULT_MESSAGE_CONTRACT_REGISTRY,
    MessageContract,
    MessageContractRegistry,
)
from deckr.contracts.messages import SERVICES_LANE
from deckr.runtime import Deckr
from deckr.substrates.nats import NatsSubstrate
from deckr.substrates.supervised_nats import SupervisedNatsSubstrate
from deckr.testing.runtime import mock_deckr


class _ClosableMessageBus:
    def __init__(self) -> None:
        self.closed = False

    async def aclose(self) -> None:
        await anyio.sleep(0)
        self.closed = True


@pytest.mark.asyncio
async def test_deckr_rejects_duplicate_start() -> None:
    deckr = mock_deckr()
    assert deckr.is_running is False
    async with deckr:
        assert deckr.is_running is True
        with pytest.raises(RuntimeError, match="already running"):
            await deckr.__aenter__()
    assert deckr.is_running is False


@pytest.mark.asyncio
async def test_deckr_exit_closes_message_bus_in_cancelled_scope() -> None:
    bus = _ClosableMessageBus()
    deckr = Deckr(message_bus=bus)

    with anyio.CancelScope() as scope:
        await deckr.__aenter__()
        scope.cancel()
        await deckr.__aexit__(None, None, None)

    assert bus.closed is True
    assert deckr.is_running is False


@pytest.mark.asyncio
async def test_service_view_watch_is_shared_only_within_a_running_host() -> None:
    async with mock_deckr() as host, mock_deckr() as other:
        with pytest.raises(ValueError, match="reserved"):
            async with host.open_service_view_store(DEFAULT_CONCORD_TOKEN_BUCKET_NAME):
                pytest.fail("authority buckets must not be opened as views")
        async with host.open_service_view_store("views") as first:
            bucket = host._message_bus.kv_buckets["views"]
            async with (
                host.open_service_view_store("views") as second,
                other.open_service_view_store("views") as separate,
            ):
                assert first is second
                assert separate is not first
                assert bucket.active_watch_count == 1
            assert first.is_current()
            assert bucket.active_watch_count == 1
        assert bucket.active_watch_count == 0
        async with host.open_service_view_store("views") as fresh:
            assert fresh is not first
            assert bucket.watch_count == 2
        assert bucket.active_watch_count == 0


@pytest.mark.asyncio
async def test_host_cancellation_releases_the_shared_watch() -> None:
    with anyio.CancelScope() as scope:
        async with mock_deckr() as host, host.open_service_view_store("views"):
            bucket = host._message_bus.kv_buckets["views"]
            assert bucket.active_watch_count == 1
            scope.cancel()
            await anyio.sleep(0)
    assert bucket.active_watch_count == 0


@pytest.mark.asyncio
async def test_normal_deckr_opens_only_runtime_authority_stores() -> None:
    deckr = mock_deckr()
    buckets = deckr._message_bus.kv_buckets  # noqa: SLF001

    async with deckr:
        with anyio.fail_after(1):
            await deckr.concord.wait_current()

        assert set(buckets) == {
            DEFAULT_BEACON_ADVERTISEMENT_STORE_NAME,
            DEFAULT_CONCORD_CONTRACT_BUCKET_NAME,
            DEFAULT_CONCORD_TOKEN_BUCKET_NAME,
        }
        assert DEFAULT_CONCORD_MAINTENANCE_BUCKET_NAME not in buckets


def test_normal_concord_constructor_and_surface_have_no_maintenance() -> None:
    assert tuple(signature(Concord).parameters) == (
        "contract_bucket",
        "token_bucket",
        "restart",
    )
    for name in (
        "maintenance_bucket",
        "maintenance_cancel_contract",
        "maintenance_delete_cancelled_contract",
    ):
        assert not hasattr(Concord, name)


def test_extension_lanes_require_matching_explicit_contracts() -> None:
    lane = "acme.metrics.events"
    contract = MessageContract(
        lane=lane,
        schema_id="acme.metrics.events.v1",
        allowed_sender_families=frozenset({"acme_worker"}),
        allowed_recipient_families=frozenset({"controller"}),
    )

    with pytest.raises(ValueError, match="require lane contracts"):
        Deckr(lanes=(lane,))
    with pytest.raises(ValueError, match="require explicit lanes"):
        Deckr(lane_contracts=(contract,))

    deckr = mock_deckr(lane_contracts=(contract,), lanes=(lane,))
    assert deckr.lane(lane).name == lane
    assert deckr.lane_contracts.contract_for(lane) == contract


def test_message_contract_registry_rejects_duplicates_and_unknown_lanes() -> None:
    contract = MessageContract(lane="acme.metrics.events")

    with pytest.raises(ValueError, match="Duplicate message contract"):
        MessageContractRegistry((contract, contract))

    with pytest.raises(LookupError, match="not registered"):
        MessageContractRegistry().contract_for("acme.metrics.events")


def test_nats_substrates_expose_message_bus_contract_lookup() -> None:
    expected = DEFAULT_MESSAGE_CONTRACT_REGISTRY.contract_for(SERVICES_LANE)

    nats = NatsSubstrate(lane_contracts=DEFAULT_MESSAGE_CONTRACT_REGISTRY)
    supervised = SupervisedNatsSubstrate(
        lane_contracts=DEFAULT_MESSAGE_CONTRACT_REGISTRY
    )

    assert nats.contract_for(SERVICES_LANE) == expected
    assert supervised.contract_for(SERVICES_LANE) == expected
