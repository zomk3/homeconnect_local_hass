"""Tests for the Coordinator connection state."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, Mock

import pytest
from custom_components import homeconnect_ws
from custom_components.homeconnect_ws.const import MAX_RECONECT_TIME, VALUE_LOAD_ATTEMPTS
from homeassistant.const import STATE_UNAVAILABLE
from homeassistant.util import dt as dt_util
from homeconnect_websocket import (
    CodeResponsError,
    ConnectionState,
    DisconnectedError,
    Message,
)
from homeconnect_websocket.testutils import MockAppliance
from pytest_homeassistant_custom_component.common import async_fire_time_changed

from . import setup_config_entry
from .const import CONFIG_ENTRIES, DEVICE_DESCRIPTION

if TYPE_CHECKING:
    from homeassistant.core import HomeAssistant

ENTITY_ID = "sensor.fake_brand_homeappliance_sensor"
VALUES = Message(data=[{"uid": 102, "value": 42}, {"uid": 99999, "value": 1}])


class ApplianceConnection:
    """Control the connection of a mocked Appliance."""

    def __init__(self, hass: HomeAssistant, appliance: MockAppliance) -> None:
        """Init."""
        self.hass = hass
        self.session = appliance.session
        self.sleep = AsyncMock()

    @property
    def coordinator(self) -> homeconnect_ws.coordinator.HomeConnectCoordinator:
        """The Coordinator."""
        return CONFIG_ENTRIES[0].runtime_data.coordinator

    async def event(self, state: ConnectionState) -> None:
        """Report a connection state."""
        self.session.connection_state = state
        await self.coordinator._connection_state_callback(state)
        await self.hass.async_block_till_done(wait_background_tasks=True)

    async def grace_time_over(self) -> None:
        """Let the grace time expire."""
        async_fire_time_changed(
            self.hass, dt_util.utcnow() + timedelta(seconds=MAX_RECONECT_TIME + 1)
        )
        await self.hass.async_block_till_done()


@pytest.fixture
async def connection(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    patch_entity_description: None,
) -> ApplianceConnection:
    """Set up the integration with a Session that is connected but did not load values yet."""
    appliance = MockAppliance(DEVICE_DESCRIPTION, "host", "mock_app", "mock_app_id", "PSK_KEY")
    appliance.session.connection_state = ConnectionState.CONNECTED
    appliance.session.send_sync.return_value = VALUES
    connection = ApplianceConnection(hass, appliance)
    monkeypatch.setattr(homeconnect_ws.coordinator, "HomeAppliance", Mock(return_value=appliance))
    monkeypatch.setattr(homeconnect_ws.coordinator, "asyncio", Mock(sleep=connection.sleep))
    assert await setup_config_entry(hass, CONFIG_ENTRIES[0])
    await hass.async_block_till_done(wait_background_tasks=True)
    return connection


async def test_unavailable_until_values_loaded(
    hass: HomeAssistant, connection: ApplianceConnection
) -> None:
    """Test entities are only available after the Appliance sent its values."""
    assert connection.coordinator.connected is False
    assert hass.states.get(ENTITY_ID).state == STATE_UNAVAILABLE

    await connection.event(ConnectionState.CONNECTED)

    assert [call.args[0].resource for call in connection.session.send_sync.await_args_list] == [
        "/ro/allDescriptionChanges",
        "/ro/allMandatoryValues",
    ]
    assert connection.coordinator.connected is True
    assert hass.states.get(ENTITY_ID).state == "42"


async def test_no_grace_time_before_values_loaded(
    hass: HomeAssistant, connection: ApplianceConnection
) -> None:
    """Test a connection lost before values were loaded does not make entities available."""
    connection.session.send_sync.side_effect = DisconnectedError
    connection.sleep.side_effect = lambda _: setattr(connection.session, "connected", False)
    await connection.event(ConnectionState.CONNECTED)
    assert connection.coordinator.connected is False

    await connection.event(ConnectionState.RECONNECTING)
    assert connection.coordinator.connected is False
    assert hass.states.get(ENTITY_ID).state == STATE_UNAVAILABLE


async def test_values_loaded_on_retry(connection: ApplianceConnection) -> None:
    """Test loading values is retried while the Session is connected."""
    connection.session.send_sync.side_effect = [TimeoutError, TimeoutError, VALUES, VALUES]
    await connection.event(ConnectionState.CONNECTED)

    assert connection.session.send_sync.await_count == 4
    connection.sleep.assert_awaited_once()
    assert connection.coordinator.connected is True


async def test_description_changes_not_required(connection: ApplianceConnection) -> None:
    """Test values are loaded if the description changes can't be loaded."""
    connection.session.send_sync.side_effect = [TimeoutError, VALUES]
    await connection.event(ConnectionState.CONNECTED)
    assert connection.coordinator.connected is True


async def test_code_response(connection: ApplianceConnection) -> None:
    """Test an Appliance that answers with an error code is available."""
    connection.session.send_sync.side_effect = CodeResponsError(404, "/ro/allMandatoryValues")
    await connection.event(ConnectionState.CONNECTED)
    assert connection.coordinator.connected is True


async def test_no_values_on_stable_connection(
    connection: ApplianceConnection, caplog: pytest.LogCaptureFixture
) -> None:
    """Test an Appliance that stays connected but never sends values becomes available."""
    connection.session.send_sync.side_effect = TimeoutError
    await connection.event(ConnectionState.CONNECTED)

    assert connection.session.send_sync.await_count == VALUE_LOAD_ATTEMPTS * 2
    assert connection.coordinator.connected is True
    assert "did not send its values" in caplog.text


async def test_invalid_values(
    connection: ApplianceConnection, caplog: pytest.LogCaptureFixture
) -> None:
    """Test an invalid response does not break the Coordinator."""
    connection.session.send_sync.side_effect = [VALUES, Message(data=[{}]), VALUES, VALUES]
    await connection.event(ConnectionState.CONNECTED)
    assert connection.coordinator.connected is True
    assert "Failed to load values" in caplog.text


async def test_grace_time(hass: HomeAssistant, connection: ApplianceConnection) -> None:
    """Test short connection losses are hidden, longer ones are not."""
    await connection.event(ConnectionState.CONNECTED)
    await connection.event(ConnectionState.RECONNECTING)
    assert connection.coordinator.connected is True

    await connection.event(ConnectionState.CONNECTED)
    await connection.grace_time_over()
    assert connection.coordinator.connected is True

    await connection.event(ConnectionState.RECONNECTING)
    await connection.grace_time_over()
    assert connection.coordinator.connected is False
    assert hass.states.get(ENTITY_ID).state == STATE_UNAVAILABLE


@pytest.mark.parametrize("state", [ConnectionState.CLOSED, ConnectionState.ABNORMAL_CLOSURE])
async def test_closed(connection: ApplianceConnection, state: ConnectionState) -> None:
    """Test the Appliance is disconnected without grace time if the Session is closed."""
    await connection.event(ConnectionState.CONNECTED)
    await connection.event(ConnectionState.RECONNECTING)
    await connection.event(state)
    assert connection.coordinator.connected is False


async def test_failed_reconnect_attempt(connection: ApplianceConnection) -> None:
    """Test a failed reconnect attempt doesn't start a new grace time."""
    await connection.event(ConnectionState.CONNECTED)
    await connection.event(ConnectionState.RECONNECTING)
    await connection.grace_time_over()

    await connection.event(ConnectionState.HANDSHAKE)
    await connection.event(ConnectionState.RECONNECTING)
    assert connection.coordinator.connected is False


async def test_silent_reconnect(connection: ApplianceConnection) -> None:
    """Test an Appliance that stops answering after the handshake gets no new grace time."""
    await connection.event(ConnectionState.CONNECTED)
    await connection.event(ConnectionState.RECONNECTING)

    # Reconnected, but the Appliance does not answer until the connection is lost again
    connection.session.send_sync.side_effect = TimeoutError
    connection.sleep.side_effect = lambda _: setattr(connection.session, "connected", False)
    await connection.event(ConnectionState.CONNECTED)
    await connection.event(ConnectionState.RECONNECTING)
    assert connection.coordinator.connected is True

    # The grace time of the first connection loss is over
    await connection.grace_time_over()
    assert connection.coordinator.connected is False

    # Old values are not shown for another silent connection
    await connection.event(ConnectionState.CONNECTED)
    connection.session.connection_state = ConnectionState.CONNECTED
    assert connection.coordinator.connected is False

    connection.session.send_sync.side_effect = None
    await connection.event(ConnectionState.CONNECTED)
    assert connection.coordinator.connected is True


async def test_late_connected_event(connection: ApplianceConnection) -> None:
    """Test a CONNECTED event arriving after the connection was lost is ignored."""
    await connection.event(ConnectionState.CONNECTED)
    await connection.event(ConnectionState.RECONNECTING)
    connection.session.send_sync.reset_mock()

    await connection.coordinator._connection_state_callback(ConnectionState.CONNECTED)
    await connection.hass.async_block_till_done(wait_background_tasks=True)
    connection.session.send_sync.assert_not_awaited()
    assert connection.coordinator.connected is True

    await connection.grace_time_over()
    assert connection.coordinator.connected is False


async def test_connection_lost_while_loading(
    hass: HomeAssistant, connection: ApplianceConnection
) -> None:
    """Test loading values is cancelled if the connection is lost."""
    loading = hass.loop.create_future()

    async def send_sync(_: Message) -> Message:
        return await loading

    connection.session.send_sync.side_effect = send_sync
    connection.session.connection_state = ConnectionState.CONNECTED
    await connection.coordinator._connection_state_callback(ConnectionState.CONNECTED)
    await hass.async_block_till_done()

    await connection.event(ConnectionState.RECONNECTING)
    if not loading.done():
        loading.set_result(VALUES)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert connection.coordinator.connected is False
