"""Service countdown, report time, alarm, subscription, last trip and air purifier.

Wire layouts below were taken from the official app and checked against the
live service: exterior field 15 is the alarm, a car that never ran the air
purifier answers GetPreCleaning with no data, and the trip journal returns
distance in metres, fuel in litres and times in epoch milliseconds.
"""
import importlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import grpc
import pytest
from homeassistant.core import valid_entity_id
from homeassistant.helpers.entity import EntityCategory

from custom_components.volvooncall_cn import metaMap, sensor, switch, vehicle_attributes
from custom_components.volvooncall_cn.sensor import VolvoSensor
from custom_components.volvooncall_cn.volvooncall_cn import (
    DOMAIN,
    TRIP_REFRESH_INTERVAL,
    Vehicle,
    VehicleAPI,
    format_trip_address,
    summarize_trip,
)
from custom_components.volvooncall_cn.proto.exterior_pb2 import (
    AlarmStatus,
    ExteriorStatus,
    GetExteriorResp,
    LockStatus,
    OpenStatus,
    TimeStamp as ExteriorTimeStamp,
)
from custom_components.volvooncall_cn.proto.health_pb2 import (
    GetHealthResp,
    HealthStatus,
    TimeStamp as HealthTimeStamp,
)
from custom_components.volvooncall_cn.proto.invocation_pb2 import (
    PreCleaningReq,
    invocationCommResp,
    invocationData,
    invocationStatus,
)
from custom_components.volvooncall_cn.proto.precleaning_pb2 import (
    GetPreCleaningResp,
    PreCleaningRunningStatus,
    PreCleaningStartReason,
    PreCleaningStatus,
    TimeStamp as PreCleaningTimeStamp,
)
from custom_components.volvooncall_cn.proto.voc_subscriptions_pb2 import (
    GetPremiumSubscriptionResp,
    PremiumSubscription,
    TimeStamp as SubscriptionTimeStamp,
)

from .test_stale_data import VIN, FakeApi

CLOSED = OpenStatus.OPEN_STATUS_CLOSED
# 2026-12-11 05:15:45 UTC, the car's last report in the live probe
REPORTED = 1796966145
COMPONENT = Path(__file__).parent.parent / "custom_components" / "volvooncall_cn"


def utc(seconds):
    return datetime.fromtimestamp(seconds, tz=timezone.utc)


def exterior(alarm=AlarmStatus.ALARM_STATUS_IDLE, reported=REPORTED):
    return GetExteriorResp(vin=VIN, data=ExteriorStatus(
        timestamp=ExteriorTimeStamp(seconds=reported),
        central_lock=LockStatus.LOCK_STATUS_LOCKED,
        front_left_door=CLOSED, front_right_door=CLOSED,
        rear_left_door=CLOSED, rear_right_door=CLOSED,
        front_left_window=CLOSED, front_right_window=CLOSED,
        rear_left_window=CLOSED, rear_right_window=CLOSED,
        hood=CLOSED, tailgate=CLOSED, sunroof=CLOSED,
        alarm=alarm,
    ))


def health(days=90, km=6418, hours=325, reported=REPORTED - 60):
    return GetHealthResp(vin=VIN, data=HealthStatus(
        timestamp=HealthTimeStamp(seconds=reported),
        days_to_service=days, distance_to_service_km=km, engine_hours_to_service=hours,
        service_warning=1,
    ))


def subscription(end=1809388800):
    return GetPremiumSubscriptionResp(subscription=PremiumSubscription(
        vin=VIN, type="PREMIUM_2013",
        start=SubscriptionTimeStamp(seconds=1578528000),
        end=SubscriptionTimeStamp(seconds=end),
    ))


def position(street, number):
    return {
        "city": "测试市", "region": "测试区", "iso2CountryCode": "CHN",
        "latitude": 30.0, "longitude": 120.0, "postalCode": "",
        "streetAddress": f"{street} {number}", "streetName": street, "streetNumber": number,
    }


def leg(start_ms, minutes, metres, litres, start=("起点路", "1号"), end=("终点路", "2号")):
    return {
        "distance": metres, "fuelConsumption": litres,
        "electricalConsumption": 0, "electricalRegeneration": 0,
        "startOdometer": 83051000, "endOdometer": 83051000 + metres,
        "startTime": start_ms, "endTime": start_ms + minutes * 60_000,
        "startPosition": position(*start), "endPosition": position(*end),
    }


TRIP_START_MS = 1796964601000
ONE_TRIP = {"id": "trip-1", "category": "UNASSIGNED", "name": "", "userNotes": "", "trip": None,
            "tripDetails": [leg(TRIP_START_MS, 18, 3429, 0.654939)]}


def full_api():
    api = FakeApi()
    api.responses.update({
        "get_exterior": exterior(),
        "get_health": health(),
        "get_pre_cleaning": GetPreCleaningResp(vin=VIN),
        "get_premium_subscription": subscription(),
        "get_trips": [ONE_TRIP],
    })
    return api


class RpcError(grpc.RpcError):
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code

    def __str__(self):
        return f"<RpcError {self._code}>"


# =============================================================================
# Wire layout
# =============================================================================

def varint(value):
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def field(number, value):
    """Encode a varint field, or a nested message given as bytes."""
    if isinstance(value, bytes):
        return varint(number << 3 | 2) + varint(len(value)) + value
    return varint(number << 3) + varint(value)


def test_exterior_field_15_is_the_alarm():
    assert ExteriorStatus.FromString(field(15, 1)).alarm == AlarmStatus.ALARM_STATUS_IDLE
    assert ExteriorStatus.FromString(field(15, 2)).alarm == AlarmStatus.ALARM_STATUS_TRIGGERED


def test_pre_cleaning_status_layout():
    # As the service sent it while the purifier ran: ON, started remotely, 5 min left.
    raw = (field(4, field(1, 1797246364)) + field(5, field(1, 1797246664))
           + field(6, 1) + field(7, 1) + field(11, 5))
    resp = GetPreCleaningResp.FromString(field(2, VIN.encode()) + field(3, raw))
    assert resp.data.running_status == PreCleaningRunningStatus.PRE_CLEANING_RUNNING_STATUS_ON
    assert resp.data.start_reason == PreCleaningStartReason.PRE_CLEANING_START_REASON_REMOTE
    assert resp.data.runtime_left_minutes == 5
    assert resp.data.ending_at.seconds == 1797246664


def test_subscription_layout():
    raw = field(1, field(1, VIN.encode()) + field(2, b"PREMIUM_2013")
                + field(3, field(1, 1578528000)) + field(4, field(1, 1809388800)))
    sub = GetPremiumSubscriptionResp.FromString(raw).subscription
    assert (sub.type, sub.start.seconds, sub.end.seconds) == ("PREMIUM_2013", 1578528000, 1809388800)


def test_pre_cleaning_request_layout():
    assert PreCleaningReq.FromString(field(1, field(1, VIN.encode())) + field(2, 1)).start is True


# =============================================================================
# Trip journal
# =============================================================================

def test_summarize_single_trip():
    trip = summarize_trip(ONE_TRIP)
    assert trip["last_trip_id"] == "trip-1"
    assert trip["last_trip_distance"] == 3.4
    assert trip["last_trip_fuel"] == 0.65
    assert trip["last_trip_average_consumption"] == 19.1
    assert trip["last_trip_duration"] == 18
    assert trip["last_trip_start_time"] == utc(TRIP_START_MS / 1000)
    assert trip["last_trip_end_time"] == utc(TRIP_START_MS / 1000 + 18 * 60)
    assert trip["last_trip_start_address"] == "测试市测试区起点路 1号"
    assert trip["last_trip_end_address"] == "测试市测试区终点路 2号"


def test_summarize_merged_trip_adds_up_its_legs():
    later = TRIP_START_MS + 3_600_000
    trip = summarize_trip({"id": "merged", "tripDetails": [
        leg(later, 20, 15000, 1.5, start=("中途路", "3号"), end=("终点路", "4号")),
        leg(TRIP_START_MS, 10, 5000, 0.5, start=("起点路", "1号"), end=("中途路", "3号")),
    ]})
    assert trip["last_trip_distance"] == 20.0
    assert trip["last_trip_fuel"] == 2.0
    assert trip["last_trip_average_consumption"] == 10.0
    # Driving time only, not the hour parked between the legs
    assert trip["last_trip_duration"] == 30
    assert trip["last_trip_start_time"] == utc(TRIP_START_MS / 1000)
    assert trip["last_trip_end_time"] == utc(later / 1000 + 20 * 60)
    assert trip["last_trip_start_address"].endswith("起点路 1号")
    assert trip["last_trip_end_address"].endswith("终点路 4号")


def test_summarize_trip_without_legs():
    assert summarize_trip({"id": "x", "tripDetails": []}) is None
    assert summarize_trip({"id": "x", "tripDetails": None}) is None


def test_zero_distance_trip_has_no_average():
    trip = summarize_trip({"id": "x", "tripDetails": [leg(TRIP_START_MS, 2, 0, 0.01)]})
    assert trip["last_trip_average_consumption"] is None


def test_format_trip_address():
    assert format_trip_address(None) is None
    assert format_trip_address({}) is None
    # Street name and number stand in when there is no street address
    assert format_trip_address({"city": "测试市", "streetName": "测试路", "streetNumber": "5号"}) == "测试市测试路5号"
    # A region equal to the city is not repeated
    assert format_trip_address({"city": "测试市", "region": "测试市", "streetAddress": "测试路 1号"}) == "测试市测试路 1号"


async def test_get_trips_request():
    response = MagicMock()
    response.raise_for_status = MagicMock()
    response.json = AsyncMock(return_value={"meta": None, "trips": [ONE_TRIP]})
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=response)
    context.__aexit__ = AsyncMock(return_value=False)
    session = MagicMock()
    session.get = MagicMock(return_value=context)

    api = VehicleAPI(session=session, username="u", password="p")
    api._vocapi_access_token = "token-value "

    trips = await api.get_trips(VIN, quantity=1)

    assert trips == [ONE_TRIP]
    url = session.get.call_args.args[0]
    kwargs = session.get.call_args.kwargs
    assert url == f"https://cepmobtoken.lbs.prod.c3.volvocars.com.cn/journallog-trip-api/vehicles/{VIN}/trips"
    assert kwargs["headers"]["Authorization"] == "Bearer token-value"
    assert kwargs["params"] == {"quantity": "1", "tripsWithoutLocations": "INCLUDE"}


# =============================================================================
# Vehicle
# =============================================================================

async def test_poll_reads_the_new_values():
    vehicle = Vehicle(VIN, full_api(), isAaos=False)
    await vehicle.update()

    assert vehicle.days_to_service == 90
    assert vehicle.distance_to_service == 6418
    assert vehicle.engine_hours_to_service == 325
    assert vehicle.alarm_triggered is False
    # The newest of the per-source report times
    assert vehicle.last_report_time == utc(REPORTED)
    assert vehicle.subscription_type == "PREMIUM_2013"
    assert vehicle.subscription_start == utc(1578528000)
    assert vehicle.subscription_end == utc(1809388800)
    assert vehicle.last_trip_distance == 3.4
    assert vehicle.last_trip_end_address == "测试市测试区终点路 2号"
    assert vehicle.pre_cleaning_supported is True
    assert vehicle.pre_cleaning_running is False
    assert vehicle.connection_status == "Connected"


@pytest.mark.parametrize(
    ("alarm", "expected"),
    [
        (AlarmStatus.ALARM_STATUS_IDLE, False),
        (AlarmStatus.ALARM_STATUS_TRIGGERED, True),
        (AlarmStatus.ALARM_STATUS_UNSPECIFIED, None),
    ],
)
async def test_alarm_state(alarm, expected):
    api = full_api()
    api.responses["get_exterior"] = exterior(alarm=alarm)
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()
    assert vehicle.alarm_triggered is expected


async def test_empty_health_keeps_the_service_countdown():
    api = full_api()
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    api.responses["get_health"] = GetHealthResp(vin=VIN, data=HealthStatus())
    await vehicle.update()

    assert vehicle.days_to_service == 90
    assert vehicle.distance_to_service == 6418


async def test_report_time_is_none_until_reported():
    api = FakeApi()  # the stale-data fixtures carry no timestamps
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()
    assert vehicle.last_report_time is None


def pre_cleaning(running_status, ending_in, minutes_left=5):
    now = datetime.now(timezone.utc)
    return GetPreCleaningResp(vin=VIN, data=PreCleaningStatus(
        started_at=PreCleaningTimeStamp(seconds=int((now - timedelta(minutes=1)).timestamp())),
        ending_at=PreCleaningTimeStamp(seconds=int((now + ending_in).timestamp())),
        running_status=running_status,
        start_reason=PreCleaningStartReason.PRE_CLEANING_START_REASON_REMOTE,
        runtime_left_minutes=minutes_left,
    ))


async def test_pre_cleaning_running():
    api = full_api()
    api.responses["get_pre_cleaning"] = pre_cleaning(
        PreCleaningRunningStatus.PRE_CLEANING_RUNNING_STATUS_ON, timedelta(minutes=4))
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    assert vehicle.pre_cleaning_running is True
    assert vehicle.pre_cleaning_runtime_left == 5
    assert vehicle.pre_cleaning_start_reason == "remote"
    assert vehicle.pre_cleaning_ending_at > datetime.now(timezone.utc)


async def test_pre_cleaning_on_past_its_end_is_off():
    api = full_api()
    api.responses["get_pre_cleaning"] = pre_cleaning(
        PreCleaningRunningStatus.PRE_CLEANING_RUNNING_STATUS_ON, timedelta(minutes=-1))
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    assert vehicle.pre_cleaning_running is False
    assert vehicle.pre_cleaning_runtime_left == 0


async def test_failed_pre_cleaning_read_ends_a_cycle_past_its_end():
    api = full_api()
    api.responses["get_pre_cleaning"] = pre_cleaning(
        PreCleaningRunningStatus.PRE_CLEANING_RUNNING_STATUS_ON, timedelta(minutes=4))
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()
    assert vehicle.pre_cleaning_running is True

    vehicle._cache["pre_cleaning"]["pre_cleaning_ending_at"] = datetime.now(timezone.utc) - timedelta(seconds=1)
    vehicle.pre_cleaning_ending_at = vehicle._cache["pre_cleaning"]["pre_cleaning_ending_at"]
    api.responses["get_pre_cleaning"] = Exception("StatusCode.UNAVAILABLE")
    await vehicle.update()

    assert vehicle.pre_cleaning_running is False


async def test_pre_cleaning_unsupported_stops_polling():
    api = full_api()
    api.responses["get_pre_cleaning"] = RpcError(grpc.StatusCode.UNIMPLEMENTED)
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()
    await vehicle.update()

    assert vehicle.pre_cleaning_supported is False
    assert api.calls["get_pre_cleaning"] == 1
    assert vehicle.connection_status == "Connected"


async def test_pre_cleaning_transient_failure_keeps_support_unknown():
    api = full_api()
    api.responses["get_pre_cleaning"] = RpcError(grpc.StatusCode.UNAVAILABLE)
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    assert vehicle.pre_cleaning_supported is None


async def test_slow_sources_are_not_read_every_poll():
    api = full_api()
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()
    await vehicle.update()

    assert api.calls["get_trips"] == 1
    assert api.calls["get_premium_subscription"] == 1
    assert api.calls["get_exterior"] == 2

    vehicle._next_fetch["trips"] -= TRIP_REFRESH_INTERVAL
    await vehicle.update()
    assert api.calls["get_trips"] == 2
    assert api.calls["get_premium_subscription"] == 1


async def test_failed_slow_sources_keep_values_and_retry():
    api = full_api()
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    api.responses["get_trips"] = Exception("HTTP 502")
    api.responses["get_premium_subscription"] = RpcError(grpc.StatusCode.UNAVAILABLE)
    vehicle._next_fetch.clear()
    await vehicle.update()

    assert vehicle.last_trip_distance == 3.4
    assert vehicle.subscription_end == utc(1809388800)
    # Not part of the connection status
    assert vehicle.connection_status == "Connected"
    # Retried after the short interval, not the 12-hour one
    retry_at = vehicle._next_fetch["subscription"]
    assert retry_at - datetime.now(timezone.utc) < timedelta(minutes=6)


async def test_no_trips_is_not_a_failure():
    api = full_api()
    api.responses["get_trips"] = []
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    assert vehicle.last_trip_distance is None
    assert vehicle._data_source_status["trips"] is True


async def test_subscription_without_end_is_rejected():
    api = full_api()
    api.responses["get_premium_subscription"] = GetPremiumSubscriptionResp()
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    assert vehicle.subscription_end is None
    assert vehicle._data_source_status["subscription"] is False


# =============================================================================
# Air purifier command
# =============================================================================

@pytest.mark.parametrize("start", [True, False])
async def test_pre_cleaning_command(start):
    stub = MagicMock()
    stub.PreCleaning.return_value = iter([
        invocationCommResp(data=invocationData(status=invocationStatus.SENT))])
    api = VehicleAPI(session=MagicMock(), username="u", password="p")
    with patch("custom_components.volvooncall_cn.volvooncall_cn.InvocationServiceStub", return_value=stub):
        await api.pre_cleaning_control(VIN, start)

    request = stub.PreCleaning.call_args.args[0]
    assert request.head.vin == VIN
    assert request.start is start
    assert stub.PreCleaning.call_args.kwargs["metadata"] == [("vin", VIN)]


async def test_pre_cleaning_command_reports_offline_car():
    stub = MagicMock()
    stub.PreCleaning.return_value = iter([
        invocationCommResp(data=invocationData(status=invocationStatus.CAR_OFFLINE))])
    api = VehicleAPI(session=MagicMock(), username="u", password="p")
    with patch("custom_components.volvooncall_cn.volvooncall_cn.InvocationServiceStub", return_value=stub):
        with pytest.raises(Exception, match="车辆离线"):
            await api.pre_cleaning_control(VIN, True)


# =============================================================================
# Entities
# =============================================================================

async def setup_platform(platform, vehicle):
    """Create a platform's entities the way Home Assistant does, after the first poll."""
    coordinator = MagicMock()
    coordinator.data = [vehicle]
    hass = MagicMock()
    hass.data = {DOMAIN: {"entry": coordinator}}
    entry = MagicMock()
    entry.entry_id = "entry"
    added = []
    await platform.async_setup_entry(hass, entry, added.extend)
    return added


async def setup_switches(vehicle):
    added = await setup_platform(switch, vehicle)
    return [s for s in added if s.metaMapKey == "pre_cleaning_switch"]


async def test_pre_cleaning_switch():
    api = full_api()
    api.responses["get_pre_cleaning"] = pre_cleaning(
        PreCleaningRunningStatus.PRE_CLEANING_RUNNING_STATUS_ON, timedelta(minutes=4))
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    switches = await setup_switches(vehicle)

    assert len(switches) == 1
    assert switches[0].entity_id == f"switch.{VIN.lower()}_air_purifier"
    assert switches[0].is_on is True
    attributes = switches[0].extra_state_attributes
    assert attributes["runtime_left_minutes"] == 5
    assert attributes["start_reason"] == "remote"
    datetime.fromisoformat(attributes["ending_at"])


async def test_no_pre_cleaning_switch_when_unsupported():
    api = full_api()
    api.responses["get_pre_cleaning"] = RpcError(grpc.StatusCode.UNIMPLEMENTED)
    vehicle = Vehicle(VIN, api, isAaos=False)
    await vehicle.update()

    assert await setup_switches(vehicle) == []


@pytest.mark.parametrize(
    "name", ["binary_sensor", "button", "device_tracker", "lock", "number", "sensor", "switch"])
async def test_entity_ids_are_lower_case(name):
    # Home Assistant stops accepting the upper-case VIN in entity IDs in 2027.2.
    if name == "number":
        # number.py imports propcache, which the old Home Assistant on Python 3.11 lacks.
        pytest.importorskip("propcache")
    platform = importlib.import_module(f"custom_components.volvooncall_cn.{name}")
    vehicle = Vehicle("LVYTEST0000000001", full_api(), isAaos=True)
    await vehicle.update()

    entities = await setup_platform(platform, vehicle)

    assert entities
    for entity in entities:
        assert valid_entity_id(entity.entity_id), entity.entity_id
        assert entity.entity_id.startswith(f"{entity.entity_id.split('.')[0]}.lvytest0000000001_")


async def test_sensors_show_the_first_poll():
    # After a restart the coordinator has polled once before the sensors are
    # created; they must show that poll, not unknown until the next one.
    vehicle = Vehicle(VIN, full_api(), isAaos=False)
    await vehicle.update()

    sensors = {s.metaMapKey: s for s in await setup_platform(sensor, vehicle)}

    for key, entity in sensors.items():
        if isinstance(entity, VolvoSensor):
            assert entity.native_value == vehicle.get(key), key
            assert entity.native_unit_of_measurement == metaMap[key].get("unit"), key
            assert entity.state_class == metaMap[key].get("state_class"), key
    assert sensors["days_to_service"].native_value == 90
    assert sensors["subscription_end"].extra_state_attributes["type"] == "PREMIUM_2013"
    assert sensors["connection_status"].native_value == vehicle.connection_status
    assert sensors["connection_status"].extra_state_attributes["consecutive_failures"] == 0


@pytest.mark.parametrize("key", ["connection_status", "last_report_time", "subscription_end"])
async def test_diagnostic_sensors_are_registered_as_diagnostic(key):
    # The registry takes the category when the entity is added, before any update.
    vehicle = Vehicle(VIN, full_api(), isAaos=False)
    await vehicle.update()

    sensors = {s.metaMapKey: s for s in await setup_platform(sensor, vehicle)}

    assert sensors[key].entity_category == EntityCategory.DIAGNOSTIC


async def test_sensor_follows_coordinator_updates():
    vehicle = Vehicle(VIN, full_api(), isAaos=False)
    await vehicle.update()
    sensors = {s.metaMapKey: s for s in await setup_platform(sensor, vehicle)}
    entity = sensors["days_to_service"]
    entity.async_write_ha_state = MagicMock()

    vehicle.days_to_service = 89
    entity._handle_coordinator_update()

    assert entity.native_value == 89
    entity.async_write_ha_state.assert_called_once()


async def test_entity_attributes_from_meta_map():
    vehicle = Vehicle(VIN, full_api(), isAaos=False)
    await vehicle.update()

    assert vehicle_attributes(vehicle, "subscription_end") == {
        "type": "PREMIUM_2013", "start": utc(1578528000).isoformat()}
    trip = vehicle_attributes(vehicle, "last_trip_end_time")
    assert trip["start_time"] == utc(TRIP_START_MS / 1000).isoformat()
    assert trip["start_address"] == "测试市测试区起点路 1号"


NEW_ENTITIES = {
    "sensor": ["days_to_service", "distance_to_service", "engine_hours_to_service",
               "last_report_time", "subscription_end", "last_trip_distance", "last_trip_fuel",
               "last_trip_average_consumption", "last_trip_duration", "last_trip_end_time"],
    "binary_sensor": ["alarm_triggered"],
    "switch": ["pre_cleaning_switch"],
}


@pytest.mark.parametrize("path", ["strings.json", "translations/en.json", "translations/zh-Hans.json"])
def test_new_entities_are_translated(path):
    entities = json.loads((COMPONENT / path).read_text(encoding="utf-8"))["entity"]
    for platform, keys in NEW_ENTITIES.items():
        for key in keys:
            assert key in metaMap
            assert "{nickname}" in entities[platform][key]["name"], (path, key)
