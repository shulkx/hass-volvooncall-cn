import logging
import datetime
import grpc
import asyncio
from datetime import datetime as dt, timedelta, timezone
from typing import Dict, Any, Optional
import copy
from aiohttp import ClientTimeout
from .volvooncall_base import VehicleBaseAPI, gcj02towgs84
from .proto.exterior_pb2_grpc import ExteriorServiceStub
from .proto.exterior_pb2 import GetExteriorReq, GetExteriorResp, ExteriorStatus
from .proto.exterior_pb2 import AlarmStatus, LockStatus, OpenStatus
from .proto.health_pb2_grpc import HealthServiceStub
from .proto.health_pb2 import GetHealthReq, GetHealthResp, HealthStatus, ServiceWarning
from .proto.fuel_pb2_grpc import FuelServiceStub
from .proto.fuel_pb2 import GetFuelReq, GetFuelResp
from .proto.invocation_pb2_grpc import InvocationServiceStub
from .proto.invocation_pb2 import invocationHead, invocationStatus, invocationControlType, invocationCommResp
from .proto.invocation_pb2 import windowControlReq
from .proto.invocation_pb2 import EngineStartReq
from .proto.invocation_pb2 import HonkFlashReq, HonkFlashType
from .proto.invocation_pb2 import LockReq, LockType
from .proto.invocation_pb2 import UnlockReq, UnlockType
from .proto.invocation_pb2 import TailgateControlReq
from .proto.invocation_pb2 import SunroofControlReq
from .proto.invocation_pb2 import UpdateStatusReq
from .proto.invocation_pb2 import PreCleaningReq
from .proto.odometer_pb2_grpc import OdometerServiceStub
from .proto.odometer_pb2 import GetOdometerReq, GetOdometerResp
from .proto.availability_pb2_grpc import AvailabilityServiceStub
from .proto.availability_pb2 import GetAvailabilityReq, GetAvailabilityResp, AvailabilityStatus, AvailabilityReason
from .proto.dtlinternet_pb2_grpc import DtlInternetServiceStub
from .proto.dtlinternet_pb2 import StreamLastKnownLocationsReq, StreamLastKnownLocationsResp
from .proto.engineremotestart_pb2_grpc import EngineRemoteStartServiceStub
from .proto.engineremotestart_pb2 import GetEngineRemoteStartReq, GetEngineRemoteStartResp, EngineRunningStatus
from .proto.car_preferences_pb2_grpc import CarPreferencesStub
from .proto.car_preferences_pb2 import GetPreferencesReq, GetPreferencesResp
from .proto.car_preferences_pb2 import UpdatePreferencesReq, UpdatePreferencesResp, Preference
from .proto.precleaning_pb2_grpc import PreCleaningServiceStub
from .proto.precleaning_pb2 import GetPreCleaningReq, GetPreCleaningResp
from .proto.precleaning_pb2 import PreCleaningRunningStatus, PreCleaningStartReason
from .proto.voc_subscriptions_pb2_grpc import VocSubscriptionsStub
from .proto.voc_subscriptions_pb2 import GetPremiumSubscriptionReq, GetPremiumSubscriptionResp


_LOGGER = logging.getLogger(__name__)

GRPC_DIGITALVOLVO_HOST = "cepmobtoken.prod.c3.volvocars.com.cn:443"
GRPC_LBS_VOLVO_HOST = "cepmobtoken.lbs.prod.c3.volvocars.com.cn:443"
# The app reads this base URL from its cloud config at runtime. That config
# answers by source IP (outside China it names the KR or US region), so the
# China host is fixed here.
TRIP_JOURNAL_URL = "https://cepmobtoken.lbs.prod.c3.volvocars.com.cn/journallog-trip-api/vehicles/{vin}/trips"
USER_AGENT = "vca-android/5.53.1 grpc-java-okhttp/1.68.0"
MAX_RETRIES = 1
TIMEOUT = datetime.timedelta(seconds=10)
DOMAIN = "volvooncall_cn"

# Sources that change slowly are fetched less often than the scan interval
# (30 s by default). After a failure they are retried sooner.
TRIP_REFRESH_INTERVAL = timedelta(minutes=5)
SUBSCRIPTION_REFRESH_INTERVAL = timedelta(hours=12)
SLOW_SOURCE_RETRY_INTERVAL = timedelta(minutes=5)


def isWindowOpen(status) -> bool:
    return status == OpenStatus.OPEN_STATUS_OPEN or status == OpenStatus.OPEN_STATUS_AJAR


# Exterior alarm state; unspecified maps to None (unknown).
ALARM_TRIGGERED = {
    AlarmStatus.ALARM_STATUS_IDLE: False,
    AlarmStatus.ALARM_STATUS_TRIGGERED: True,
}

PRE_CLEANING_ACTIVE = (
    PreCleaningRunningStatus.PRE_CLEANING_RUNNING_STATUS_ON,
    PreCleaningRunningStatus.PRE_CLEANING_RUNNING_STATUS_PENDING,
)

PRE_CLEANING_START_REASONS = {
    PreCleaningStartReason.PRE_CLEANING_START_REASON_REMOTE: "remote",
    PreCleaningStartReason.PRE_CLEANING_START_REASON_MANUALLY_FROM_CAR: "car",
}


def timestamp_field(message, field: str) -> Optional[dt]:
    """Return a TimeStamp field as an aware datetime, or None when it is unset."""
    if not message.HasField(field):
        return None
    seconds = getattr(message, field).seconds
    if seconds <= 0:
        return None
    return dt.fromtimestamp(seconds, tz=timezone.utc)


def is_unsupported_error(err) -> bool:
    """The service has no such resource for this car (grpc 12, "RNF")."""
    code = getattr(err, "code", None)
    return callable(code) and code() == grpc.StatusCode.UNIMPLEMENTED


def format_trip_address(position) -> Optional[str]:
    """Build one line such as 上海市普陀区某路 1号 from a trip journal position."""
    if not position:
        return None
    street = position.get("streetAddress") or (
        (position.get("streetName") or "") + (position.get("streetNumber") or ""))
    parts = []
    for part in (position.get("city"), position.get("region"), street):
        if part and part not in parts:
            parts.append(part)
    return "".join(parts) or None


def summarize_trip(trip) -> Optional[Dict[str, Any]]:
    """Reduce one trip journal entry to the values the last-trip sensors show.

    A trip the user merged in the app has several legs: distance, fuel and
    driving time add up, the start comes from the first leg and the end from
    the last.
    """
    legs = [leg for leg in (trip.get("tripDetails") or [])
            if leg.get("startTime") and leg.get("endTime")]
    if not legs:
        return None
    legs.sort(key=lambda leg: leg["startTime"])
    first, last = legs[0], legs[-1]

    distance_km = sum(leg.get("distance") or 0 for leg in legs) / 1000
    fuel_l = sum(leg.get("fuelConsumption") or 0 for leg in legs)
    driving_s = sum(max(leg["endTime"] - leg["startTime"], 0) for leg in legs) / 1000

    return {
        "last_trip_id": trip.get("id"),
        "last_trip_distance": round(distance_km, 1),
        "last_trip_fuel": round(fuel_l, 2),
        "last_trip_average_consumption": (
            round(fuel_l / distance_km * 100, 1) if distance_km > 0 else None),
        "last_trip_duration": round(driving_s / 60),
        "last_trip_start_time": dt.fromtimestamp(first["startTime"] / 1000, tz=timezone.utc),
        "last_trip_end_time": dt.fromtimestamp(last["endTime"] / 1000, tz=timezone.utc),
        "last_trip_start_address": format_trip_address(first.get("startPosition")),
        "last_trip_end_address": format_trip_address(last.get("endPosition")),
    }


# Sources that count toward connection_status. engine_status (AAOS only) is
# left out because its parser cannot succeed yet, and preference only holds
# the nickname.
HEALTH_SOURCES = ("exterior", "odometer", "fuel", "availability", "location", "health")


class VolvoEmptyResponseError(Exception):
    """The service answered without usable data."""


def first_message(stream, what: str):
    """Return the first message of a gRPC server stream, or raise if it has none.

    An empty stream used to fall through as a default-constructed message, and
    its zero values (lock status unspecified, odometer 0, position 0,0) were
    then published as if the car had reported them.
    """
    for message in stream:
        return message
    raise VolvoEmptyResponseError(f"{what}: empty response stream")


def require_field(message, field: str, what: str):
    """Raise unless the response carries its payload field."""
    if not message.HasField(field):
        raise VolvoEmptyResponseError(f"{what}: response has no {field}")
    return getattr(message, field)


class VehicleAPI(VehicleBaseAPI):
    def __init__(self, session, username, password):
        super(VehicleAPI, self).__init__(session, username, password)
        self.channel = None
        self.lbs_channel = None
        self._channel_lock = asyncio.Lock()
        self._lbs_channel_lock = asyncio.Lock()

    def _metadata_callback(self, context, callback):
        token = self._vocapi_access_token.strip()
        metadata = [('authorization', f'Bearer {token}')]
        callback(metadata, None)

    async def gen_channel(self, target):
        callCreds = grpc.metadata_call_credentials(self._metadata_callback)
        sslCreds = grpc.ssl_channel_credentials()
        creds = grpc.composite_channel_credentials(sslCreds, callCreds)
        channel_options: tuple = (("grpc.primary_user_agent", USER_AGENT), ('grpc.accept_encoding', 'gzip'),)
        channel = grpc.secure_channel(target, creds, options=channel_options)
        return channel

    async def get_channel(self):
        if self.channel:
            return

        async with self._channel_lock:
            if not self.channel:
                self.channel = await self.gen_channel(GRPC_DIGITALVOLVO_HOST)

    async def get_lbs_channel(self):
        if self.lbs_channel:
            return

        async with self._lbs_channel_lock:
            if not self.lbs_channel:
                self.lbs_channel = await self.gen_channel(GRPC_LBS_VOLVO_HOST)

    def raise_invocation_fail(self, status):
        if status in [invocationStatus.SUCCESS, invocationStatus.SENT, invocationStatus.DELIVERED]:
            return
        if status == invocationStatus.CAR_OFFLINE:
            raise Exception("车辆离线或无网络")
        elif status in [invocationStatus.DELIVERY_TIMEOUT, invocationStatus.RESPONSE_TIMEOUT]:
            raise Exception("请求超时")
        elif status == invocationStatus.UNKNOWN_CAR_ERROR:
            raise Exception("车辆未知错误")
        elif status == invocationStatus.NOT_ALLOWED_PRIVACY_ENABLED:
            raise Exception("车辆隐私协议未同意")
        elif status == invocationStatus.NOT_ALLOWED_WRONG_USAGE_MODE:
            raise Exception("请求模式错误")
        elif status == invocationStatus.NOT_ALLOWED_CONFLICTING_INVOCATION:
            raise Exception("请求操作存在冲突")
        else:
            raise Exception("未知错误")

    async def get_fuel_status(self, vin) -> GetFuelResp:
        stub = FuelServiceStub(self.channel)
        req = GetFuelReq(vin=vin)
        metadata: list = [("vin", vin)]
        return first_message(
            stub.GetFuel(req, metadata=metadata, timeout=TIMEOUT.seconds), "GetFuel")

    async def get_exterior(self, vin) -> GetExteriorResp:
        stub = ExteriorServiceStub(self.channel)
        req = GetExteriorReq(vin=vin)
        metadata: list = [("vin", vin)]
        return first_message(
            stub.GetExterior(req, metadata=metadata, timeout=TIMEOUT.seconds), "GetExterior")

    async def get_health(self, vin) -> GetHealthResp:
        stub = HealthServiceStub(self.channel)
        req = GetHealthReq(vin=vin)
        metadata: list = [("vin", vin)]
        res = first_message(
            stub.GetHealth(req, metadata=metadata, timeout=TIMEOUT.seconds), "GetHealth")
        _LOGGER.debug("get_health resp")
        _LOGGER.debug(res)
        return res

    async def get_odometer(self, vin) -> GetOdometerResp:
        stub = OdometerServiceStub(self.channel)
        req = GetOdometerReq(vin=vin)
        metadata: list = [("vin", vin)]
        return first_message(
            stub.GetOdometer(req, metadata=metadata, timeout=TIMEOUT.seconds), "GetOdometer")

    async def get_availability(self, vin) -> GetAvailabilityResp:
        stub = AvailabilityServiceStub(self.channel)
        req = GetAvailabilityReq(vin=vin)
        metadata: list = [("vin", vin)]
        return first_message(
            stub.GetAvailability(req, metadata=metadata, timeout=TIMEOUT.seconds), "GetAvailability")

    async def window_control(self, vin, opentype):
        stub = InvocationServiceStub(self.channel)
        req_header = invocationHead(vin=vin)
        req = windowControlReq(head=req_header, openType=opentype)
        metadata: list = [("vin", vin)]
        res: invocationCommResp = invocationCommResp()
        for res in stub.WindowControl(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def get_location(self, vin) -> StreamLastKnownLocationsResp:
        await self.get_lbs_channel()
        stub = DtlInternetServiceStub(self.lbs_channel)
        req = StreamLastKnownLocationsReq(vin=vin)
        metadata: list = [("vin", vin)]
        return first_message(
            stub.StreamLastKnownLocations(req, metadata=metadata, timeout=TIMEOUT.seconds),
            "StreamLastKnownLocations")

    async def engine_control(self, vin, isStart: bool, duration: int):
        stub = InvocationServiceStub(self.channel)
        req_header = invocationHead(vin=vin)
        req = EngineStartReq()
        if isStart:
            req = EngineStartReq(head=req_header, isStart=isStart, startDurationMin=duration)
        else:
            req = EngineStartReq(head=req_header, isStart=isStart)
        metadata: list = [("vin", vin)]
        res: invocationCommResp = invocationCommResp()
        for res in stub.EngineStart(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def honk_flash_control(self, vin, honk_flash_type: HonkFlashType):
        stub = InvocationServiceStub(self.channel)
        req_header = invocationHead(vin=vin)
        req = HonkFlashReq(head=req_header, honkFlashType=honk_flash_type)
        metadata: list = [("vin", vin)]
        res: invocationCommResp = invocationCommResp()
        for res in stub.HonkFlash(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def door_lock(self, vin):
        stub = InvocationServiceStub(self.channel)
        req_header = invocationHead(vin=vin)
        req = LockReq(head=req_header, lockType=LockType.LOCK_REDUCED_GUARD)
        metadata: list = [("vin", vin)]
        res: invocationCommResp = invocationCommResp()
        for res in stub.Lock(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def door_unlock(self, vin, unlockType):
        stub = InvocationServiceStub(self.channel)
        req_header = invocationHead(vin=vin)
        req = UnlockReq(head=req_header)
        if unlockType != UnlockType.UNLOCK_UNSPECIFIED:
            req = UnlockReq(head=req_header, unlockType=unlockType)
        metadata: list = [("vin", vin)]
        res: invocationCommResp = invocationCommResp()
        for res in stub.Unlock(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def get_engine_status(self, vin):
        stub = EngineRemoteStartServiceStub(self.channel)
        req = GetEngineRemoteStartReq(vin=vin)
        metadata: list = [("vin", vin)]
        res: GetEngineRemoteStartResp = GetEngineRemoteStartResp()
        for res in stub.GetEngineRemoteStart(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            break
        return res

    async def sunroof_contorl(self, vin: str, controlType: invocationControlType):
        stub = InvocationServiceStub(self.channel)
        req_header = invocationHead(vin=vin)
        req = SunroofControlReq(head=req_header, type=controlType)
        metadata: list = [("vin", vin)]
        res: invocationCommResp = invocationCommResp()
        for res in stub.SunroofControl(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def tailgate_contorl(self, vin: str, controlType: invocationControlType):
        stub = InvocationServiceStub(self.channel)
        req_header = invocationHead(vin=vin)
        req = TailgateControlReq(head=req_header, type=controlType)
        metadata: list = [("vin", vin)]
        res: invocationCommResp = invocationCommResp()
        for res in stub.TailgateControl(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def update_status(self, vin: str):
        stub = InvocationServiceStub(self.channel)
        req_header = invocationHead(vin=vin)
        req = UpdateStatusReq(head=req_header)
        metadata: list = [("vin", vin)]
        res: invocationCommResp = invocationCommResp()
        for res in stub.UpdateStatus(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug("update_status resp")
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def get_car_preferences(self, vin: str):
        stub = CarPreferencesStub(self.channel)
        req = GetPreferencesReq(vin=vin)
        metadata: list = [("vin", vin)]
        res = first_message(
            stub.GetPreferences(req, metadata=metadata, timeout=TIMEOUT.seconds), "GetPreferences")
        _LOGGER.debug(res)
        return res

    async def update_car_preference(self, vin: str, nickname: str):
        stub = CarPreferencesStub(self.channel)
        preference = Preference(nickName=nickname)
        req = UpdatePreferencesReq(vin=vin, preference=preference)
        metadata: list = [("vin", vin)]
        res: UpdatePreferencesResp = UpdatePreferencesResp()
        for res in stub.UpdatePreferences(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            break
        return res

    async def get_pre_cleaning(self, vin) -> GetPreCleaningResp:
        stub = PreCleaningServiceStub(self.channel)
        req = GetPreCleaningReq(vin=vin)
        metadata: list = [("vin", vin)]
        res = first_message(
            stub.GetPreCleaning(req, metadata=metadata, timeout=TIMEOUT.seconds), "GetPreCleaning")
        _LOGGER.debug(res)
        return res

    async def pre_cleaning_control(self, vin: str, start: bool):
        stub = InvocationServiceStub(self.channel)
        req = PreCleaningReq(head=invocationHead(vin=vin), start=start)
        metadata: list = [("vin", vin)]
        for res in stub.PreCleaning(req, metadata=metadata, timeout=TIMEOUT.seconds):
            _LOGGER.debug(res)
            self.raise_invocation_fail(res.data.status)
            break
        return

    async def get_premium_subscription(self, vin) -> GetPremiumSubscriptionResp:
        stub = VocSubscriptionsStub(self.channel)
        req = GetPremiumSubscriptionReq(vin=vin)
        metadata: list = [("vin", vin)]
        res = stub.GetPremiumSubscription(req, metadata=metadata, timeout=TIMEOUT.seconds)
        _LOGGER.debug(res)
        return res

    async def get_trips(self, vin, quantity: int = 1) -> list:
        """Read the newest trips from the trip journal (行车日志), newest first."""
        token = self._vocapi_access_token.strip()
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json; charset=utf-8",
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": "vca-android",
        }
        params = {"quantity": str(quantity), "tripsWithoutLocations": "INCLUDE"}
        async with self._session.get(
                TRIP_JOURNAL_URL.format(vin=vin),
                headers=headers,
                params=params,
                timeout=ClientTimeout(total=TIMEOUT.seconds),
        ) as response:
            response.raise_for_status()
            body = await response.json(content_type=None)
        trips = body.get("trips") if isinstance(body, dict) else None
        if trips is None:
            raise VolvoEmptyResponseError("trip journal: response has no trips")
        return trips


class Vehicle(object):
    def __init__(self, vin, api, isAaos):
        self.vin = vin
        self._api = api
        self.isAaos = isAaos

        self.series_name = ""
        self.model_name = ""
        # None until the car reports it: a default of False showed "unlocked"
        # whenever the first exterior read failed.
        self.car_locked = None
        self.distance_to_empty = 0  # 续航公里
        self.tail_gate_open = False
        self.rear_right_door_open = False
        self.rear_left_door_open = False
        self.front_right_door_open = False
        self.front_left_door_open = False
        self.hood_open = False
        self.sunroof_open = False
        self.engine_running = False
        self.engine_remote_running = False
        # None until read: the sensor is total_increasing, so a 0 would be
        # recorded as a meter reset.
        self.odo_meter = None
        self.front_left_window_open = False
        self.front_right_window_open = False
        self.rear_left_window_open = False
        self.rear_right_window_open = False
        self.front_left_window_open_ajar = False
        self.front_right_window_open_ajar = False
        self.rear_left_window_open_ajar = False
        self.rear_right_window_open_ajar = False
        self.fuel_amount = 0
        self.fuel_average_consumption_liters_per_100_km = 0
        self.tank_lid_open = False
        self.availability_status = AvailabilityStatus.Available
        self.unavailable_reason = AvailabilityReason.Unspecified1
        self.engine_remote_start_time = 0
        self.engine_remote_end_time = 0
        # self.fuel_amount_level = 0
        self.position = {
            "longitude": 0.0,
            "latitude": 0.0
        }
        self.position_wgs84 = {
            "longitude": 0.0,
            "latitude": 0.0
        }
        self.service_warning_msg = "1"
        self.service_warning = False
        self.brake_fluid_level_warning = False
        self.engine_coolant_level_warning = False
        self.oil_level_warning = False
        self.washer_fluid_level_warning = False
        self.front_left_tyre_pressure_warning = False
        self.front_right_tyre_pressure_warning = False
        self.rear_left_tyre_pressure_warning = False
        self.rear_right_tyre_pressure_warning = False
        self.nickname = ""

        # Service countdown, as the car reports it. None until read.
        self.days_to_service = None
        self.distance_to_service = None
        self.engine_hours_to_service = None
        # None until the car reports an alarm state.
        self.alarm_triggered = None

        # Air purifier (PreCleaning). Supported stays None until the service
        # answers, and turns False if it has nothing for this car.
        self.pre_cleaning_supported = None
        self.pre_cleaning_running = False
        self.pre_cleaning_runtime_left = None
        self.pre_cleaning_started_at = None
        self.pre_cleaning_ending_at = None
        self.pre_cleaning_start_reason = None

        # Connected-service subscription
        self.subscription_type = None
        self.subscription_start = None
        self.subscription_end = None

        # Last trip from the trip journal
        self.last_trip_id = None
        self.last_trip_distance = None
        self.last_trip_fuel = None
        self.last_trip_average_consumption = None
        self.last_trip_duration = None
        self.last_trip_start_time = None
        self.last_trip_end_time = None
        self.last_trip_start_address = None
        self.last_trip_end_address = None

        # When each status source says the car reported it
        self._report_times: Dict[str, dt] = {}
        # Earliest next fetch for the slow sources (trips, subscription)
        self._next_fetch: Dict[str, dt] = {}

        # Caching infrastructure for resilience
        self._cache: Dict[str, Any] = {}  # Stores last known good values
        self._cache_timestamp: Dict[str, dt] = {}  # Timestamps for each data source
        self._last_successful_update = dt.now(timezone.utc)
        self._consecutive_failures = 0
        self._data_source_status: Dict[str, bool] = {
            "exterior": True,
            "fuel": True,
            "odometer": True,
            "health": True,
            "location": True,
            "availability": True,
            "engine_status": True,
            "preference": True,
            "pre_cleaning": True,
            "subscription": True,
            "trips": True,
        }


    def _save_to_cache(self, source: str, data_dict: Dict[str, Any]):
        """Save successful data to cache."""
        self._cache[source] = copy.deepcopy(data_dict)
        self._cache_timestamp[source] = dt.now(timezone.utc)
        self._last_successful_update = dt.now(timezone.utc)
        self._data_source_status[source] = True
        _LOGGER.debug(f"Cached {source} data for VIN {self.vin}")
    
    def _restore_from_cache(self, source: str) -> bool:
        """Restore data from cache if available and not too old."""
        if source not in self._cache:
            return False
        
        # Check if cache is not too old (1 hour default)
        cache_age = dt.now(timezone.utc) - self._cache_timestamp.get(source, dt.min.replace(tzinfo=timezone.utc))
        if cache_age > timedelta(hours=1):
            _LOGGER.warning(f"Cache for {source} is too old ({cache_age}), not restoring")
            return False
        
        # Restore cached values
        cached_data = self._cache[source]
        for key, value in cached_data.items():
            if hasattr(self, key):
                setattr(self, key, value)
        
        _LOGGER.info(f"Restored {source} from cache (age: {cache_age}) for VIN {self.vin}")
        return True
    
    def get_cache_info(self) -> Dict[str, Any]:
        """Get cache status for diagnostics."""
        return {
            "last_update": self._last_successful_update,
            "consecutive_failures": self._consecutive_failures,
            "data_sources": self._data_source_status.copy(),
            "cached_sources": list(self._cache.keys()),
        }
    
    @property
    def connection_status(self) -> str:
        """Return connection status for diagnostic sensor."""
        if self._consecutive_failures == 0:
            return "Connected"
        elif self._consecutive_failures < 3:
            failed_sources = [s for s in HEALTH_SOURCES if not self._data_source_status[s]]
            return f"Degraded ({len(failed_sources)} sources failed)"
        else:
            return f"Disconnected ({self._consecutive_failures} failures)"
    
    @property
    def last_update_time(self) -> dt:
        """Return last successful update time for diagnostic sensor."""
        return self._last_successful_update

    @property
    def last_report_time(self) -> Optional[dt]:
        """When the car last sent its status to the cloud, as opposed to when HA polled."""
        return max(self._report_times.values(), default=None)

    def _note_report_time(self, source: str, message, field: str):
        report_time = timestamp_field(message, field)
        if report_time is not None:
            self._report_times[source] = report_time

    def _fetch_due(self, source: str, now: dt) -> bool:
        next_fetch = self._next_fetch.get(source)
        return next_fetch is None or now >= next_fetch

    async def _parse_exterior(self):
        try:
            exterior_resp: GetExteriorResp = await self._api.get_exterior(self.vin)
            exterior_status: ExteriorStatus = require_field(exterior_resp, "data", "GetExterior")
            _LOGGER.debug(exterior_status)
            if exterior_status.central_lock == LockStatus.LOCK_STATUS_UNSPECIFIED:
                # Every real report names the lock state. Without it the whole
                # payload is defaults and would read as "unlocked, all closed".
                raise VolvoEmptyResponseError("GetExterior: central lock status unspecified")

            # Build data dict before setting attributes
            data = {
                "car_locked": exterior_status.central_lock == LockStatus.LOCK_STATUS_LOCKED,
                "front_left_door_open": isWindowOpen(exterior_status.front_left_door),
                "front_right_door_open": isWindowOpen(exterior_status.front_right_door),
                "rear_left_door_open": isWindowOpen(exterior_status.rear_left_door),
                "rear_right_door_open": isWindowOpen(exterior_status.rear_right_door),
                "sunroof_open": isWindowOpen(exterior_status.sunroof),
                "tail_gate_open": isWindowOpen(exterior_status.tailgate),
                "hood_open": isWindowOpen(exterior_status.hood),
                "tank_lid_open": isWindowOpen(exterior_status.tank_lid),
                "alarm_triggered": ALARM_TRIGGERED.get(exterior_status.alarm),
            }
            self._note_report_time("exterior", exterior_status, "timestamp")
            
            # Handle window sensors
            window_sensors = ["front_left_window", "front_right_window", "rear_left_window", "rear_right_window"]
            for window_sensor in window_sensors:
                status = getattr(exterior_status, window_sensor)
                openkey = window_sensor + "_open"
                ajarkey = window_sensor + "_open_ajar"
                if status == OpenStatus.OPEN_STATUS_OPEN:
                    data[openkey] = True
                    data[ajarkey] = False
                elif status == OpenStatus.OPEN_STATUS_AJAR:
                    data[openkey] = True
                    data[ajarkey] = True
                else:
                    data[openkey] = False
                    data[ajarkey] = False
            
            # Set attributes from data dict
            for key, value in data.items():
                setattr(self, key, value)
            
            # Cache successful data
            self._save_to_cache("exterior", data)
            
        except Exception as err:
            _LOGGER.error(f"Failed to parse exterior for VIN {self.vin}: {err}")
            self._data_source_status["exterior"] = False
            # Try to restore from cache
            if not self._restore_from_cache("exterior"):
                _LOGGER.warning(f"No cache available for exterior data on VIN {self.vin}")
                # Past the cache window the lock state is not known; report
                # unknown rather than keep showing an old "locked".
                self.car_locked = None
            return

    async def _parse_health(self):
        try:
            health_resp: GetHealthResp = await self._api.get_health(self.vin)
            health_status: HealthStatus = require_field(health_resp, "data", "GetHealth")
            if health_status.service_warning == ServiceWarning.SERVICE_WARNING_UNSPECIFIED:
                # A real report always carries the service warning (1 when
                # there is none); without it the countdown would read as 0,
                # "service due now".
                raise VolvoEmptyResponseError("GetHealth: service warning unspecified")

            # Build data dict
            data = {
                "days_to_service": health_status.days_to_service,
                "distance_to_service": health_status.distance_to_service_km,
                "engine_hours_to_service": health_status.engine_hours_to_service,
                "service_warning_msg": health_status.service_warning,
                "service_warning": health_status.service_warning > 1,
                "brake_fluid_level_warning": health_status.brake_fluid_level_warning > 1,
                "engine_coolant_level_warning": health_status.engine_coolant_level_warning > 1,
                "oil_level_warning": health_status.oil_level_warning > 1,
                "washer_fluid_level_warning": health_status.washer_fluid_level_warning > 1,
                "front_left_tyre_pressure_warning": health_status.front_left_tyre_pressure_warning > 1,
                "front_right_tyre_pressure_warning": health_status.front_right_tyre_pressure_warning > 1,
                "rear_left_tyre_pressure_warning": health_status.rear_left_tyre_pressure_warning > 1,
                "rear_right_tyre_pressure_warning": health_status.rear_right_tyre_pressure_warning > 1,
            }
            self._note_report_time("health", health_status, "timestamp")

            # Set attributes
            for key, value in data.items():
                setattr(self, key, value)
            
            # Cache successful data
            self._save_to_cache("health", data)

        except Exception as err:
            _LOGGER.error(f"Failed to parse health for VIN {self.vin}: {err}")
            self._data_source_status["health"] = False
            if not self._restore_from_cache("health"):
                _LOGGER.warning(f"No cache available for health data on VIN {self.vin}")
            return

    async def _parse_fuel(self):
        try:
            fuel_resp: GetFuelResp = await self._api.get_fuel_status(self.vin)
            fuel_data = require_field(fuel_resp, "data", "GetFuel")
            _LOGGER.debug(fuel_data)
            
            # Build data dict
            data = {
                "fuel_amount": round(fuel_data.fuelAmount, 2),
                "distance_to_empty": fuel_data.distanceToEmptyKm,
                "fuel_average_consumption_liters_per_100_km": fuel_data.TMFuelAvgConsum,
            }
            self._note_report_time("fuel", fuel_data, "updateTime")

            # Set attributes
            for key, value in data.items():
                setattr(self, key, value)
            
            # Cache successful data
            self._save_to_cache("fuel", data)
            
        except Exception as err:
            _LOGGER.error(f"Failed to parse fuel for VIN {self.vin}: {err}")
            self._data_source_status["fuel"] = False
            if not self._restore_from_cache("fuel"):
                _LOGGER.warning(f"No cache available for fuel data on VIN {self.vin}")
            return

    async def _parse_odometer(self):
        try:
            odometer_resp: GetOdometerResp = await self._api.get_odometer(self.vin)
            odometer_data = require_field(odometer_resp, "data", "GetOdometer")
            _LOGGER.debug(odometer_data)
            if odometer_data.odometerMeters <= 0:
                raise VolvoEmptyResponseError("GetOdometer: odometer is 0")

            # Build data dict
            data = {
                "odo_meter": odometer_data.odometerMeters / 1000,
            }
            self._note_report_time("odometer", odometer_data, "updateTime")

            # Set attributes
            for key, value in data.items():
                setattr(self, key, value)
            
            # Cache successful data
            self._save_to_cache("odometer", data)
            
        except Exception as err:
            _LOGGER.error(f"Failed to parse odometer for VIN {self.vin}: {err}")
            self._data_source_status["odometer"] = False
            if not self._restore_from_cache("odometer"):
                _LOGGER.warning(f"No cache available for odometer data on VIN {self.vin}")
            return

    async def _parse_availability(self):
        try:
            availability_resp: GetAvailabilityResp = await self._api.get_availability(self.vin)
            availability_data = require_field(availability_resp, "data", "GetAvailability")
            _LOGGER.debug(availability_data)
            
            # Build data dict
            data = {
                "availability_status": availability_data.availableStatus,
                "unavailable_reason": availability_data.unavailableReason,
                "engine_running": (availability_data.availableStatus == AvailabilityStatus.Unavailable 
                                 and availability_data.unavailableReason == AvailabilityReason.CarInUse),
            }
            
            # Set attributes
            for key, value in data.items():
                setattr(self, key, value)
            
            # Cache successful data
            self._save_to_cache("availability", data)
            
        except Exception as err:
            _LOGGER.error(f"Failed to parse availability for VIN {self.vin}: {err}")
            self._data_source_status["availability"] = False
            if not self._restore_from_cache("availability"):
                _LOGGER.warning(f"No cache available for availability data on VIN {self.vin}")
            return

    async def _parse_location(self):
        try:
            location_resp: StreamLastKnownLocationsResp = await self._api.get_location(self.vin)
            if location_resp.latitude == 0 and location_resp.longitude == 0:
                raise VolvoEmptyResponseError("StreamLastKnownLocations: position is 0,0")

            # Build data dict
            data = {
                "position": {
                    "latitude": location_resp.latitude,
                    "longitude": location_resp.longitude,
                },
            }
            
            # Calculate WGS84 coordinates
            wgs84_coords = gcj02towgs84(location_resp.longitude, location_resp.latitude)
            data["position_wgs84"] = {
                "longitude": wgs84_coords[0],
                "latitude": wgs84_coords[1],
            }
            
            # Set attributes
            for key, value in data.items():
                setattr(self, key, value)
            
            # Cache successful data
            self._save_to_cache("location", data)
            
        except Exception as err:
            _LOGGER.error(f"Failed to parse location for VIN {self.vin}: {err}")
            self._data_source_status["location"] = False
            if not self._restore_from_cache("location"):
                _LOGGER.warning(f"No cache available for location data on VIN {self.vin}")
            return

    async def _parse_engine_status(self):
        try:
            if not self.isAaos:
                return
            
            engine_status_resp: GetEngineRemoteStartResp = await self._api.get_engine_remote_start_status(self.vin)
            engine_status = engine_status_resp.data
            _LOGGER.debug(engine_status)
            
            # Build data dict
            data = {
                "engine_remote_running": (engine_status.engineRunningStatus == EngineRunningStatus.STARTED),
                "engine_remote_start_time": engine_status.engineStartTimestamp,
                "engine_remote_end_time": engine_status.engineStopTimestamp,
            }
            
            # Set attributes
            for key, value in data.items():
                setattr(self, key, value)
            
            # Cache successful data
            self._save_to_cache("engine_status", data)
            
        except Exception as err:
            _LOGGER.error(f"Failed to parse engine status for VIN {self.vin}: {err}")
            self._data_source_status["engine_status"] = False
            if not self._restore_from_cache("engine_status"):
                _LOGGER.warning(f"No cache available for engine status data on VIN {self.vin}")
            return

    async def _parse_car_preference(self):
        try:
            preference_resp: GetPreferencesResp = await self._api.get_car_preferences(self.vin)
            _LOGGER.debug(preference_resp)
            
            # Build data dict
            data = {
                "nickname": preference_resp.preference.nickName,
            }
            
            # Set attributes
            for key, value in data.items():
                setattr(self, key, value)
            
            # Cache successful data
            self._save_to_cache("preference", data)
            
        except Exception as err:
            _LOGGER.error(f"Failed to parse car preference for VIN {self.vin}: {err}")
            self._data_source_status["preference"] = False
            if not self._restore_from_cache("preference"):
                _LOGGER.warning(f"No cache available for preference data on VIN {self.vin}")
            return

    async def _parse_pre_cleaning(self):
        if self.pre_cleaning_supported is False:
            return
        try:
            pre_cleaning_resp: GetPreCleaningResp = await self._api.get_pre_cleaning(self.vin)
            data = {
                "pre_cleaning_supported": True,
                "pre_cleaning_running": False,
                "pre_cleaning_runtime_left": None,
                "pre_cleaning_started_at": None,
                "pre_cleaning_ending_at": None,
                "pre_cleaning_start_reason": None,
            }
            # A car that has never run the purifier answers with no data.
            if pre_cleaning_resp.HasField("data"):
                status = pre_cleaning_resp.data
                ending_at = timestamp_field(status, "ending_at")
                # The service can still report ON for a few seconds after a
                # stop, and an ON whose end time has passed is a cycle that is
                # over.
                running = (status.running_status in PRE_CLEANING_ACTIVE
                           and (ending_at is None or ending_at > dt.now(timezone.utc)))
                data.update({
                    "pre_cleaning_running": running,
                    "pre_cleaning_runtime_left": status.runtime_left_minutes if running else 0,
                    "pre_cleaning_started_at": timestamp_field(status, "started_at"),
                    "pre_cleaning_ending_at": ending_at,
                    "pre_cleaning_start_reason": PRE_CLEANING_START_REASONS.get(status.start_reason),
                })

            for key, value in data.items():
                setattr(self, key, value)
            self._save_to_cache("pre_cleaning", data)

        except Exception as err:
            if is_unsupported_error(err):
                _LOGGER.info("VIN %s: no air purifier data (%s), not polling it again", self.vin, err)
                self.pre_cleaning_supported = False
                return
            _LOGGER.error(f"Failed to parse pre-cleaning for VIN {self.vin}: {err}")
            self._data_source_status["pre_cleaning"] = False
            self._restore_from_cache("pre_cleaning")
            # A cycle whose end time has passed is over, read or not.
            ending_at = self.pre_cleaning_ending_at
            if self.pre_cleaning_running and ending_at and ending_at <= dt.now(timezone.utc):
                self.pre_cleaning_running = False
                self.pre_cleaning_runtime_left = 0

    async def _parse_subscription(self):
        now = dt.now(timezone.utc)
        if not self._fetch_due("subscription", now):
            return
        try:
            subscription_resp = await self._api.get_premium_subscription(self.vin)
            subscription = require_field(subscription_resp, "subscription", "GetPremiumSubscription")
            end = timestamp_field(subscription, "end")
            if end is None:
                raise VolvoEmptyResponseError("GetPremiumSubscription: no end date")
            data = {
                "subscription_type": subscription.type or None,
                "subscription_start": timestamp_field(subscription, "start"),
                "subscription_end": end,
            }
            for key, value in data.items():
                setattr(self, key, value)
            self._save_to_cache("subscription", data)
            self._next_fetch["subscription"] = now + SUBSCRIPTION_REFRESH_INTERVAL
        except Exception as err:
            _LOGGER.warning(f"Failed to read the subscription for VIN {self.vin}: {err}")
            self._data_source_status["subscription"] = False
            self._next_fetch["subscription"] = now + SLOW_SOURCE_RETRY_INTERVAL

    async def _parse_trips(self):
        now = dt.now(timezone.utc)
        if not self._fetch_due("trips", now):
            return
        try:
            trips = await self._api.get_trips(self.vin, quantity=1)
            data = summarize_trip(trips[0]) if trips else None
            if data is not None:
                for key, value in data.items():
                    setattr(self, key, value)
                self._save_to_cache("trips", data)
            else:
                # No trips on record is an answer, not a failure.
                self._data_source_status["trips"] = True
            self._next_fetch["trips"] = now + TRIP_REFRESH_INTERVAL
        except Exception as err:
            _LOGGER.warning(f"Failed to read the trip journal for VIN {self.vin}: {err}")
            self._data_source_status["trips"] = False
            self._next_fetch["trips"] = now + SLOW_SOURCE_RETRY_INTERVAL

    async def update(self):
        if not self.series_name:
            vehicles = await self._api.get_vehicles()
            for vehicle in vehicles:
                if vehicle["vinCode"] == self.vin:
                    self.series_name = vehicle["seriesName"]
                    self.model_name = vehicle["modelName"]

        tasks = []
        await self._api.get_channel()
        async with asyncio.TaskGroup() as tg:
            funcs = [self._parse_exterior, self._parse_odometer,
                     self._parse_fuel, self._parse_availability,
                     self._parse_location, self._parse_engine_status,
                     self._parse_health, self._parse_car_preference,
                     self._parse_pre_cleaning, self._parse_subscription,
                     self._parse_trips]
            for runf in funcs:
                task = tg.create_task(runf())
                tasks.append(task)
        for task in tasks:
            _LOGGER.debug(task.result())

        # Each parser catches its own errors, so count this poll's failures
        # here; connection_status otherwise stays "Connected" through them.
        failed = [s for s in HEALTH_SOURCES if not self._data_source_status[s]]
        if failed:
            self._consecutive_failures += 1
            _LOGGER.warning(
                "VIN %s: %d data source(s) failed this poll (%s), keeping last known values",
                self.vin, len(failed), ", ".join(failed))
        else:
            self._consecutive_failures = 0

    async def lock_window(self):
        await self._api.window_control(self.vin, invocationControlType.CLOSE)

    async def unlock_window(self):
        await self._api.window_control(self.vin, invocationControlType.OPEN)

    async def lock_vehicle(self):
        await self._api.door_lock(self.vin)

    async def unlock_vehicle(self):
        await self._api.door_unlock(self.vin, UnlockType.UNLOCK_UNSPECIFIED)

    async def unlock_vehicle_trunk_only(self):
        await self._api.door_unlock(self.vin, UnlockType.TRUNK_ONLY)

    async def flash(self):
        await self._api.honk_flash_control(self.vin, HonkFlashType.FLASH)

    async def honk_and_flash(self):
        await self._api.honk_flash_control(self.vin, HonkFlashType.HONK_AND_FLASH)

    async def honk(self):
        await self._api.honk_flash_control(self.vin, HonkFlashType.HONK)

    async def engine_start(self, duration):
        await self._api.engine_control(self.vin, True, duration)

    async def engine_stop(self):
        await self._api.engine_control(self.vin, False, 0)

    async def pre_cleaning_start(self):
        await self._api.pre_cleaning_control(self.vin, True)

    async def pre_cleaning_stop(self):
        await self._api.pre_cleaning_control(self.vin, False)

    def get(self, key):
        if not hasattr(self, key):
            raise Exception(f"{key} not found")
        return getattr(self, key)

    async def tail_gate_control_open(self):
        await self._api.tailgate_contorl(self.vin, invocationControlType.OPEN)

    async def tail_gate_control_close(self):
        await self._api.tailgate_contorl(self.vin, invocationControlType.CLOSE)

    async def sunroof_control_open(self):
        await self._api.sunroof_contorl(self.vin, invocationControlType.OPEN)

    async def sunroof_control_close(self):
        await self._api.sunroof_contorl(self.vin, invocationControlType.CLOSE)
