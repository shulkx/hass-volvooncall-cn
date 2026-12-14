from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class PreCleaningRunningStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PRE_CLEANING_RUNNING_STATUS_UNSPECIFIED: _ClassVar[PreCleaningRunningStatus]
    PRE_CLEANING_RUNNING_STATUS_ON: _ClassVar[PreCleaningRunningStatus]
    PRE_CLEANING_RUNNING_STATUS_OFF: _ClassVar[PreCleaningRunningStatus]
    PRE_CLEANING_RUNNING_STATUS_PENDING: _ClassVar[PreCleaningRunningStatus]

class PreCleaningStartReason(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PRE_CLEANING_START_REASON_UNSPECIFIED: _ClassVar[PreCleaningStartReason]
    PRE_CLEANING_START_REASON_REMOTE: _ClassVar[PreCleaningStartReason]
    PRE_CLEANING_START_REASON_MANUALLY_FROM_CAR: _ClassVar[PreCleaningStartReason]

class PreCleaningError(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PRE_CLEANING_ERROR_UNSPECIFIED: _ClassVar[PreCleaningError]
    PRE_CLEANING_ERROR_GENERIC_ERROR: _ClassVar[PreCleaningError]
    PRE_CLEANING_ERROR_INTERRUPTED: _ClassVar[PreCleaningError]
PRE_CLEANING_RUNNING_STATUS_UNSPECIFIED: PreCleaningRunningStatus
PRE_CLEANING_RUNNING_STATUS_ON: PreCleaningRunningStatus
PRE_CLEANING_RUNNING_STATUS_OFF: PreCleaningRunningStatus
PRE_CLEANING_RUNNING_STATUS_PENDING: PreCleaningRunningStatus
PRE_CLEANING_START_REASON_UNSPECIFIED: PreCleaningStartReason
PRE_CLEANING_START_REASON_REMOTE: PreCleaningStartReason
PRE_CLEANING_START_REASON_MANUALLY_FROM_CAR: PreCleaningStartReason
PRE_CLEANING_ERROR_UNSPECIFIED: PreCleaningError
PRE_CLEANING_ERROR_GENERIC_ERROR: PreCleaningError
PRE_CLEANING_ERROR_INTERRUPTED: PreCleaningError

class GetPreCleaningReq(_message.Message):
    __slots__ = ("id", "vin")
    ID_FIELD_NUMBER: _ClassVar[int]
    VIN_FIELD_NUMBER: _ClassVar[int]
    id: str
    vin: str
    def __init__(self, id: _Optional[str] = ..., vin: _Optional[str] = ...) -> None: ...

class TimeStamp(_message.Message):
    __slots__ = ("seconds", "nanos")
    SECONDS_FIELD_NUMBER: _ClassVar[int]
    NANOS_FIELD_NUMBER: _ClassVar[int]
    seconds: int
    nanos: int
    def __init__(self, seconds: _Optional[int] = ..., nanos: _Optional[int] = ...) -> None: ...

class PreCleaningStatus(_message.Message):
    __slots__ = ("timestamp", "last_cycle_completed", "measurement_date", "started_at", "ending_at", "running_status", "start_reason", "last_cycle_valid", "measured_air_quality_index", "measured_particulate_matter_25", "runtime_left_minutes", "error")
    TIMESTAMP_FIELD_NUMBER: _ClassVar[int]
    LAST_CYCLE_COMPLETED_FIELD_NUMBER: _ClassVar[int]
    MEASUREMENT_DATE_FIELD_NUMBER: _ClassVar[int]
    STARTED_AT_FIELD_NUMBER: _ClassVar[int]
    ENDING_AT_FIELD_NUMBER: _ClassVar[int]
    RUNNING_STATUS_FIELD_NUMBER: _ClassVar[int]
    START_REASON_FIELD_NUMBER: _ClassVar[int]
    LAST_CYCLE_VALID_FIELD_NUMBER: _ClassVar[int]
    MEASURED_AIR_QUALITY_INDEX_FIELD_NUMBER: _ClassVar[int]
    MEASURED_PARTICULATE_MATTER_25_FIELD_NUMBER: _ClassVar[int]
    RUNTIME_LEFT_MINUTES_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    timestamp: TimeStamp
    last_cycle_completed: TimeStamp
    measurement_date: TimeStamp
    started_at: TimeStamp
    ending_at: TimeStamp
    running_status: PreCleaningRunningStatus
    start_reason: PreCleaningStartReason
    last_cycle_valid: bool
    measured_air_quality_index: int
    measured_particulate_matter_25: int
    runtime_left_minutes: int
    error: PreCleaningError
    def __init__(self, timestamp: _Optional[_Union[TimeStamp, _Mapping]] = ..., last_cycle_completed: _Optional[_Union[TimeStamp, _Mapping]] = ..., measurement_date: _Optional[_Union[TimeStamp, _Mapping]] = ..., started_at: _Optional[_Union[TimeStamp, _Mapping]] = ..., ending_at: _Optional[_Union[TimeStamp, _Mapping]] = ..., running_status: _Optional[_Union[PreCleaningRunningStatus, str]] = ..., start_reason: _Optional[_Union[PreCleaningStartReason, str]] = ..., last_cycle_valid: bool = ..., measured_air_quality_index: _Optional[int] = ..., measured_particulate_matter_25: _Optional[int] = ..., runtime_left_minutes: _Optional[int] = ..., error: _Optional[_Union[PreCleaningError, str]] = ...) -> None: ...

class GetPreCleaningResp(_message.Message):
    __slots__ = ("id", "vin", "data")
    ID_FIELD_NUMBER: _ClassVar[int]
    VIN_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    id: str
    vin: str
    data: PreCleaningStatus
    def __init__(self, id: _Optional[str] = ..., vin: _Optional[str] = ..., data: _Optional[_Union[PreCleaningStatus, _Mapping]] = ...) -> None: ...
