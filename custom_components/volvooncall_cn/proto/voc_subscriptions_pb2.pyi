from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class GetPremiumSubscriptionReq(_message.Message):
    __slots__ = ("vin",)
    VIN_FIELD_NUMBER: _ClassVar[int]
    vin: str
    def __init__(self, vin: _Optional[str] = ...) -> None: ...

class TimeStamp(_message.Message):
    __slots__ = ("seconds", "nanos")
    SECONDS_FIELD_NUMBER: _ClassVar[int]
    NANOS_FIELD_NUMBER: _ClassVar[int]
    seconds: int
    nanos: int
    def __init__(self, seconds: _Optional[int] = ..., nanos: _Optional[int] = ...) -> None: ...

class PremiumSubscription(_message.Message):
    __slots__ = ("vin", "type", "start", "end")
    VIN_FIELD_NUMBER: _ClassVar[int]
    TYPE_FIELD_NUMBER: _ClassVar[int]
    START_FIELD_NUMBER: _ClassVar[int]
    END_FIELD_NUMBER: _ClassVar[int]
    vin: str
    type: str
    start: TimeStamp
    end: TimeStamp
    def __init__(self, vin: _Optional[str] = ..., type: _Optional[str] = ..., start: _Optional[_Union[TimeStamp, _Mapping]] = ..., end: _Optional[_Union[TimeStamp, _Mapping]] = ...) -> None: ...

class GetPremiumSubscriptionResp(_message.Message):
    __slots__ = ("subscription",)
    SUBSCRIPTION_FIELD_NUMBER: _ClassVar[int]
    subscription: PremiumSubscription
    def __init__(self, subscription: _Optional[_Union[PremiumSubscription, _Mapping]] = ...) -> None: ...
