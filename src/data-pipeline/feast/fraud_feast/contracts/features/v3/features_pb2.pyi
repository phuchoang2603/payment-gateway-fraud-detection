import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class EntityView(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ENTITY_VIEW_UNSPECIFIED: _ClassVar[EntityView]
    ENTITY_VIEW_CUSTOMER: _ClassVar[EntityView]
    ENTITY_VIEW_METHOD: _ClassVar[EntityView]

class Coverage(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COVERAGE_UNSPECIFIED: _ClassVar[Coverage]
    COVERAGE_UNKNOWN: _ClassVar[Coverage]
    COVERAGE_COMPLETE: _ClassVar[Coverage]

ENTITY_VIEW_UNSPECIFIED: EntityView
ENTITY_VIEW_CUSTOMER: EntityView
ENTITY_VIEW_METHOD: EntityView
COVERAGE_UNSPECIFIED: Coverage
COVERAGE_UNKNOWN: Coverage
COVERAGE_COMPLETE: Coverage

class WindowCoverage(_message.Message):
    __slots__ = ("five_minutes", "one_hour", "twenty_four_hours", "seven_days", "thirty_days")
    FIVE_MINUTES_FIELD_NUMBER: _ClassVar[int]
    ONE_HOUR_FIELD_NUMBER: _ClassVar[int]
    TWENTY_FOUR_HOURS_FIELD_NUMBER: _ClassVar[int]
    SEVEN_DAYS_FIELD_NUMBER: _ClassVar[int]
    THIRTY_DAYS_FIELD_NUMBER: _ClassVar[int]
    five_minutes: Coverage
    one_hour: Coverage
    twenty_four_hours: Coverage
    seven_days: Coverage
    thirty_days: Coverage
    def __init__(
        self,
        five_minutes: _Optional[_Union[Coverage, str]] = ...,
        one_hour: _Optional[_Union[Coverage, str]] = ...,
        twenty_four_hours: _Optional[_Union[Coverage, str]] = ...,
        seven_days: _Optional[_Union[Coverage, str]] = ...,
        thirty_days: _Optional[_Union[Coverage, str]] = ...,
    ) -> None: ...

class DefinitionIdentity(_message.Message):
    __slots__ = ("version", "sha256")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    SHA256_FIELD_NUMBER: _ClassVar[int]
    version: str
    sha256: str
    def __init__(self, version: _Optional[str] = ..., sha256: _Optional[str] = ...) -> None: ...

class CustomerValues(_message.Message):
    __slots__ = (
        "attempt_count_5m",
        "attempt_count_1h",
        "attempt_count_24h",
        "distinct_device_count_24h",
        "attempt_count_7d",
        "amount_sum_minor_7d",
        "decided_count_7d",
        "declined_count_7d",
        "risk_declined_count_7d",
        "decline_rate_7d",
        "distinct_merchant_count_7d",
        "distinct_device_count_7d",
        "distinct_payment_method_count_7d",
        "attempt_count_30d",
        "amount_sum_minor_30d",
        "decided_count_30d",
        "declined_count_30d",
        "risk_declined_count_30d",
        "decline_rate_30d",
        "distinct_merchant_count_30d",
        "distinct_device_count_30d",
        "distinct_payment_method_count_30d",
    )
    ATTEMPT_COUNT_5M_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_COUNT_1H_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_COUNT_24H_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_DEVICE_COUNT_24H_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    AMOUNT_SUM_MINOR_7D_FIELD_NUMBER: _ClassVar[int]
    DECIDED_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    DECLINED_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    RISK_DECLINED_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    DECLINE_RATE_7D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_MERCHANT_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_DEVICE_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_PAYMENT_METHOD_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    AMOUNT_SUM_MINOR_30D_FIELD_NUMBER: _ClassVar[int]
    DECIDED_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    DECLINED_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    RISK_DECLINED_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    DECLINE_RATE_30D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_MERCHANT_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_DEVICE_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_PAYMENT_METHOD_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    attempt_count_5m: int
    attempt_count_1h: int
    attempt_count_24h: int
    distinct_device_count_24h: int
    attempt_count_7d: int
    amount_sum_minor_7d: int
    decided_count_7d: int
    declined_count_7d: int
    risk_declined_count_7d: int
    decline_rate_7d: float
    distinct_merchant_count_7d: int
    distinct_device_count_7d: int
    distinct_payment_method_count_7d: int
    attempt_count_30d: int
    amount_sum_minor_30d: int
    decided_count_30d: int
    declined_count_30d: int
    risk_declined_count_30d: int
    decline_rate_30d: float
    distinct_merchant_count_30d: int
    distinct_device_count_30d: int
    distinct_payment_method_count_30d: int
    def __init__(
        self,
        attempt_count_5m: _Optional[int] = ...,
        attempt_count_1h: _Optional[int] = ...,
        attempt_count_24h: _Optional[int] = ...,
        distinct_device_count_24h: _Optional[int] = ...,
        attempt_count_7d: _Optional[int] = ...,
        amount_sum_minor_7d: _Optional[int] = ...,
        decided_count_7d: _Optional[int] = ...,
        declined_count_7d: _Optional[int] = ...,
        risk_declined_count_7d: _Optional[int] = ...,
        decline_rate_7d: _Optional[float] = ...,
        distinct_merchant_count_7d: _Optional[int] = ...,
        distinct_device_count_7d: _Optional[int] = ...,
        distinct_payment_method_count_7d: _Optional[int] = ...,
        attempt_count_30d: _Optional[int] = ...,
        amount_sum_minor_30d: _Optional[int] = ...,
        decided_count_30d: _Optional[int] = ...,
        declined_count_30d: _Optional[int] = ...,
        risk_declined_count_30d: _Optional[int] = ...,
        decline_rate_30d: _Optional[float] = ...,
        distinct_merchant_count_30d: _Optional[int] = ...,
        distinct_device_count_30d: _Optional[int] = ...,
        distinct_payment_method_count_30d: _Optional[int] = ...,
    ) -> None: ...

class MethodValues(_message.Message):
    __slots__ = (
        "attempt_count_5m",
        "attempt_count_1h",
        "attempt_count_24h",
        "attempt_count_7d",
        "amount_sum_minor_7d",
        "decided_count_7d",
        "declined_count_7d",
        "risk_declined_count_7d",
        "decline_rate_7d",
        "distinct_merchant_count_7d",
        "distinct_customer_count_7d",
        "attempt_count_30d",
        "amount_sum_minor_30d",
        "decided_count_30d",
        "declined_count_30d",
        "risk_declined_count_30d",
        "decline_rate_30d",
        "distinct_merchant_count_30d",
        "distinct_customer_count_30d",
    )
    ATTEMPT_COUNT_5M_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_COUNT_1H_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_COUNT_24H_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    AMOUNT_SUM_MINOR_7D_FIELD_NUMBER: _ClassVar[int]
    DECIDED_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    DECLINED_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    RISK_DECLINED_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    DECLINE_RATE_7D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_MERCHANT_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_CUSTOMER_COUNT_7D_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    AMOUNT_SUM_MINOR_30D_FIELD_NUMBER: _ClassVar[int]
    DECIDED_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    DECLINED_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    RISK_DECLINED_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    DECLINE_RATE_30D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_MERCHANT_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    DISTINCT_CUSTOMER_COUNT_30D_FIELD_NUMBER: _ClassVar[int]
    attempt_count_5m: int
    attempt_count_1h: int
    attempt_count_24h: int
    attempt_count_7d: int
    amount_sum_minor_7d: int
    decided_count_7d: int
    declined_count_7d: int
    risk_declined_count_7d: int
    decline_rate_7d: float
    distinct_merchant_count_7d: int
    distinct_customer_count_7d: int
    attempt_count_30d: int
    amount_sum_minor_30d: int
    decided_count_30d: int
    declined_count_30d: int
    risk_declined_count_30d: int
    decline_rate_30d: float
    distinct_merchant_count_30d: int
    distinct_customer_count_30d: int
    def __init__(
        self,
        attempt_count_5m: _Optional[int] = ...,
        attempt_count_1h: _Optional[int] = ...,
        attempt_count_24h: _Optional[int] = ...,
        attempt_count_7d: _Optional[int] = ...,
        amount_sum_minor_7d: _Optional[int] = ...,
        decided_count_7d: _Optional[int] = ...,
        declined_count_7d: _Optional[int] = ...,
        risk_declined_count_7d: _Optional[int] = ...,
        decline_rate_7d: _Optional[float] = ...,
        distinct_merchant_count_7d: _Optional[int] = ...,
        distinct_customer_count_7d: _Optional[int] = ...,
        attempt_count_30d: _Optional[int] = ...,
        amount_sum_minor_30d: _Optional[int] = ...,
        decided_count_30d: _Optional[int] = ...,
        declined_count_30d: _Optional[int] = ...,
        risk_declined_count_30d: _Optional[int] = ...,
        decline_rate_30d: _Optional[float] = ...,
        distinct_merchant_count_30d: _Optional[int] = ...,
        distinct_customer_count_30d: _Optional[int] = ...,
    ) -> None: ...

class SnapshotUpdate(_message.Message):
    __slots__ = (
        "definition",
        "run_id",
        "view",
        "integration_id",
        "entity_id",
        "revision",
        "anchor",
        "coverage",
        "customer",
        "method",
    )
    DEFINITION_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    VIEW_FIELD_NUMBER: _ClassVar[int]
    INTEGRATION_ID_FIELD_NUMBER: _ClassVar[int]
    ENTITY_ID_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    ANCHOR_FIELD_NUMBER: _ClassVar[int]
    COVERAGE_FIELD_NUMBER: _ClassVar[int]
    CUSTOMER_FIELD_NUMBER: _ClassVar[int]
    METHOD_FIELD_NUMBER: _ClassVar[int]
    definition: DefinitionIdentity
    run_id: str
    view: EntityView
    integration_id: str
    entity_id: str
    revision: int
    anchor: _timestamp_pb2.Timestamp
    coverage: WindowCoverage
    customer: CustomerValues
    method: MethodValues
    def __init__(
        self,
        definition: _Optional[_Union[DefinitionIdentity, _Mapping]] = ...,
        run_id: _Optional[str] = ...,
        view: _Optional[_Union[EntityView, str]] = ...,
        integration_id: _Optional[str] = ...,
        entity_id: _Optional[str] = ...,
        revision: _Optional[int] = ...,
        anchor: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...,
        coverage: _Optional[_Union[WindowCoverage, _Mapping]] = ...,
        customer: _Optional[_Union[CustomerValues, _Mapping]] = ...,
        method: _Optional[_Union[MethodValues, _Mapping]] = ...,
    ) -> None: ...
