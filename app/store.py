"""Store record helpers used by command implementations.

Redis values are still stored as dictionaries for compatibility with the
existing command code and tests, but this module gives those dictionaries named
fields, value-kind enums, and dataclass-backed factories. New commands should
construct records through these helpers instead of repeating literal keys.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Final

from .constants import NO_EXPIRY


class StoreField(str, Enum):
    KIND = "_kind"
    VALUE = "value"
    TTL = "ttl"
    EXPIRY_UNIT = "_ex"
    SORTED_VALUES = "_value"
    IS_SORTED = "_sorted"


class ValueKind(str, Enum):
    STRING = "string"
    NUMBER = "number"
    FLOAT = "float"
    LIST = "list"
    STREAM = "stream"
    SORTED_SET = "sorted_sets"
    GEO = "geo"


KIND: Final = StoreField.KIND.value
VALUE: Final = StoreField.VALUE.value
TTL: Final = StoreField.TTL.value
EXPIRY_UNIT: Final = StoreField.EXPIRY_UNIT.value
SORTED_VALUES: Final = StoreField.SORTED_VALUES.value
IS_SORTED: Final = StoreField.IS_SORTED.value


@dataclass(frozen=True)
class ScalarEntry:
    kind: str
    value: bytes
    ttl: int | float = NO_EXPIRY
    expiry_unit: bytes | str | None = None

    def as_dict(self) -> dict:
        return {
            KIND: self.kind,
            VALUE: self.value,
            TTL: self.ttl,
            EXPIRY_UNIT: self.expiry_unit,
        }


@dataclass(frozen=True)
class StreamEntry:
    values: list = field(default_factory=list)
    kind: ValueKind = ValueKind.STREAM

    def as_dict(self) -> dict:
        return {
            KIND: self.kind.value,
            VALUE: self.values,
        }


@dataclass(frozen=True)
class IndexedSetEntry:
    kind: ValueKind
    members: set = field(default_factory=set)
    scored_members: list = field(default_factory=list)
    is_sorted: bool = False

    def as_dict(self) -> dict:
        return {
            KIND: self.kind.value,
            VALUE: self.members,
            SORTED_VALUES: self.scored_members,
            IS_SORTED: self.is_sorted,
        }


def scalar_record(
    value: bytes,
    *,
    kind: str,
    ttl: int | float = NO_EXPIRY,
    expiry_unit: bytes | str | None = None,
) -> dict:
    return ScalarEntry(
        kind=kind,
        value=value,
        ttl=ttl,
        expiry_unit=expiry_unit,
    ).as_dict()


def stream_record() -> dict:
    return StreamEntry().as_dict()


def sorted_set_record() -> dict:
    return IndexedSetEntry(kind=ValueKind.SORTED_SET).as_dict()


def geo_record() -> dict:
    return IndexedSetEntry(kind=ValueKind.GEO).as_dict()


def entry_kind(entry) -> str | None:
    if isinstance(entry, dict):
        return entry.get(KIND)
    if isinstance(entry, list):
        return ValueKind.LIST.value
    return None


def entry_value(entry, default=None):
    if isinstance(entry, dict):
        return entry.get(VALUE, default)
    return default
