import datetime
from io import BytesIO
import os
import subprocess
import sys
import time

import fastavro
from fastavro.const import MCS_PER_SECOND, MLS_PER_SECOND
from fastavro._logical_writers_py import prepare_timestamp_micros
from fastavro._logical_writers_py import prepare_timestamp_millis
import pytest
from .conftest import assert_naive_datetime_equal_to_tz_datetime
from datetime import timezone

schema = {
    "fields": [
        {
            "name": "timestamp-millis",
            "type": {"type": "long", "logicalType": "timestamp-millis"},
        },
        {
            "name": "timestamp-micros",
            "type": {"type": "long", "logicalType": "timestamp-micros"},
        },
    ],
    "namespace": "namespace",
    "name": "name",
    "type": "record",
}


# Test Time Zone with fixed offset and no DST
class TSTTzinfo(datetime.tzinfo):
    def utcoffset(self, dt):
        return datetime.timedelta(hours=10)

    def tzname(self, dt):
        return "TST"

    def dst(self, dt):
        return datetime.timedelta(0)


tst = TSTTzinfo()


def serialize(schema, data):
    bytes_writer = BytesIO()
    fastavro.schemaless_writer(bytes_writer, schema, data)
    return bytes_writer.getvalue()


def deserialize(schema, binary):
    bytes_writer = BytesIO()
    bytes_writer.write(binary)
    bytes_writer.seek(0)

    res = fastavro.schemaless_reader(bytes_writer, schema)
    return res


def timestamp_mls_from_timestamp(timestamp):
    # need to remove precision from microseconds field
    mls = int(timestamp.microsecond / 1000) * 1000
    return datetime.datetime(
        year=timestamp.year,
        month=timestamp.month,
        day=timestamp.day,
        hour=timestamp.hour,
        minute=timestamp.minute,
        second=timestamp.second,
        microsecond=mls,
        tzinfo=timestamp.tzinfo,
    )


def test_tz_attributes():
    assert tst.tzname(None) == "TST"
    assert tst.utcoffset(None) != timezone.utc.utcoffset(None)


@pytest.fixture(scope="session")
def timestamp_data():
    timestamp = datetime.datetime.now(tz=timezone.utc)
    return {
        "timestamp-millis": timestamp_mls_from_timestamp(timestamp),
        "timestamp-micros": timestamp,
    }


@pytest.fixture(scope="session")
def timestamp_data_naive():
    timestamp = datetime.datetime.now()
    return {
        "timestamp-millis": timestamp_mls_from_timestamp(timestamp),
        "timestamp-micros": timestamp,
    }


@pytest.fixture(scope="session")
def read_data(timestamp_data):
    binary = serialize(schema, timestamp_data)
    return deserialize(schema, binary)


@pytest.fixture(scope="session")
def read_data_naive(timestamp_data_naive):
    binary = serialize(schema, timestamp_data_naive)
    return deserialize(schema, binary)


def test_timestamp_micros_tz_input(timestamp_data, read_data):
    original = timestamp_data["timestamp-micros"]
    assert original.tzinfo is not None
    read = read_data["timestamp-micros"]
    assert read.tzinfo is not None
    assert original == read
    read_in_test_tz = read.astimezone(tst)
    assert original == read_in_test_tz


def test_timestamp_millis_tz_input(timestamp_data, read_data):
    original = timestamp_data["timestamp-millis"]
    assert original.tzinfo is not None
    read = read_data["timestamp-millis"]
    assert read.tzinfo is not None
    assert original == read
    read_in_test_tz = read.astimezone(tst)
    assert original == read_in_test_tz


def test_timestamp_micros_naive_input(timestamp_data_naive, read_data_naive):
    original = timestamp_data_naive["timestamp-micros"]
    assert original.tzinfo is None
    read = read_data_naive["timestamp-micros"]
    assert read.tzinfo is not None
    assert_naive_datetime_equal_to_tz_datetime(original, read)


def test_timestamp_millis_naive_input(timestamp_data_naive, read_data_naive):
    original = timestamp_data_naive["timestamp-millis"]
    assert original.tzinfo is None
    read = read_data_naive["timestamp-millis"]
    assert read.tzinfo is not None
    assert_naive_datetime_equal_to_tz_datetime(original, read)


@pytest.mark.parametrize("logical_type", ["timestamp-millis", "timestamp-micros"])
def test_naive_input_is_local_time(logical_type):
    """https://github.com/fastavro/fastavro/issues/642"""
    code = f"""
from datetime import datetime
from io import BytesIO
import fastavro
schema = {{"type": "long", "logicalType": "{logical_type}"}}
for data in (datetime(2022, 7, 3), datetime(1960, 1, 1)):
    fo = BytesIO()
    fastavro.schemaless_writer(fo, schema, data)
    fo.seek(0)
    print(fastavro.schemaless_reader(fo, schema))
"""
    # The time zone has to be set before Python starts, Windows has no tzset
    output = subprocess.check_output(
        [sys.executable, "-c", code], env={**os.environ, "TZ": "EST5EDT"}
    )
    assert output.decode().splitlines() == [
        "2022-07-03 04:00:00+00:00",
        "1960-01-01 05:00:00+00:00",
    ]


@pytest.mark.parametrize("tz,offset", [("EST5", 5), ("JST-9", -9)])
def test_naive_early_timestamps_respect_process_timezone(tz, offset):
    # Use two process zones so the host zone cannot hide the discrepancy.
    # Read the raw Avro long to check the exact fractional value.
    code = """
from datetime import datetime
from io import BytesIO
from fastavro import schemaless_reader, schemaless_writer

for data in (datetime(1960, 1, 1, microsecond=123456),
             datetime(1970, 1, 1, microsecond=123456)):
    for logical_type in ("timestamp-millis", "timestamp-micros"):
        buf = BytesIO()
        schemaless_writer(buf, {"type": "long", "logicalType": logical_type}, data)
        buf.seek(0)
        print(schemaless_reader(buf, "long"))
"""
    output = subprocess.check_output(
        [sys.executable, "-c", code], env={**os.environ, "TZ": tz}
    )
    expected = []
    for days in ((datetime.date(1960, 1, 1) - datetime.date(1970, 1, 1)).days, 0):
        seconds = days * 86400 + offset * 3600
        expected.extend([seconds * 1000 + 123, seconds * 1000000 + 123456])
    assert [int(line) for line in output.splitlines()] == expected


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="requires time.tzset()")
def test_earliest_naive_timestamp(monkeypatch):
    # At year 1, timestamp()'s local-time lookback can fall outside datetime's
    # range even when the seconds value is representable as an Avro long.
    try:
        with monkeypatch.context() as env:
            env.setenv("TZ", "UTC0")
            time.tzset()
            actual = prepare_timestamp_micros(datetime.datetime.min, {})
    finally:
        time.tzset()
    days = (datetime.date.min - datetime.date(1970, 1, 1)).days
    assert actual == days * 86400 * MCS_PER_SECOND


@pytest.mark.skipif(
    not hasattr(time, "tzset") or sys.platform == "win32",
    reason="requires time.tzset()",
)
@pytest.mark.parametrize("logical_type", ["timestamp-millis", "timestamp-micros"])
def test_naive_datetime_fold(logical_type):
    """https://github.com/fastavro/fastavro/issues/974"""
    ts_schema = {"type": "long", "logicalType": logical_type}
    dt0 = datetime.datetime(2022, 11, 6, 1, 30, 0, 123000, fold=0)
    dt1 = datetime.datetime(2022, 11, 6, 1, 30, 0, 123000, fold=1)

    previous_tz = os.environ.get("TZ")
    os.environ["TZ"] = "EST5EDT,M3.2.0/2,M11.1.0/2"
    time.tzset()
    try:
        res0 = deserialize(ts_schema, serialize(ts_schema, dt0))
        res1 = deserialize(ts_schema, serialize(ts_schema, dt1))
    finally:
        if previous_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous_tz
        time.tzset()

    assert res0 == datetime.datetime(2022, 11, 6, 5, 30, 0, 123000, tzinfo=timezone.utc)
    assert res1 == datetime.datetime(2022, 11, 6, 6, 30, 0, 123000, tzinfo=timezone.utc)
    assert res1 - res0 == datetime.timedelta(hours=1)


@pytest.mark.skipif(
    not hasattr(time, "tzset") or sys.platform == "win32",
    reason="requires time.tzset()",
)
def test_prepare_naive_datetime_fold():
    """https://github.com/fastavro/fastavro/issues/974"""
    dt0 = datetime.datetime(2022, 11, 6, 1, 30, 0, 123000, fold=0)
    dt1 = datetime.datetime(2022, 11, 6, 1, 30, 0, 123000, fold=1)
    millis_schema = {"type": "long", "logicalType": "timestamp-millis"}
    micros_schema = {"type": "long", "logicalType": "timestamp-micros"}

    previous_tz = os.environ.get("TZ")
    os.environ["TZ"] = "EST5EDT,M3.2.0/2,M11.1.0/2"
    time.tzset()
    try:
        ms0 = prepare_timestamp_millis(dt0, millis_schema)
        ms1 = prepare_timestamp_millis(dt1, millis_schema)
        us0 = prepare_timestamp_micros(dt0, micros_schema)
        us1 = prepare_timestamp_micros(dt1, micros_schema)
    finally:
        if previous_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous_tz
        time.tzset()

    assert ms0 == 1667712600123
    assert ms1 == 1667716200123
    assert ms1 - ms0 == 3600 * MLS_PER_SECOND
    assert us0 == 1667712600123000
    assert us1 == 1667716200123000
    assert us1 - us0 == 3600 * MCS_PER_SECOND


def test_prepare_timestamp_micros():
    # seconds from epoch == 1234567890
    reference_time = datetime.datetime(2009, 2, 13, 23, 31, 30, tzinfo=timezone.utc)
    mcs_from_epoch = 1234567890 * MCS_PER_SECOND
    assert prepare_timestamp_micros(reference_time, schema) == mcs_from_epoch
    timestamp_tst = reference_time.astimezone(tst)
    assert prepare_timestamp_micros(reference_time, schema) == prepare_timestamp_micros(
        timestamp_tst, schema
    )


def test_prepare_timestamp_millis():
    # seconds from epoch == 1234567890
    reference_time = datetime.datetime(2009, 2, 13, 23, 31, 30, tzinfo=timezone.utc)
    mcs_from_epoch = 1234567890 * MLS_PER_SECOND
    assert prepare_timestamp_millis(reference_time, schema) == mcs_from_epoch
    timestamp_tst = reference_time.astimezone(tst)
    assert prepare_timestamp_millis(reference_time, schema) == prepare_timestamp_millis(
        timestamp_tst, schema
    )


@pytest.mark.parametrize(
    "my_date",
    [
        datetime.datetime(1974, 4, 4, 0, 0, 0, 1000, tzinfo=timezone.utc),
        datetime.datetime(2515, 1, 1, 0, 0, 0, 37000, tzinfo=timezone.utc),
        datetime.datetime(881, 1, 1, 0, 0, 0, 257000, tzinfo=timezone.utc),
        datetime.datetime(2243, 1, 1, 0, 0, 0, 64000, tzinfo=timezone.utc),
    ],
)
def test_problematic_timestamp_millis(my_date):
    schema = {
        "fields": [
            {
                "name": "timestamp-millis",
                "type": {"type": "long", "logicalType": "timestamp-millis"},
            },
            {
                "name": "timestamp-micros",
                "type": {"type": "long", "logicalType": "timestamp-micros"},
            },
        ],
        "name": "test_problematic_timestamp_millis",
        "type": "record",
    }

    binary = serialize(
        schema, {"timestamp-millis": my_date, "timestamp-micros": my_date}
    )
    roundtrip_data = deserialize(schema, binary)

    assert my_date == roundtrip_data["timestamp-millis"]
    assert my_date == roundtrip_data["timestamp-micros"]


@pytest.mark.parametrize(
    "my_date",
    [
        datetime.datetime(1974, 4, 4, 0, 0, 0, 1000),
        datetime.datetime(2515, 1, 1, 0, 0, 0, 37000),
        datetime.datetime(2243, 1, 1, 0, 0, 0, 64000),
    ],
)
def test_problematic_timestamp_millis_naive_time(my_date):
    schema = {
        "fields": [
            {
                "name": "timestamp-millis",
                "type": {"type": "long", "logicalType": "timestamp-millis"},
            },
            {
                "name": "timestamp-micros",
                "type": {"type": "long", "logicalType": "timestamp-micros"},
            },
        ],
        "name": "test_problematic_timestamp_millis",
        "type": "record",
    }

    binary = serialize(
        schema, {"timestamp-millis": my_date, "timestamp-micros": my_date}
    )
    roundtrip_data = deserialize(schema, binary)

    assert_naive_datetime_equal_to_tz_datetime(
        my_date, roundtrip_data["timestamp-millis"]
    )
    assert_naive_datetime_equal_to_tz_datetime(
        my_date, roundtrip_data["timestamp-micros"]
    )
