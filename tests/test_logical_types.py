import io

import fastavro
from fastavro import _logical_writers_py, _write_py
from fastavro.__main__ import CleanJSONEncoder
import json
import pytest

from decimal import Decimal
from io import BytesIO
from uuid import UUID, uuid4
import datetime
import sys
from datetime import timezone, timedelta
import numpy as np

from .conftest import assert_naive_datetime_equal_to_tz_datetime

schema = {
    "fields": [
        {"name": "date", "type": {"type": "int", "logicalType": "date"}},
        {
            "name": "timestamp-millis",
            "type": {"type": "long", "logicalType": "timestamp-millis"},
        },
        {
            "name": "timestamp-micros",
            "type": {"type": "long", "logicalType": "timestamp-micros"},
        },
        {"name": "uuid", "type": {"type": "string", "logicalType": "uuid"}},
        {"name": "time-millis", "type": {"type": "int", "logicalType": "time-millis"}},
        {"name": "time-micros", "type": {"type": "long", "logicalType": "time-micros"}},
    ],
    "namespace": "namespace",
    "name": "name",
    "type": "record",
}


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


def test_logical_types():
    data1 = {
        "date": datetime.date.today(),
        "timestamp-millis": datetime.datetime.now(),
        "timestamp-micros": datetime.datetime.now(),
        "uuid": uuid4(),
        "time-millis": datetime.datetime.now().time(),
        "time-micros": datetime.datetime.now().time(),
    }
    binary = serialize(schema, data1)
    data2 = deserialize(schema, binary)
    assert data1["date"] == data2["date"]
    assert_naive_datetime_equal_to_tz_datetime(
        data1["timestamp-micros"],
        data2["timestamp-micros"],
    )
    assert (
        int(data1["timestamp-millis"].microsecond / 1000) * 1000
        == data2["timestamp-millis"].microsecond
    )
    assert (
        int(data1["time-millis"].microsecond / 1000) * 1000
        == data2["time-millis"].microsecond
    )


FIXED_UUID_SCHEMA = {
    "type": "fixed",
    "name": "FixedUuid",
    "size": 16,
    "logicalType": "uuid",
}


def test_fixed_uuid_schemaless_roundtrip_and_layout():
    value = uuid4()

    binary = serialize(FIXED_UUID_SCHEMA, value)

    assert binary == value.bytes
    result = deserialize(FIXED_UUID_SCHEMA, binary)
    assert result == value
    assert isinstance(result, UUID)


def test_fixed_uuid_bytes_passthrough():
    value = uuid4()

    binary = serialize(FIXED_UUID_SCHEMA, value.bytes)

    assert binary == value.bytes
    assert deserialize(FIXED_UUID_SCHEMA, binary) == value


def test_fixed_uuid_writer_reader_roundtrip():
    value = uuid4()
    output = BytesIO()

    fastavro.writer(output, FIXED_UUID_SCHEMA, [value])
    output.seek(0)

    assert list(fastavro.reader(output)) == [value]


@pytest.mark.parametrize("value", [None, uuid4()])
def test_fixed_uuid_union(value):
    schema = ["null", FIXED_UUID_SCHEMA]

    assert deserialize(schema, serialize(schema, value)) == value


@pytest.mark.parametrize(
    "schema",
    [
        [FIXED_UUID_SCHEMA, "string"],
        ["string", FIXED_UUID_SCHEMA],
    ],
)
def test_fixed_uuid_union_preserves_hex_looking_string(schema):
    value = "ab" * 16

    result = deserialize(schema, serialize(schema, value))

    assert result == value
    assert isinstance(result, str)


def test_invalid_fixed_uuid_size_is_ignored():
    schema = {
        "type": "fixed",
        "name": "InvalidFixedUuid",
        "size": 15,
        "logicalType": "uuid",
    }
    value = b"0123456789abcde"

    result = deserialize(schema, serialize(schema, value))

    assert result == value
    assert isinstance(result, bytes)


def test_fixed_uuid_named_type_reuse_with_namespace():
    schema = {
        "type": "record",
        "name": "UuidPair",
        "namespace": "example",
        "fields": [
            {"name": "first", "type": FIXED_UUID_SCHEMA},
            {"name": "second", "type": "example.FixedUuid"},
        ],
    }
    first = uuid4()
    second = uuid4()

    result = deserialize(schema, serialize(schema, {"first": first, "second": second}))

    assert result == {"first": first, "second": second}


def test_fixed_uuid_wrong_length_bytes():
    with pytest.raises(ValueError, match="does not match schema size"):
        serialize(FIXED_UUID_SCHEMA, b"too short")


def test_not_logical_ints():
    data1 = {
        "date": 1,
        "timestamp-millis": 2,
        "timestamp-micros": 3,
        "uuid": uuid4(),
        "time-millis": 4,
        "time-micros": 5,
    }
    binary = serialize(schema, data1)
    data2 = deserialize(schema, binary)
    # 1 day since 1970-1-1
    assert data2["date"] == datetime.date(1970, 1, 2)


schema_null = {
    "fields": [
        {"name": "date", "type": ["null", {"type": "int", "logicalType": "date"}]},
    ],
    "namespace": "namespace",
    "name": "name",
    "type": "record",
}


def test_null():
    data1 = {
        # 'date': None,
    }
    binary = serialize(schema_null, data1)
    data2 = deserialize(schema_null, binary)
    assert data2["date"] is None


def test_not_null_datetime():
    data1 = {"date": datetime.datetime(2017, 1, 1)}
    binary = serialize(schema_null, data1)
    data2 = deserialize(schema_null, binary)
    assert data2["date"] == datetime.date(2017, 1, 1)


def test_not_null_date():
    data1 = {"date": datetime.date(2017, 1, 1)}
    binary = serialize(schema_null, data1)
    data2 = deserialize(schema_null, binary)
    assert data2["date"] == datetime.date(2017, 1, 1)


def test_ancient_datetime():
    schema_datetime = {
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

    data1 = {
        "timestamp-millis": datetime.datetime(1960, 1, 1),
        "timestamp-micros": datetime.datetime(1960, 1, 1),
    }
    binary = serialize(schema_datetime, data1)
    data2 = deserialize(schema_datetime, binary)

    assert_naive_datetime_equal_to_tz_datetime(
        data1["timestamp-millis"], data2["timestamp-millis"]
    )
    assert_naive_datetime_equal_to_tz_datetime(
        data1["timestamp-micros"], data2["timestamp-micros"]
    )


# test bytes decimal
schema_bytes_decimal = {
    "name": "n",
    "namespace": "namespace",
    "type": "bytes",
    "logicalType": "decimal",
    "precision": 20,
    "scale": 3,
}


@pytest.mark.parametrize(
    "input_data, expected_binary",
    [
        (Decimal("0.0"), b"\x02\x00"),
        (Decimal("-0.0"), b"\x02\x00"),
        (Decimal("0.1"), b"\x02d"),
        (Decimal("-0.1"), b"\x02\x9c"),
        (Decimal("0.2"), b"\x04\x00\xc8"),
        (Decimal("-0.2"), b"\x04\xff8"),
        (Decimal("0.456"), b"\x04\x01\xc8"),
        (Decimal("-0.456"), b"\x04\xfe8"),
        (Decimal("2.55"), b"\x04\t\xf6"),
        (Decimal("-2.55"), b"\x04\xf6\n"),
        (Decimal("2.90"), b"\x04\x0bT"),
        (Decimal("-2.90"), b"\x04\xf4\xac"),
        (Decimal("123.456"), b"\x06\x01\xe2@"),
        (Decimal("-123.456"), b"\x06\xfe\x1d\xc0"),
        (Decimal("3245.234"), b"\x061\x84\xb2"),
        (Decimal("-3245.234"), b"\x06\xce{N"),
        (Decimal("9999999999999999.456"), b"\x12\x00\x8a\xc7#\x04\x89\xe7\xfd\xe0"),
        (Decimal("-999999999999999.456"), b"\x10\xf2\x1fILX\x9c\x02 "),
    ],
)
def test_bytes_decimal(input_data, expected_binary):
    binary = serialize(schema_bytes_decimal, input_data)
    assert binary == expected_binary
    output_data = deserialize(schema_bytes_decimal, binary)
    assert input_data == output_data


def test_decimal_read_isolates_precision():
    read_decimal = fastavro.read.LOGICAL_READERS["bytes-decimal"]

    class Scale(int):
        def __neg__(self):
            # Interleave a second read just before the first value is scaled.
            # This reproduces a thread switch without relying on its timing.
            read_decimal(b"\x01", {"precision": 2})
            return super().__neg__()

    schema = {"precision": 5, "scale": Scale(2)}
    data = (12345).to_bytes(2, "big")
    assert read_decimal(data, schema) == Decimal("123.45")


def test_bytes_decimal_scale():
    data1 = Decimal("123.456678")  # does not fit scale
    with pytest.raises(ValueError):
        serialize(schema_bytes_decimal, data1)


def test_bytes_decimal_precision():
    data1 = Decimal("123456789012345678.901")  # does not fit precision
    with pytest.raises(ValueError):
        serialize(schema_bytes_decimal, data1)


@pytest.mark.parametrize("decimal_type", ["bytes", "fixed"])
def test_decimal_precision_counts_scale_digits(decimal_type):
    """precision limits the digits of the unscaled value, so integer digits
    and the zeros added to reach the scale both count"""
    schema = {
        "name": "n",
        "type": decimal_type,
        "logicalType": "decimal",
        "precision": 4,
        "scale": 2,
    }
    if decimal_type == "fixed":
        schema["size"] = 8

    for data in [Decimal("123"), Decimal("-100"), Decimal("1E+2")]:
        with pytest.raises(ValueError):
            serialize(schema, data)

    for data in [Decimal("99"), Decimal("-99.99"), Decimal("0"), Decimal("0.00")]:
        assert deserialize(schema, serialize(schema, data)) == data


schema_bytes_decimal_leftmost = {
    "name": "n",
    "namespace": "namespace",
    "type": "bytes",
    "logicalType": "decimal",
    "precision": 18,
    "scale": 6,
}


def test_bytes_decimal_leftmost():
    binary = serialize(schema_bytes_decimal_leftmost, b"\xd5F\x80")
    data2 = deserialize(schema_bytes_decimal_leftmost, binary)
    assert Decimal("-2.80") == data2


# test fixed decimal
schema_fixed_decimal = {
    "name": "n",
    "namespace": "namespace",
    "type": "fixed",
    "size": 8,
    "logicalType": "decimal",
    "precision": 15,
    "scale": 3,
}


def test_fixed_decimal_negative():
    data1 = Decimal("-2.90")
    binary = serialize(schema_fixed_decimal, data1)
    data2 = deserialize(schema_fixed_decimal, binary)
    assert data1 == data2
    assert len(binary) == schema_fixed_decimal["size"]


def test_fixed_decimal_zero():
    data1 = Decimal("0.0")
    binary = serialize(schema_fixed_decimal, data1)
    data2 = deserialize(schema_fixed_decimal, binary)
    assert data1 == data2
    assert len(binary) == schema_fixed_decimal["size"]


@pytest.mark.parametrize(
    "data",
    [
        Decimal("-0"),
        Decimal("-0.0"),
        Decimal("-0.000"),
        # rounding a small negative amount to the schema scale gives -0.000
        Decimal("-0.0004").quantize(Decimal("0.001")),
    ],
)
def test_fixed_decimal_negative_zero(data):
    """A negative zero has an unscaled value of 0, so like with bytes decimals
    it has to be written as zero and not as a negative number"""
    expected_binary = b"\x00" * schema_fixed_decimal["size"]
    binary = serialize(schema_fixed_decimal, data)
    assert binary == expected_binary
    assert deserialize(schema_fixed_decimal, binary) == data
    assert (
        _logical_writers_py.prepare_fixed_decimal(data, schema_fixed_decimal)
        == expected_binary
    )


def test_fixed_decimal_positive():
    data1 = Decimal("123.456")
    binary = serialize(schema_fixed_decimal, data1)
    data2 = deserialize(schema_fixed_decimal, binary)
    assert data1 == data2
    assert len(binary) == schema_fixed_decimal["size"]


def test_fixed_decimal_scale():
    data1 = Decimal("123.456678")  # does not fit scale
    with pytest.raises(ValueError):
        serialize(schema_fixed_decimal, data1)


def test_fixed_decimal_precision():
    data1 = Decimal("123456789012345678.901")  # does not fit precision
    with pytest.raises(ValueError):
        serialize(schema_fixed_decimal, data1)


schema_fixed_decimal_leftmost = {
    "name": "n",
    "namespace": "namespace",
    "type": "fixed",
    "size": 8,
    "logicalType": "decimal",
    "precision": 18,
    "scale": 6,
}


def test_fixed_decimal_binary():
    binary = serialize(schema_fixed_decimal_leftmost, b"\xff\xff\xff\xff\xff\xd5F\x80")
    data2 = deserialize(schema_fixed_decimal_leftmost, binary)
    assert Decimal("-2.80") == data2


def test_clean_json_list():
    values = [
        datetime.datetime.now(),
        datetime.date.today(),
        uuid4(),
        Decimal("1.23"),
        bytes(b"\x00\x01\x61\xff"),
    ]
    str_values = [
        values[0].isoformat(),
        values[1].isoformat(),
        str(values[2]),
        str(values[3]),
        values[4].decode("iso-8859-1"),
    ]
    assert json.dumps(values, cls=CleanJSONEncoder) == json.dumps(str_values)


def test_clean_json_dict():
    values = {
        "1": datetime.datetime.now(),
        "2": datetime.date.today(),
        "3": uuid4(),
        "4": Decimal("1.23"),
        "5": bytes(b"\x00\x01\x61\xff"),
    }
    str_values = {
        "1": values["1"].isoformat(),
        "2": values["2"].isoformat(),
        "3": str(values["3"]),
        "4": str(values["4"]),
        "5": values["5"].decode("iso-8859-1"),
    }
    assert json.dumps(values, cls=CleanJSONEncoder) == json.dumps(str_values)


def test_unknown_logical_type():
    unknown_type_schema = {
        "type": "record",
        "name": "t_customers",
        "fields": [
            {
                "name": "name",
                "type": {"type": "string", "logicalType": "varchar", "maxLength": 200},
            },
            {
                "name": "address",
                "type": {
                    "type": "record",
                    "name": "t_address",
                    "fields": [
                        {
                            "name": "street",
                            "type": {
                                "type": "string",
                                "logicalType": "varchar",
                                "maxLength": 240,
                            },
                        },
                        {
                            "name": "city",
                            "type": {
                                "type": "string",
                                "logicalType": "varchar",
                                "maxLength": 80,
                            },
                        },
                        {
                            "name": "zip",
                            "type": {
                                "type": "string",
                                "logicalType": "varchar",
                                "maxLength": 18,
                            },
                        },
                    ],
                },
            },
        ],
    }

    data1 = {
        "name": "foo",
        "address": {"street": "123 street", "city": "city", "zip": "00000"},
    }
    converted = serialize(unknown_type_schema, data1)
    data2 = deserialize(unknown_type_schema, converted)
    assert data1 == data2


def test_default_scale_value():
    schema = {
        "name": "test_default_scale_value",
        "type": "fixed",
        "size": 8,
        "logicalType": "decimal",
        "precision": 15,
    }

    data1 = Decimal("-2")
    binary = serialize(schema, data1)
    data2 = deserialize(schema, binary)
    assert data1 == data2


def test_date_as_string():
    schema = {"name": "test_date_as_string", "type": "int", "logicalType": "date"}

    data1 = "2019-05-06"
    binary = serialize(schema, data1)
    data2 = deserialize(schema, binary)
    assert datetime.date(2019, 5, 6) == data2


@pytest.mark.skipif(
    hasattr(sys, "pypy_version_info"), reason="pandas takes forever to install on pypy"
)
def test_pandas_datetime():
    """https://github.com/gojek/feast/pull/490#issuecomment-590623525"""

    # Import here as pandas is not installed on pypy for testing
    import pandas as pd

    schema = {
        "fields": [
            {
                "name": "timestamp-micros",
                "type": ["null", {"type": "long", "logicalType": "timestamp-micros"}],
            }
        ],
        "name": "test_pandas_datetime",
        "type": "record",
    }

    data1 = {
        "timestamp-micros": pd.to_datetime(
            datetime.datetime.utcnow().replace(tzinfo=timezone.utc)
        )
    }
    assert serialize(schema, data1)


def test_local_timestamp_millis():
    schema = {"type": "long", "logicalType": "local-timestamp-millis"}

    tz_naive = datetime.datetime(1970, 1, 1, 1)
    binary = serialize(schema, tz_naive)
    data2 = deserialize(schema, binary)
    assert tz_naive == data2

    tz_aware = datetime.datetime(1970, 1, 1, 1, tzinfo=timezone(timedelta(hours=5)))
    binary = serialize(schema, tz_aware)
    data2 = deserialize(schema, binary)
    assert tz_naive == data2

    binary = serialize(schema, 3600 * 1000)
    data2 = deserialize(schema, binary)
    assert tz_naive == data2


def test_local_timestamp_micros():
    schema = {"type": "long", "logicalType": "local-timestamp-micros"}

    tz_naive = datetime.datetime(1970, 1, 1, 1)
    binary = serialize(schema, tz_naive)
    data2 = deserialize(schema, binary)
    assert tz_naive == data2

    tz_aware = datetime.datetime(1970, 1, 1, 1, tzinfo=timezone(timedelta(hours=5)))
    binary = serialize(schema, tz_aware)
    data2 = deserialize(schema, binary)
    assert tz_naive == data2

    binary = serialize(schema, 3600 * 1000 * 1000)
    data2 = deserialize(schema, binary)
    assert tz_naive == data2


class Interface:
    def __init__(self, array_interface):
        array_interface["shape"] = tuple(array_interface["shape"])
        self.__array_interface__ = array_interface


def read_ndarray(data, writer_schema, reader_schema):
    return np.array(Interface(data))


def prepare_ndarray(data, schema):
    if hasattr(data, "__array_interface__"):
        array_interface = data.__array_interface__.copy()
        array_interface["data"] = data.tobytes()
        array_interface["shape"] = list(array_interface["shape"])
        return array_interface
    else:
        return data


fastavro.read.LOGICAL_READERS["record-ndarray"] = read_ndarray
fastavro.write.LOGICAL_WRITERS["record-ndarray"] = prepare_ndarray


def test_ndarray():
    schema = {
        "type": "record",
        "name": "ndarray",
        "fields": [
            {"name": "shape", "type": {"type": "array", "items": "int"}},
            {"name": "typestr", "type": "string"},
            {"name": "data", "type": "bytes"},
            {"name": "version", "type": "int"},
        ],
        "logicalType": "ndarray",
    }

    one_d = np.linspace(0, 1, 10)
    binary = serialize(schema, one_d)
    data2 = deserialize(schema, binary)
    np.testing.assert_equal(one_d, data2)

    two_d = np.linspace(0, 1, 10).reshape(2, 5)
    binary = serialize(schema, two_d)
    data2 = deserialize(schema, binary)
    np.testing.assert_equal(two_d, data2)


def test_ndarray_union():
    schema = [
        "float",
        {
            "type": "record",
            "name": "ndarray",
            "fields": [
                {"name": "shape", "type": {"type": "array", "items": "int"}},
                {"name": "typestr", "type": "string"},
                {"name": "data", "type": "bytes"},
                {"name": "version", "type": "int"},
            ],
            "logicalType": "ndarray",
        },
    ]

    one_d = np.linspace(0, 1, 10)
    binary = serialize(schema, one_d)
    data2 = deserialize(schema, binary)
    np.testing.assert_equal(one_d, data2)

    two_d = np.linspace(0, 1, 10).reshape(2, 5)
    binary = serialize(schema, two_d)
    data2 = deserialize(schema, binary)
    np.testing.assert_equal(two_d, data2)


def test_custom_logical_type_json_reader():
    """https://github.com/fastavro/fastavro/issues/597"""

    def decode_custom_json(data, *args, **kwargs):
        return json.loads(data)

    custom_schema = {
        "name": "Issue",
        "type": "record",
        "fields": [
            {
                "name": "issue_json",
                "default": "{}",
                "type": {"type": "string", "logicalType": "custom-json"},
            },
        ],
    }

    fastavro.read.LOGICAL_READERS["string-custom-json"] = decode_custom_json

    custom_json_object = {
        "issue_json": '{"key": "value"}',
    }

    sio = io.StringIO(json.dumps(custom_json_object))
    re1 = fastavro.json_reader(fo=sio, schema=custom_schema)
    assert next(re1) == {"issue_json": {"key": "value"}}


duration_schema = {
    "name": "Time since",
    "type": "record",
    "fields": [
        {
            "name": "since",
            "type": {
                "type": "fixed",
                "name": "Duration",
                "size": 12,
                "logicalType": "duration",
            },
        }
    ],
}


def test_duration():
    data1 = {
        "since": datetime.timedelta(
            days=40, hours=1, minutes=5, seconds=10, milliseconds=570
        )
    }
    binary = serialize(duration_schema, data1)
    data2 = deserialize(duration_schema, binary)

    assert isinstance(data2, dict)
    td1, td2 = data1["since"], data2["since"]

    assert isinstance(td2, datetime.timedelta)
    assert td2.total_seconds() == td1.total_seconds()


def test_duration_raw_bytes():
    one_hour = b"\x00\x00\x00\x00\x00\x00\x00\x00\x80\xee\x36\x00"
    seconds_per_hour = 3600
    data1 = {"since": one_hour}
    binary = serialize(duration_schema, data1)
    data2 = deserialize(duration_schema, binary)
    assert isinstance(data2, dict)

    td2 = data2["since"]
    assert isinstance(td2, datetime.timedelta)
    assert td2.total_seconds() == seconds_per_hour


@pytest.mark.parametrize(
    "prepare_duration",
    [
        fastavro.write.LOGICAL_WRITERS["fixed-duration"],
        _logical_writers_py.prepare_duration,
    ],
)
@pytest.mark.parametrize(
    "negative",
    [
        datetime.timedelta(days=-1),
        datetime.timedelta(seconds=-1),
        datetime.timedelta(microseconds=-1),
        datetime.timedelta(days=-40, hours=3),
    ],
)
def test_duration_negative_timedelta_raises(prepare_duration, negative):
    """An Avro duration is made of unsigned integers, so a negative
    timedelta cannot be represented and must not be written as garbage."""
    with pytest.raises(ValueError, match="Negative timedelta"):
        prepare_duration(negative, duration_schema["fields"][0]["type"])

    with pytest.raises(ValueError, match="Negative timedelta"):
        serialize(duration_schema, {"since": negative})


def test_duration_zero():
    data = {"since": datetime.timedelta(0)}
    binary = serialize(duration_schema, data)
    assert deserialize(duration_schema, binary) == data


uuid_schema = {"type": "string", "logicalType": "uuid"}
invalid_uuid = "04a8a52b-6149-4831-b75f-b9a451e2d3ZZ"


@pytest.mark.parametrize(
    "writer", [fastavro.schemaless_writer, _write_py.schemaless_writer]
)
def test_invalid_uuid_string_is_not_written(writer):
    """https://github.com/fastavro/fastavro/issues/838"""
    with pytest.raises(
        ValueError, match="badly formed hexadecimal UUID string|invalid literal"
    ):
        writer(BytesIO(), uuid_schema, invalid_uuid)


@pytest.mark.parametrize(
    "writer", [fastavro.schemaless_writer, _write_py.schemaless_writer]
)
def test_valid_uuid_string_is_written_unchanged(writer):
    value = uuid4()
    bio = BytesIO()
    writer(bio, uuid_schema, str(value))
    bio.seek(0)
    assert fastavro.schemaless_reader(bio, uuid_schema) == value


@pytest.mark.parametrize(
    "writer", [fastavro.schemaless_writer, _write_py.schemaless_writer]
)
def test_union_skips_uuid_branch_for_invalid_uuid(writer):
    schema = [uuid_schema, "string"]
    bio = BytesIO()
    writer(bio, schema, invalid_uuid)
    bio.seek(0)
    assert fastavro.schemaless_reader(bio, schema) == invalid_uuid
