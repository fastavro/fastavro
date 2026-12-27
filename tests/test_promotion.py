from io import BytesIO
import fastavro
import pytest


def roundtrip(record, writer_schema, reader_schema):
    new_file = BytesIO()
    fastavro.writer(new_file, writer_schema, [record])
    new_file.seek(0)

    new_records = list(fastavro.reader(new_file, reader_schema))
    return new_records[0]


def test_int_promotion():
    int_schema = {
        "type": "int",
    }

    long_schema = {
        "type": "long",
    }

    result = roundtrip(1, int_schema, long_schema)
    assert result == 1
    assert isinstance(result, int)

    float_schema = {
        "type": "float",
    }

    result = roundtrip(1, int_schema, float_schema)
    assert result == 1.0
    assert isinstance(result, float)

    double_schema = {
        "type": "double",
    }

    result = roundtrip(1, int_schema, double_schema)
    assert result == 1.0
    # Python doesn't have a double type, but float is close enough
    assert isinstance(result, float)


def test_long_promotion():
    long_schema = {
        "type": "long",
    }

    float_schema = {
        "type": "float",
    }

    result = roundtrip(1, long_schema, float_schema)
    assert result == 1.0
    assert isinstance(result, float)

    double_schema = {
        "type": "double",
    }

    result = roundtrip(1, long_schema, double_schema)
    assert result == 1.0
    # Python doesn't have a double type, but float is close enough
    assert isinstance(result, float)


def test_float_promotion():
    float_schema = {
        "type": "float",
    }

    double_schema = {
        "type": "double",
    }

    result = roundtrip(1.0, float_schema, double_schema)
    assert result == 1.0
    # Python doesn't have a double type, but float is close enough
    assert isinstance(result, float)


def test_string_promotion():
    string_schema = {
        "type": "string",
    }

    bytes_schema = {
        "type": "bytes",
    }

    result = roundtrip("foo", string_schema, bytes_schema)
    assert result == b"foo"
    assert isinstance(result, bytes)


def test_bytes_promotion():
    bytes_schema = {
        "type": "bytes",
    }

    string_schema = {
        "type": "string",
    }

    result = roundtrip(b"foo", bytes_schema, string_schema)
    assert result == "foo"


@pytest.mark.parametrize(
    "writer_type,reader_union,value",
    [
        (["string", "bytes"], ["string", "bytes"], b"\xff"),
        (["bytes", "string"], ["bytes", "string"], "ab"),
        (["null", "long"], ["null", "float", "long"], 2**53 + 1),
        ("int", ["double", "int"], 1),
        ("bytes", ["string", {"type": "bytes"}], b"\xff"),
    ],
)
def test_reader_union_prefers_the_writer_type_to_a_promotion(
    writer_type, reader_union, value
):
    def record(field_type):
        return {
            "type": "record",
            "name": "test_prefers_writer_type",
            "fields": [{"name": "v", "type": field_type}],
        }

    result = roundtrip({"v": value}, record(writer_type), record(reader_union))["v"]

    assert result == value
    assert type(result) is type(value)


@pytest.mark.parametrize("writer_type", ["long", ["null", "long"]])
def test_reader_union_still_promotes_when_writer_type_is_absent(writer_type):
    def record(field_type):
        return {
            "type": "record",
            "name": "test_promotes_when_absent",
            "fields": [{"name": "v", "type": field_type}],
        }

    result = roundtrip(
        {"v": 9007199254740993}, record(writer_type), record(["double", "null"])
    )["v"]

    assert result == 9007199254740992.0
    assert isinstance(result, float)
