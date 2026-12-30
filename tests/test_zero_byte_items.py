from io import BytesIO
import json
import os
import subprocess
import sys

import fastavro
from fastavro import _read_common, _read_py
from fastavro._read_common import (
    DEFAULT_MAX_ZERO_BYTE_ITEMS,
    MAX_ZERO_BYTE_ITEMS_ENV,
)
from fastavro.io.binary_decoder import BinaryDecoder
from fastavro.read import _read as _reader

import pytest

EMPTY = {"type": "record", "name": "Empty", "fields": []}
ONLY_EMPTY = {
    "type": "record",
    "name": "OnlyEmpty",
    "fields": [{"name": "a", "type": "null"}, {"name": "b", "type": EMPTY}],
}
TWICE_EMPTY = {
    "type": "record",
    "name": "TwiceEmpty",
    "fields": [{"name": "a", "type": EMPTY}, {"name": "b", "type": "Empty"}],
}

both_readers = pytest.mark.parametrize(
    "read", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
no_byte_items = pytest.mark.parametrize(
    "items, value",
    [
        ("null", None),
        ({"type": "null"}, None),
        (EMPTY, {}),
        (ONLY_EMPTY, {"a": None, "b": {}}),
        (TWICE_EMPTY, {"a": {}, "b": {}}),
    ],
    ids=["null", "null dict", "empty", "only empty", "named reference"],
)


def encode_long(value):
    value = (value << 1) ^ (value >> 63)
    encoded = bytearray()
    while value > 0x7F:
        encoded.append(value & 0x7F | 0x80)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


def record_of(*types):
    return {
        "type": "record",
        "name": "Outer",
        "fields": [{"name": f"f{i}", "type": t} for i, t in enumerate(types)],
    }


def array_of(items):
    return {"type": "array", "items": items}


@pytest.fixture
def limit(monkeypatch):
    monkeypatch.setattr(_read_common, "MAX_ZERO_BYTE_ITEMS", 10)


@both_readers
@pytest.mark.parametrize("count", [DEFAULT_MAX_ZERO_BYTE_ITEMS + 1, (1 << 63) - 1])
def test_default_limit(read, count, monkeypatch):
    monkeypatch.setattr(
        _read_common, "MAX_ZERO_BYTE_ITEMS", DEFAULT_MAX_ZERO_BYTE_ITEMS
    )
    data = encode_long(count) + b"\x00"
    with pytest.raises(ValueError, match=MAX_ZERO_BYTE_ITEMS_ENV):
        read(BytesIO(data), array_of("null"))


@both_readers
@no_byte_items
def test_limit(read, items, value, limit):
    schema = array_of(items)
    assert read(BytesIO(encode_long(10) + b"\x00"), schema) == [value] * 10
    with pytest.raises(ValueError, match="limit for one datum is 10"):
        read(BytesIO(encode_long(11) + b"\x00"), schema)


@both_readers
def test_limit_with_block_size(read, limit):
    """A negative count is followed by the size of the block"""
    schema = array_of("null")
    assert read(BytesIO(encode_long(-10) + b"\x00\x00"), schema) == [None] * 10
    for count in (-11, -(1 << 63)):
        with pytest.raises(ValueError, match="limit for one datum is 10"):
            read(BytesIO(encode_long(count) + b"\x00\x00"), schema)


@both_readers
@pytest.mark.parametrize(
    "schema, first, second",
    [
        (array_of("null"), b"", b""),
        (record_of(array_of("null"), array_of("null")), b"", b"\x00"),
        (array_of(array_of("null")), b"\x04", b"\x00"),
        ({"type": "map", "values": array_of("null")}, b"\x04\x02a", b"\x00\x02b"),
        (array_of(["int", array_of("null")]), b"\x04\x02", b"\x00\x02"),
    ],
    ids=["blocks", "fields", "nested arrays", "map", "union"],
)
def test_limit_counts_the_whole_datum(read, schema, first, second, limit):
    end = b"\x00" * 3
    read(BytesIO(first + encode_long(5) + second + encode_long(5) + end), schema)
    with pytest.raises(ValueError, match="Cannot read 11 array items"):
        read(BytesIO(first + encode_long(5) + second + encode_long(6) + end), schema)


@both_readers
@no_byte_items
def test_limit_when_skipping_field(read, items, value, limit):
    schema = record_of(array_of("null"), array_of(items), "int")
    reader_schema = {
        "type": "record",
        "name": "Outer",
        "fields": [{"name": "f0", "type": array_of("null")}, schema["fields"][2]],
    }
    data = b"\x0a\x00%b\x00\x02"
    assert read(BytesIO(data % encode_long(5)), schema, reader_schema) == {
        "f0": [None] * 5,
        "f2": 1,
    }
    with pytest.raises(ValueError, match="Cannot read 11 array items"):
        read(BytesIO(data % encode_long(6)), schema, reader_schema)
    with pytest.raises(ValueError, match="Cannot read 11 array items"):
        read(BytesIO(data % (encode_long(-6) + b"\x00")), schema, reader_schema)


@both_readers
@pytest.mark.parametrize(
    "items, value",
    [
        ("int", 1),
        ("string", ""),
        (["null", "int"], None),
        (array_of("null"), []),
        (record_of("null", "int"), {"f0": None, "f1": 1}),
    ],
    ids=["int", "string", "union", "array", "record"],
)
def test_items_with_bytes_have_no_limit(read, items, value, limit):
    schema = array_of(items)
    fo = BytesIO()
    fastavro.schemaless_writer(fo, schema, [value] * 100)
    fo.seek(0)
    assert read(fo, schema) == [value] * 100


@both_readers
def test_record_that_contains_itself(read):
    """No value of this type can end, so reading one has to fail"""
    schema = array_of(
        {"type": "record", "name": "Loop", "fields": [{"name": "a", "type": "Loop"}]}
    )
    assert read(BytesIO(b"\x00"), schema) == []
    with pytest.raises(RecursionError):
        read(BytesIO(b"\x02\x00"), schema)


@both_readers
def test_long_chain_of_records(read):
    """Looking through a schema must not overflow the stack"""
    fields = [{"name": "r0", "type": ["null", EMPTY]}]
    previous = "Empty"
    for i in range(1, 100_000):
        record = {
            "type": "record",
            "name": f"R{i}",
            "fields": [{"name": "a", "type": previous}],
        }
        fields.append({"name": f"r{i}", "type": ["null", record]})
        previous = f"R{i}"
    fields.append({"name": "items", "type": array_of(previous)})
    schema = {"type": "record", "name": "Outer", "fields": fields}
    with pytest.raises(RecursionError):
        read(BytesIO(b"\x00" * 100_000 + b"\x02\x00"), schema)


@both_readers
def test_limit_for_record_with_the_name_of_a_type(read, limit):
    """A record can be called request, which is a word of the Avro protocols"""
    request = {"type": "record", "name": "request", "fields": []}
    schema = record_of(request, array_of("request"))
    with pytest.raises(ValueError, match="Cannot read 11 array items"):
        read(BytesIO(encode_long(11) + b"\x00"), schema)


@pytest.mark.parametrize("reader", [fastavro.reader, _read_py.reader])
@pytest.mark.parametrize(
    "named_schemas",
    [
        {"E": {"type": "null"}},
        {"E": {"type": "fixed", "name": "E", "size": 0}},
        {"E": {"type": "F"}, "F": {"type": "record", "name": "F", "fields": []}},
        {
            "E": {"type": "request", "name": "E", "fields": []},
            "request": {"type": "null"},
        },
    ],
    ids=["null", "fixed", "alias", "request"],
)
def test_limit_with_unchecked_schema_in_file(reader, named_schemas, limit):
    """A file can claim that its schema has been parsed already"""
    schema = {
        "type": "array",
        "items": "E",
        "__fastavro_parsed": True,
        "__named_schemas": named_schemas,
    }
    sync = b"s" * 16
    data = encode_long(11) + b"\x00"
    fo = BytesIO()
    fastavro.schemaless_writer(
        fo,
        fastavro.read.HEADER_SCHEMA,
        {
            "magic": fastavro.read.MAGIC,
            "meta": {"avro.schema": json.dumps(schema).encode()},
            "sync": sync,
        },
    )
    fo.write(b"\x02" + encode_long(len(data)) + data + sync)
    fo.seek(0)
    with pytest.raises(ValueError, match="Cannot read 11 array items"):
        list(reader(fo))


@pytest.mark.parametrize("reader", [fastavro.reader, _read_py.reader])
def test_limit_is_for_each_datum_of_a_file(reader, limit):
    schema = array_of("null")
    fo = BytesIO()
    fastavro.writer(fo, schema, [[None] * 10] * 3)
    fo.seek(0)
    assert list(reader(fo)) == [[None] * 10] * 3


@pytest.mark.parametrize("reader", [fastavro.block_reader, _read_py.block_reader])
def test_limit_is_for_each_datum_of_a_block(reader, limit):
    schema = array_of("null")
    fo = BytesIO()
    fastavro.writer(fo, schema, [[None] * 10] * 3 + [[None] * 11])
    fo.seek(0)
    records = iter(next(reader(fo)))
    assert [next(records) for _ in range(3)] == [[None] * 10] * 3
    with pytest.raises(ValueError, match="Cannot read 11 array items"):
        next(records)


def test_request_is_not_a_type_of_the_readers():
    """Otherwise the readers and takes_no_bytes would understand it differently"""
    assert "request" not in _read_py.READERS
    assert "request" not in _read_py.SKIPS


def test_skip_array_on_its_own(limit):
    fo = BytesIO(encode_long(11) + b"\x00")
    source = BinaryDecoder(fo) if _reader is _read_py else fo
    with pytest.raises(ValueError, match="Cannot read 11 array items"):
        _reader.skip_array(source, array_of("null"), {"writer": {}, "reader": {}})

    fo = BytesIO(b"\x04" + (encode_long(8) + b"\x00") * 2 + b"\x00")
    source = BinaryDecoder(fo) if _reader is _read_py else fo
    with pytest.raises(ValueError, match="Cannot read 16 array items"):
        _reader.skip_array(
            source, array_of(array_of("null")), {"writer": {}, "reader": {}}
        )


@pytest.mark.parametrize("value, limit", [("11", 11), ("0", 0)])
def test_limit_from_environment(value, limit, monkeypatch):
    monkeypatch.setenv(MAX_ZERO_BYTE_ITEMS_ENV, value)
    assert _read_common._max_zero_byte_items() == limit


@pytest.mark.parametrize("value", ["many", "", "-1", "1.5"])
def test_invalid_limit_is_ignored(value, monkeypatch):
    monkeypatch.setenv(MAX_ZERO_BYTE_ITEMS_ENV, value)
    with pytest.warns(UserWarning, match=MAX_ZERO_BYTE_ITEMS_ENV):
        limit = _read_common._max_zero_byte_items()
    assert limit == DEFAULT_MAX_ZERO_BYTE_ITEMS


def test_environment_is_used_on_import():
    code = "from fastavro import _read_common as c; print(c.MAX_ZERO_BYTE_ITEMS)"
    result = subprocess.run(
        [sys.executable, "-c", code],
        env={**os.environ, MAX_ZERO_BYTE_ITEMS_ENV: "11"},
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == "11"


@both_readers
def test_limit_of_zero(read, monkeypatch):
    monkeypatch.setattr(_read_common, "MAX_ZERO_BYTE_ITEMS", 0)
    assert read(BytesIO(b"\x00"), array_of("null")) == []
    with pytest.raises(ValueError, match="limit for one datum is 0"):
        read(BytesIO(b"\x02\x00"), array_of("null"))


def test_json_reader_has_no_limit(limit):
    """In JSON every item takes some text"""
    text = "[" + ", ".join(["null"] * 100) + "]"
    reader = fastavro.json_reader(text.splitlines(), array_of("null"))
    assert list(reader) == [[None] * 100]
