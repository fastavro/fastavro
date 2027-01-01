from io import BytesIO
from unittest.mock import Mock

import pytest

from fastavro import parse_schema, single_object_reader, single_object_writer
from fastavro.schema import UnknownType, fingerprint, to_parsing_canonical_form

# test_schema.avsc and test_message.bin from apache/avro share/test/data/messageV1.
SCHEMA = {
    "type": "record",
    "namespace": "org.apache.avro",
    "name": "TestMessage",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "name", "type": "string"},
        {"name": "tags", "type": {"type": "array", "items": "string"}},
    ],
}
MESSAGE = (
    b"\xc3\x01\xa9\x2d\xe1\xf8\xa2\x42\xf5\x3d"
    b"\x54\x08Bill\x04\x12dog_lover\x12cat_hater\x00"
)
RECORD = {"id": 42, "name": "Bill", "tags": ["dog_lover", "cat_hater"]}


def schema_fingerprint(schema):
    return fingerprint(to_parsing_canonical_form(schema), "CRC-64-AVRO")


def test_write_apache_avro_message():
    stream = Mock(spec=BytesIO)
    single_object_writer(stream, SCHEMA, RECORD)
    stream.write.assert_called_once_with(MESSAGE)


def test_read_apache_avro_message():
    assert (
        single_object_reader(BytesIO(MESSAGE), {"a92de1f8a242f53d": SCHEMA}) == RECORD
    )


def test_consecutive_messages_with_schema_evolution():
    v2 = {
        **SCHEMA,
        "fields": SCHEMA["fields"]
        + [{"name": "active", "type": "boolean", "default": True}],
    }
    writer_schemas = {schema_fingerprint(schema): schema for schema in (SCHEMA, v2)}
    stream = BytesIO()
    single_object_writer(stream, SCHEMA, RECORD)
    single_object_writer(stream, v2, {**RECORD, "active": False})
    stream.seek(0)

    assert single_object_reader(stream, writer_schemas, v2) == {
        **RECORD,
        "active": True,
    }
    assert stream.tell() == len(MESSAGE)
    assert single_object_reader(stream, writer_schemas, v2) == {
        **RECORD,
        "active": False,
    }
    assert stream.read() == b""


@pytest.mark.parametrize(
    "header, error, match",
    [
        (MESSAGE[:9], EOFError, "header"),
        (b"\x00\x01" + MESSAGE[2:10], ValueError, "marker"),
        (MESSAGE[:10], ValueError, "a92de1f8a242f53d"),
    ],
)
def test_header_errors(header, error, match):
    with pytest.raises(error, match=match):
        single_object_reader(BytesIO(header), {})


def test_invalid_record_leaves_stream_untouched():
    stream = Mock(spec=BytesIO)
    with pytest.raises(TypeError):
        single_object_writer(stream, SCHEMA, {**RECORD, "name": 42})
    stream.write.assert_not_called()


def test_external_named_type_leaves_stream_untouched():
    names = {}
    parse_schema(
        {
            "type": "record",
            "name": "Child",
            "fields": [{"name": "value", "type": "long"}],
        },
        names,
    )
    schema = parse_schema(
        {
            "type": "record",
            "name": "Parent",
            "fields": [{"name": "child", "type": "Child"}],
        },
        names,
    )
    stream = Mock(spec=BytesIO)
    with pytest.raises(UnknownType, match="Child"):
        single_object_writer(stream, schema, {"child": {"value": 42}})
    stream.write.assert_not_called()


def test_parsed_recursive_schema_with_namespace():
    schema = parse_schema(
        {
            "type": "record",
            "name": "Node",
            "namespace": "example.tree",
            "fields": [
                {
                    "name": "value",
                    "type": {"type": "fixed", "name": "Value", "size": 1},
                },
                {"name": "other", "type": "Value"},
                {"name": "next", "type": ["null", "Node"]},
            ],
        }
    )
    record = {
        "value": b"a",
        "other": b"b",
        "next": {"value": b"c", "other": b"d", "next": None},
    }
    stream = BytesIO()
    single_object_writer(stream, schema, record)
    stream.seek(0)
    assert single_object_reader(stream, {schema_fingerprint(schema): schema}) == record


@pytest.mark.parametrize("in_array", [False, True])
def test_fixed_types_with_explicit_empty_and_inherited_namespaces(in_array):
    schema = {
        "type": "record",
        "name": "example.Parent",
        "fields": [
            {
                "name": "first",
                "type": {"type": "fixed", "name": "Value", "namespace": "", "size": 1},
            },
            {
                "name": "second",
                "type": {"type": "fixed", "name": "Value", "size": 2},
            },
        ],
    }
    datum = {"first": b"a", "second": b"bc"}
    if in_array:
        schema = {"type": "array", "items": schema}
        datum = [datum]

    stream = BytesIO()
    single_object_writer(stream, schema, datum)
    stream.seek(0)
    assert single_object_reader(stream, {schema_fingerprint(schema): schema}) == datum


def test_type_defined_in_map_values():
    schema = {
        "type": "record",
        "name": "Lookup",
        "fields": [
            {
                "name": "entries",
                "type": {
                    "type": "map",
                    "values": {"type": "fixed", "name": "Code", "size": 1},
                },
            },
            {"name": "default", "type": "Code"},
        ],
    }
    record = {"entries": {"a": b"x"}, "default": b"y"}
    stream = BytesIO()
    single_object_writer(stream, schema, record)
    stream.seek(0)
    assert single_object_reader(stream, {schema_fingerprint(schema): schema}) == record


def test_strict_writer():
    with pytest.raises(ValueError, match="extra"):
        single_object_writer(BytesIO(), SCHEMA, {**RECORD, "extra": 42}, strict=True)


def test_return_record_name():
    schema = ["null", SCHEMA]
    stream = BytesIO()
    single_object_writer(stream, schema, RECORD)
    stream.seek(0)
    assert single_object_reader(
        stream, {schema_fingerprint(schema): schema}, return_record_name=True
    ) == ("org.apache.avro.TestMessage", RECORD)


def test_handle_unicode_errors():
    schema = "string"
    key = schema_fingerprint(schema)
    stream = BytesIO(b"\xc3\x01" + bytes.fromhex(key) + b"\x02\xff")
    assert (
        single_object_reader(stream, {key: schema}, handle_unicode_errors="replace")
        == "�"
    )
