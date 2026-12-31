from copy import deepcopy
from io import BytesIO, StringIO
import json
import math
from uuid import uuid4

import pytest

from fastavro import json_writer, json_reader
from fastavro.schema import parse_schema
from fastavro.validation import ValidationError
from fastavro.io.json_decoder import AvroJSONDecoder
from fastavro.io.json_encoder import AvroJSONEncoder
from fastavro.io.symbols import MapKeyMarker, String


def roundtrip(schema, records, *, reader_schema=None, writer_kwargs={}):
    new_file = StringIO()
    json_writer(new_file, schema, records, **writer_kwargs)
    new_file.seek(0)

    reader = json_reader(new_file, schema, reader_schema)

    new_records = list(reader)
    return new_records


def test_json_reader_can_preserve_named_union_branches():
    fields = [{"name": "id", "type": "int"}]
    branches = [
        "null",
        {"type": "record", "name": "Fax", "fields": fields},
        {"type": "record", "name": "Sms", "fields": fields},
        {"type": "enum", "name": "Kind", "symbols": ["WORK"]},
        {"type": "fixed", "name": "Code", "size": 1},
    ]
    schema = {
        "type": "record",
        "name": "example.Message",
        "fields": [{"name": "contact", "type": branches}],
    }
    encoded = [
        {"contact": {"example.Sms": {"id": 1}}},
        {"contact": {"example.Fax": {"id": 1}}},
        {"contact": {"example.Kind": "WORK"}},
        {"contact": {"example.Code": "A"}},
        {"contact": None},
    ]
    text = "\n".join(json.dumps(item) for item in encoded)
    plain = list(json_reader(StringIO(text), schema))
    assert plain[0] == plain[1] == {"contact": {"id": 1}}

    records = list(json_reader(StringIO(text), schema, return_named_type=True))
    assert [record["contact"] for record in records] == [
        ("example.Sms", {"id": 1}),
        ("example.Fax", {"id": 1}),
        ("example.Kind", "WORK"),
        ("example.Code", b"A"),
        None,
    ]
    output = StringIO()
    json_writer(output, schema, records)
    assert [json.loads(line) for line in output.getvalue().splitlines()] == encoded


@pytest.mark.parametrize("avro_type", ["float", "double"])
@pytest.mark.parametrize(
    "value, encoded",
    [(float("nan"), "NaN"), (float("inf"), "Infinity"), (-float("inf"), "-Infinity")],
)
def test_json_nonfinite_numbers(avro_type, value, encoded):
    output = StringIO()
    json_writer(output, avro_type, [value])
    assert output.getvalue().strip() == json.dumps(encoded)
    decoded = list(json_reader(StringIO(json.dumps(encoded)), avro_type))[0]
    assert isinstance(decoded, float)
    if math.isnan(value):
        assert math.isnan(decoded)
    else:
        assert decoded == value


@pytest.mark.parametrize("avro_type", ["float", "double"])
@pytest.mark.parametrize(
    "encoded, value", [("INF", float("inf")), ("-INF", -float("inf"))]
)
def test_json_nonfinite_infinity_aliases(avro_type, encoded, value):
    decoded = list(json_reader(StringIO(json.dumps(encoded)), avro_type))[0]
    assert isinstance(decoded, float)
    assert decoded == value


def test_json_fixed_uuid_roundtrip():
    schema = {
        "type": "fixed",
        "name": "JsonFixedUuid",
        "size": 16,
        "logicalType": "uuid",
    }
    value = uuid4()

    assert roundtrip(schema, [value]) == [value]


def test_json():
    schema = {
        "type": "record",
        "name": "Test",
        "namespace": "test",
        "fields": [
            {"name": "null", "type": "null"},
            {"name": "boolean", "type": "boolean"},
            {"name": "string", "type": "string"},
            {"name": "bytes", "type": "bytes"},
            {"name": "int", "type": "int"},
            {"name": "long", "type": "long"},
            {"name": "float", "type": "float"},
            {"name": "double", "type": "double"},
            {
                "name": "fixed",
                "type": {"type": "fixed", "name": "fixed_field", "size": 5},
            },
            {
                "name": "union",
                "type": [
                    "null",
                    "int",
                    {
                        "type": "record",
                        "name": "union_record",
                        "fields": [{"name": "union_record_field", "type": "string"}],
                    },
                ],
            },
            {
                "name": "enum",
                "type": {
                    "type": "enum",
                    "name": "enum_field",
                    "symbols": ["FOO", "BAR"],
                },
            },
            {"name": "array", "type": {"type": "array", "items": "string"}},
            {"name": "map", "type": {"type": "map", "values": "int"}},
            {
                "name": "record",
                "type": {
                    "type": "record",
                    "name": "subrecord",
                    "fields": [{"name": "sub_int", "type": "int"}],
                },
            },
        ],
    }

    records = [
        {
            "null": None,
            "boolean": True,
            "string": "foo",
            "bytes": b"\xe2\x99\xa5",
            "int": 1,
            "long": 1 << 33,
            "float": 2.2,
            "double": 3.3,
            "fixed": b"\x61\x61\x61\x61\x61",
            "union": None,
            "enum": "BAR",
            "array": ["a", "b"],
            "map": {"c": 1, "d": 2},
            "record": {"sub_int": 123},
        },
        {
            "null": None,
            "boolean": True,
            "string": "foo",
            "bytes": b"\xe2\x99\xa5",
            "int": 1,
            "long": 1 << 33,
            "float": 2.2,
            "double": 3.3,
            "fixed": b"\x61\x61\x61\x61\x61",
            "union": 321,
            "enum": "BAR",
            "array": ["a", "b"],
            "map": {"c": 1, "d": 2},
            "record": {"sub_int": 123},
        },
        {
            "null": None,
            "boolean": True,
            "string": "foo",
            "bytes": b"\xe2\x99\xa5",
            "int": 1,
            "long": 1 << 33,
            "float": 2.2,
            "double": 3.3,
            "fixed": b"\x61\x61\x61\x61\x61",
            "union": {"union_record_field": "union_field"},
            "enum": "BAR",
            "array": ["a", "b"],
            "map": {"c": 1, "d": 2},
            "record": {"sub_int": 123},
        },
    ]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_more_than_one_record():
    schema = {
        "type": "record",
        "name": "test_more_than_one_record",
        "namespace": "test",
        "fields": [
            {"name": "string", "type": "string"},
            {"name": "int", "type": "int"},
        ],
    }

    records = [{"string": "foo", "int": 1}, {"string": "bar", "int": 2}]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_encoded_union_output():
    schema = {
        "type": "record",
        "name": "Test",
        "namespace": "test",
        "fields": [
            {
                "name": "union",
                "type": [
                    "null",
                    "int",
                    {
                        "type": "record",
                        "name": "union_record",
                        "fields": [{"name": "union_record_field", "type": "string"}],
                    },
                ],
            }
        ],
    }

    # A null value is encoded as just null
    records = [{"union": None}]
    new_file = StringIO()
    json_writer(new_file, schema, records)
    assert new_file.getvalue().strip() == json.dumps({"union": None})

    # A non-null, non-named type is encoded as an object with a key for the
    # type
    records = [{"union": 321}]
    new_file = StringIO()
    json_writer(new_file, schema, records)
    assert new_file.getvalue().strip() == json.dumps({"union": {"int": 321}})

    # A non-null, named type is encoded as an object with a key for the name
    records = [{"union": {"union_record_field": "union_field"}}]
    new_file = StringIO()
    json_writer(new_file, schema, records)
    expected = json.dumps(
        {"union": {"test.union_record": {"union_record_field": "union_field"}}}
    )
    assert new_file.getvalue().strip() == expected


def test_union_output_without_type():
    """https://github.com/fastavro/fastavro/issues/420"""
    schema = {
        "type": "record",
        "name": "Test",
        "namespace": "test",
        "fields": [
            {
                "name": "union",
                "type": [
                    "null",
                    "int",
                    {
                        "type": "record",
                        "name": "union_record",
                        "fields": [{"name": "union_record_field", "type": "string"}],
                    },
                ],
            }
        ],
    }

    # A null value is encoded as just null
    records = [{"union": None}]
    new_file = StringIO()
    json_writer(new_file, schema, records, write_union_type=False)
    assert new_file.getvalue().strip() == json.dumps({"union": None})

    # A non-null, non-named type is encoded as just the value
    records = [{"union": 321}]
    new_file = StringIO()
    json_writer(new_file, schema, records, write_union_type=False)
    assert new_file.getvalue().strip() == json.dumps({"union": 321})

    # A non-null, named type is encoded as an object
    records = [{"union": {"union_record_field": "union_field"}}]
    new_file = StringIO()
    json_writer(new_file, schema, records, write_union_type=False)
    expected = json.dumps({"union": {"union_record_field": "union_field"}})
    assert new_file.getvalue().strip() == expected


def test_union_string_and_bytes():
    schema = {
        "type": "record",
        "name": "Test",
        "namespace": "test",
        "fields": [{"name": "union", "type": ["string", "bytes"]}],
    }

    records = [{"union": "asdf"}, {"union": b"asdf"}]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_simple_type():
    schema = {"type": "string"}

    records = ["foo", "bar"]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_array_type_simple():
    schema = {"type": "array", "items": "string"}

    records = [["foo", "bar"], ["a", "b"]]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_array_type_records():
    schema = {
        "type": "array",
        "items": {
            "type": "record",
            "name": "test_array_type",
            "fields": [
                {"name": "field1", "type": "string"},
                {"name": "field2", "type": "int"},
            ],
        },
    }

    records = [[{"field1": "foo", "field2": 1}], [{"field1": "bar", "field2": 2}]]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_empty_maps():
    """https://github.com/fastavro/fastavro/issues/380"""
    schema = {"type": "map", "values": "int"}

    records = [{"foo": 1}, {}]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_empty_arrays():
    """https://github.com/fastavro/fastavro/issues/380"""
    schema = {"type": "array", "items": "int"}

    records = [[1], []]

    new_records = roundtrip(schema, records)
    assert records == new_records


@pytest.mark.parametrize("count", [1, 2])
@pytest.mark.parametrize(
    "schema, record",
    [
        ({"type": "record", "name": "Empty", "fields": []}, {}),
        (
            {
                "type": "record",
                "name": "Nested",
                "fields": [
                    {"name": "id", "type": "string"},
                    {
                        "name": "empty",
                        "type": {"type": "record", "name": "Empty", "fields": []},
                    },
                ],
            },
            {"id": "foo", "empty": {}},
        ),
        (
            {
                "type": "record",
                "name": "NestedFirst",
                "fields": [
                    {
                        "name": "empty",
                        "type": {"type": "record", "name": "Empty", "fields": []},
                    },
                    {"name": "id", "type": "string"},
                ],
            },
            {"empty": {}, "id": "foo"},
        ),
    ],
    ids=["empty", "empty-last-field", "empty-first-field"],
)
def test_empty_records(schema, record, count):
    """https://github.com/fastavro/fastavro/issues/732"""
    records = [record] * count
    output = StringIO()
    json_writer(output, schema, records)
    assert [json.loads(line) for line in output.getvalue().splitlines()] == records
    output.seek(0)
    assert list(json_reader(output, schema)) == records


_EMPTY = {"type": "record", "name": "Empty", "fields": []}


@pytest.mark.parametrize(
    "values_type, entries",
    [
        (_EMPTY, {"a": {}, "b": {}}),
        (
            {
                "type": "record",
                "name": "LastEmpty",
                "fields": [
                    {"name": "x", "type": "int"},
                    {"name": "empty", "type": _EMPTY},
                ],
            },
            {"a": {"x": 1, "empty": {}}},
        ),
        ({"type": "map", "values": _EMPTY}, {"a": {"b": {}}, "c": {}}),
        (["null", _EMPTY], {"a": {}, "b": None}),
    ],
    ids=["empty", "empty-last-field", "map-of-empty", "union"],
)
def test_map_of_empty_records(values_type, entries):
    schema = {
        "type": "record",
        "name": "Root",
        "fields": [
            {"name": "m", "type": {"type": "map", "values": values_type}},
            {"name": "after", "type": "int"},
        ],
    }
    records = [{"m": entries, "after": 7}] * 2

    assert records == roundtrip(schema, records)


def test_union_in_array():
    """https://github.com/fastavro/fastavro/issues/399"""
    schema = {
        "type": "array",
        "items": [
            {
                "type": "record",
                "name": "rec1",
                "fields": [{"name": "field1", "type": ["string", "null"]}],
            },
            {
                "type": "record",
                "name": "rec2",
                "fields": [{"name": "field2", "type": ["string", "null"]}],
            },
            "null",
        ],
    }

    records = [
        [{"field1": "foo"}, {"field2": None}, None],
    ]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_union_in_array2():
    """https://github.com/fastavro/fastavro/issues/399"""
    schema = {
        "type": "record",
        "name": "Inbox",
        "fields": [
            {"type": "string", "name": "id"},
            {"type": "string", "name": "msg_title"},
            {
                "name": "msg_content",
                "type": {
                    "type": "array",
                    "items": [
                        {
                            "type": "record",
                            "name": "LimitedTime",
                            "fields": [
                                {
                                    "type": ["string", "null"],
                                    "name": "type",
                                    "default": "now",
                                }
                            ],
                        },
                        {
                            "type": "record",
                            "name": "Text",
                            "fields": [{"type": ["string", "null"], "name": "text"}],
                        },
                    ],
                },
            },
        ],
    }

    records = [
        {
            "id": 1234,
            "msg_title": "Hi",
            "msg_content": [{"type": "now"}, {"text": "hi from here!"}],
        },
    ]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_union_in_map():
    """https://github.com/fastavro/fastavro/issues/399"""
    schema = {
        "type": "record",
        "name": "Test",
        "namespace": "test",
        "fields": [
            {
                "name": "map",
                "type": {"type": "map", "values": ["string", "null"]},
            }
        ],
    }

    records = [{"map": {"c": "1", "d": None}}]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_with_dependent_schema():
    """Tests a schema with dependent schema
    https://github.com/fastavro/fastavro/issues/418"""
    dependency = {
        "type": "record",
        "name": "Dependency",
        "namespace": "test",
        "fields": [{"name": "_name", "type": "string"}],
    }

    schema = {
        "type": "record",
        "name": "Test",
        "namespace": "test",
        "fields": [
            {"name": "_name", "type": "string"},
            {"name": "_dependency", "type": "Dependency"},
        ],
    }

    records = [{"_name": "parent", "_dependency": {"_name": "child"}}]

    parsed_schema = parse_schema([dependency, schema])

    new_records = roundtrip(parsed_schema, records)
    assert records == new_records


def test_self_one_to_one_relationship():
    """Tests a schema with self dependent schema
    https://github.com/fastavro/fastavro/issues/765"""

    schema = {
        "type": "record",
        "name": "User",
        "fields": [
            {"name": "name", "type": "string"},
            {"name": "age", "type": "long"},
            {"name": "friend", "type": ["null", "User"], "default": None},
        ],
    }

    records = [
        {
            "name": "juan",
            "age": 20,
            "friend": {
                "name": "john",
                "age": 30,
                "friend": None,
            },
        }
    ]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_multiple_self_one_to_one_relationship():
    """Tests a schema with self dependent schema
    https://github.com/fastavro/fastavro/issues/765"""

    schema = {
        "type": "record",
        "name": "User",
        "fields": [
            {"name": "name", "type": "string"},
            {"name": "age", "type": "long"},
            {"name": "friend", "type": ["null", "User"], "default": None},
            {"name": "colleague", "type": ["null", "User"], "default": None},
        ],
    }

    records = [
        {
            "name": "juan",
            "age": 20,
            "friend": {
                "name": "john",
                "age": 30,
                "friend": None,
                "colleague": None,
            },
            "colleague": {
                "name": "marcos",
                "age": 35,
                "friend": None,
                "colleague": None,
            },
        }
    ]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_self_one_to_one_relationship_null_required():
    """Tests a schema with self dependent schema without `null`
    https://github.com/fastavro/fastavro/issues/765"""

    schema = {
        "type": "record",
        "name": "User",
        "fields": [
            {"name": "name", "type": "string"},
            {"name": "age", "type": "long"},
            {"name": "friend", "type": "User"},  # `null` is required
        ],
    }

    records = [
        {
            "name": "juan",
            "age": 20,
            "friend": {
                "name": "john",
                "age": 30,
            },
        }
    ]

    with pytest.raises(ValueError, match="no value and no default for friend"):
        roundtrip(schema, records)


@pytest.mark.parametrize("namespace", [None, "example"])
@pytest.mark.parametrize("operation", ["read", "write", "write_untagged"])
def test_recursive_json_long_list(namespace, operation):
    fullname = f"{namespace}.LongList" if namespace else "LongList"
    schema = {
        "type": "record",
        "name": fullname,
        "fields": [
            {"name": "value", "type": "long"},
            {"name": "next", "type": ["null", fullname]},
        ],
    }
    records = [{"value": 0, "next": None}]
    encoded = [{"value": 0, "next": None}]
    for value in range(1, 7):
        records.append({"value": value, "next": records[-1]})
        encoded.append({"value": value, "next": {fullname: encoded[-1]}})

    if operation == "read":
        expected_json = "\n".join(json.dumps(record) for record in encoded)
        assert list(json_reader(StringIO(expected_json), schema)) == records
    else:
        write_union_type = operation == "write"
        output = StringIO()
        json_writer(output, schema, records, write_union_type=write_union_type)
        expected = encoded if write_union_type else records
        lines = output.getvalue().splitlines()
        assert [json.loads(line) for line in lines] == expected


@pytest.mark.parametrize(
    "container, child_key", [("array", "items"), ("map", "values")]
)
def test_recursive_json_collection(container, child_key):
    schema = {
        "type": "record",
        "name": "Node",
        "fields": [
            {"name": "children", "type": {"type": container, child_key: "Node"}}
        ],
    }
    if container == "array":
        leaf = {"children": []}
        record = {"children": [{"children": [leaf]}, leaf]}
    else:
        leaf = {"children": {}}
        record = {"children": {"one": {"children": {"nested": leaf}}, "two": leaf}}

    output = StringIO()
    json_writer(output, schema, [record, leaf])
    assert [json.loads(line) for line in output.getvalue().splitlines()] == [
        record,
        leaf,
    ]
    output.seek(0)
    assert list(json_reader(output, schema)) == [record, leaf]


def test_recursive_json_mutual_records():
    schema = {
        "type": "record",
        "name": "A",
        "fields": [
            {
                "name": "b",
                "type": {
                    "type": "record",
                    "name": "B",
                    "fields": [{"name": "a", "type": ["null", "A"], "default": None}],
                },
            }
        ],
    }
    records = [{"b": {"a": {"b": {"a": {"b": {"a": None}}}}}}]
    assert roundtrip(schema, records) == records


def test_recursive_json_multiple_fields():
    schema = {
        "type": "record",
        "name": "Tree",
        "fields": [
            {"name": "left", "type": ["null", "Tree"], "default": None},
            {"name": "right", "type": ["null", "Tree"], "default": None},
        ],
    }
    leaf = {"left": None, "right": None}
    records = [{"left": {"left": leaf, "right": None}, "right": leaf}]
    assert roundtrip(schema, records) == records
    assert list(
        json_reader(StringIO('{"left":{"Tree":{"right":{"Tree":{}}}}}'), schema)
    ) == [{"left": {"left": None, "right": leaf}, "right": None}]


def test_recursive_json_missing_required_field():
    schema = {
        "type": "record",
        "name": "Node",
        "fields": [{"name": "next", "type": ["null", "Node"]}],
    }
    with pytest.raises(ValueError, match="no value and no default"):
        list(json_reader(StringIO('{"next":{"Node":{}}}'), schema))


def test_recursive_json_named_record_defaults():
    schema = {
        "type": "record",
        "name": "Pair",
        "fields": [
            {
                "name": "left",
                "type": {
                    "type": "record",
                    "name": "Node",
                    "fields": [
                        {"name": "value", "type": "int"},
                        {"name": "next", "type": ["null", "Node"], "default": None},
                    ],
                },
                "default": {"value": 1},
            },
            {"name": "right", "type": "Node", "default": {"value": 2}},
            {"name": "required", "type": "Node"},
        ],
    }
    records = StringIO('{"required":{"value":3}}\n{"required":{"value":4}}')
    assert list(json_reader(records, schema)) == [
        {
            "left": {"value": 1, "next": None},
            "right": {"value": 2, "next": None},
            "required": {"value": value, "next": None},
        }
        for value in (3, 4)
    ]
    with pytest.raises(ValueError, match="no value and no default"):
        list(json_reader(StringIO("{}"), schema))


def test_repeated_json_record_with_similar_named_type():
    schema = {
        "type": "record",
        "name": "Pair",
        "fields": [
            {
                "name": "first",
                "type": {
                    "type": "record",
                    "name": "Address",
                    "fields": [
                        {
                            "name": "kind",
                            "type": {
                                "type": "enum",
                                "name": "AddressType",
                                "symbols": ["HOME", "WORK"],
                            },
                        },
                        {"name": "other_kind", "type": "AddressType"},
                    ],
                },
            },
            {"name": "second", "type": "Address"},
        ],
    }
    records = [
        {
            "first": {"kind": "HOME", "other_kind": "WORK"},
            "second": {"kind": "WORK", "other_kind": "HOME"},
        }
    ]
    assert roundtrip(schema, records) == records


def test_enum_named_type():
    """https://github.com/fastavro/fastavro/issues/450"""
    schema = {
        "type": "record",
        "name": "test_enum_named_type",
        "fields": [
            {
                "name": "test1",
                "type": {"type": "enum", "name": "my_enum", "symbols": ["FOO", "BAR"]},
            },
            {"name": "test2", "type": "my_enum"},
        ],
    }

    records = [{"test1": "FOO", "test2": "BAR"}]
    parsed_schema = parse_schema(schema)
    assert records == roundtrip(parsed_schema, records)


def test_fixed_named_type():
    """https://github.com/fastavro/fastavro/issues/450"""
    schema = {
        "type": "record",
        "name": "test_fixed_named_type",
        "fields": [
            {
                "name": "test1",
                "type": {"type": "fixed", "name": "my_fixed", "size": 4},
            },
            {"name": "test2", "type": "my_fixed"},
        ],
    }

    records = [{"test1": b"1234", "test2": b"4321"}]
    parsed_schema = parse_schema(schema)
    assert records == roundtrip(parsed_schema, records)


def test_record_named_type():
    """https://github.com/fastavro/fastavro/issues/450"""
    schema = {
        "type": "record",
        "name": "test_record_named_type",
        "fields": [
            {
                "name": "test1",
                "type": {
                    "type": "record",
                    "name": "my_record",
                    "fields": [{"name": "field1", "type": "string"}],
                },
            },
            {"name": "test2", "type": "my_record"},
        ],
    }

    records = [{"test1": {"field1": "foo"}, "test2": {"field1": "bar"}}]
    parsed_schema = parse_schema(schema)
    assert records == roundtrip(parsed_schema, records)


def test_default_union_values():
    """https://github.com/fastavro/fastavro/issues/485"""
    schema = {
        "type": "record",
        "name": "User",
        "fields": [
            {"name": "name", "type": "string"},
            {"name": "age", "type": "long"},
            {
                "name": "pets",
                "type": {"type": "array", "items": "string"},
            },
            {
                "name": "accounts",
                "type": {"type": "map", "values": "long"},
            },
            {
                "name": "favorite_colors",
                "type": {
                    "type": "enum",
                    "name": "favorite_color",
                    "symbols": ["BLUE", "YELLOW", "GREEN"],
                },
            },
            {"name": "country", "type": ["string", "null"], "default": "Argentina"},
            {"name": "address", "type": ["null", "string"], "default": None},
        ],
        "doc": "An User",
        "namespace": "User.v1",
        "aliases": ["user-v1", "super user"],
    }

    record = {
        "name": "MgXqfDAqzbgJSTTHDXtN",
        "age": 551,
        "pets": ["aRvwODwbOWfrkxYYkJiI"],
        "accounts": {"DQSZRzofFrNCiOhhIOvX": 4431},
        "favorite_colors": "GREEN",
        "address": {"string": "YgmVDKhXctMgODKkhNHJ"},
    }

    new_file = StringIO(json.dumps(record))
    read_record = next(json_reader(new_file, schema))

    assert read_record["country"] == "Argentina"


ADDRESS = {
    "type": "record",
    "name": "Address",
    "fields": [
        {"name": "city", "type": ["string", "null"]},
        {"name": "zip", "type": ["null", "string"], "default": None},
    ],
}


@pytest.mark.parametrize(
    "field_type,default,expected",
    [
        (ADDRESS, {"city": "Rome"}, {"city": "Rome", "zip": None}),
        (ADDRESS, {"city": None}, {"city": None, "zip": None}),
        ([ADDRESS, "null"], {"city": "Rome"}, {"city": "Rome", "zip": None}),
        ({"type": "array", "items": ["int", "null"]}, [1, None, 2], [1, None, 2]),
        ({"type": "map", "values": ["bytes", "null"]}, {"a": "\u00ff"}, {"a": b"\xff"}),
        (["null", {"type": "array", "items": ["int", "string"]}], ["a", 1], ["a", 1]),
        (
            {
                "type": "record",
                "name": "Trip",
                "fields": [
                    {"name": "start", "type": ADDRESS},
                    {"name": "stops", "type": {"type": "array", "items": ["Address"]}},
                ],
            },
            {"start": {"city": "Rome"}, "stops": [{"city": "Oslo"}]},
            {
                "start": {"city": "Rome", "zip": None},
                "stops": [{"city": "Oslo", "zip": None}],
            },
        ),
    ],
)
def test_default_with_nested_union_values(field_type, default, expected):
    """Unlike the JSON data, a default does not name the branch of a union"""
    schema = {
        "type": "record",
        "name": "test_default_with_nested_union_values",
        "fields": [
            {"name": "id", "type": "int"},
            {"name": "value", "type": field_type, "default": default},
        ],
    }
    fo = StringIO('{"id": 1}\n{"id": 2}')
    assert list(json_reader(fo, schema)) == [
        {"id": 1, "value": expected},
        {"id": 2, "value": expected},
    ]


@pytest.mark.parametrize("field_type", ["float", ["double", "string"]])
@pytest.mark.parametrize("default", [5, "Infinity"])
def test_default_float_values(field_type, default):
    schema = {
        "type": "record",
        "name": "test_default_float_values",
        "fields": [{"name": "value", "type": field_type, "default": default}],
    }
    (record,) = json_reader(StringIO("{}"), schema)
    assert record["value"] == float(default)
    assert isinstance(record["value"], float)


def test_all_default_values():
    """https://github.com/fastavro/fastavro/issues/485"""
    default_boolean = True
    default_string = "default_string"
    default_bytes = "default_bytes"
    default_int = -1
    default_long = -2
    default_float = 1.1
    default_double = 2.2
    default_fixed = "12345"
    default_union = None
    default_enum = "FOO"
    default_array = ["a", "b"]
    default_map = {"a": 1, "b": 2}
    default_record = {"sub_int": -3}
    schema = {
        "type": "record",
        "name": "test_all_default_values",
        "fields": [
            {"name": "boolean", "type": "boolean", "default": default_boolean},
            {"name": "string", "type": "string", "default": default_string},
            {"name": "bytes", "type": "bytes", "default": default_bytes},
            {"name": "int", "type": "int", "default": default_int},
            {"name": "long", "type": "long", "default": default_long},
            {"name": "float", "type": "float", "default": default_float},
            {"name": "double", "type": "double", "default": default_double},
            {
                "name": "fixed",
                "type": {"type": "fixed", "name": "fixed_field", "size": 5},
                "default": default_fixed,
            },
            {
                "name": "union",
                "type": [
                    "null",
                    "int",
                    {
                        "type": "record",
                        "name": "union_record",
                        "fields": [{"name": "union_record_field", "type": "string"}],
                    },
                ],
                "default": default_union,
            },
            {
                "name": "enum",
                "type": {
                    "type": "enum",
                    "name": "enum_field",
                    "symbols": ["FOO", "BAR"],
                },
                "default": default_enum,
            },
            {
                "name": "array",
                "type": {"type": "array", "items": "string"},
                "default": deepcopy(default_array),
            },
            {
                "name": "map",
                "type": {"type": "map", "values": "int"},
                "default": deepcopy(default_map),
            },
            {
                "name": "record",
                "type": {
                    "type": "record",
                    "name": "subrecord",
                    "fields": [{"name": "sub_int", "type": "int"}],
                },
                "default": default_record,
            },
        ],
    }

    record = {}

    new_file = StringIO(json.dumps(record))
    read_record = next(json_reader(new_file, schema))

    assert read_record["boolean"] == default_boolean
    assert read_record["string"] == default_string
    assert read_record["bytes"] == default_bytes.encode("iso-8859-1")
    assert read_record["int"] == default_int
    assert read_record["long"] == default_long
    assert read_record["float"] == default_float
    assert read_record["double"] == default_double
    assert read_record["fixed"] == default_fixed.encode("iso-8859-1")
    assert read_record["union"] == default_union
    assert read_record["enum"] == default_enum
    assert read_record["array"] == default_array
    assert read_record["map"] == default_map
    assert read_record["record"] == default_record


def test_default_value_missing():
    """https://github.com/fastavro/fastavro/issues/485"""
    schema = {
        "type": "record",
        "name": "test_default_value_missing",
        "fields": [{"name": "string", "type": "string"}],
    }

    record = {}

    new_file = StringIO(json.dumps(record))
    with pytest.raises(ValueError, match="no value and no default"):
        next(json_reader(new_file, schema))


def test_map_of_union_of_array_and_map():
    """https://github.com/fastavro/fastavro/issues/572"""
    schema = {
        "name": "Test",
        "namespace": "test",
        "type": "record",
        "fields": [
            {
                "name": "metadata",
                "type": {
                    "type": "map",
                    "values": [
                        {"type": "array", "items": "string"},
                        {"type": "map", "values": ["string"]},
                    ],
                },
            }
        ],
    }

    records = [{"metadata": {"map1": {"map2": "str"}}}]

    new_records = roundtrip(schema, records)
    assert records == new_records


def test_json_writer_with_validation():
    """https://github.com/fastavro/fastavro/issues/580"""
    schema = {
        "doc": "A weather reading.",
        "name": "Weather",
        "namespace": "test",
        "type": "record",
        "fields": [
            {"name": "station", "type": "string"},
            {"name": "time", "type": "long"},
            {"name": "temp", "type": "int"},
        ],
    }

    records = [
        {"station": "011990-99999", "temp": 0, "time": 1433269388},
        {"station": "011990-99999", "temp": 22, "time": "last day"},
        {"station": "011990-99999", "temp": -11, "time": 1433273379},
        {"station": "012650-99999", "temp": 111.9, "time": 1433275478},
    ]

    new_file = StringIO()
    with pytest.raises(ValidationError):
        json_writer(new_file, schema, records, validator=True)


def test_custom_encoder_and_decoder():
    """https://github.com/fastavro/fastavro/pull/579"""

    class CustomJSONEncoder(AvroJSONEncoder):
        """Encoder that will prepend an underscore to all string values"""

        def write_utf8(self, value):
            self._parser.advance(String())
            if self._parser.stack[-1] == MapKeyMarker():
                self._parser.advance(MapKeyMarker())
                self.write_object_key(value)
            else:
                self.write_value("_" + value)

    class CustomJSONDecoder(AvroJSONDecoder):
        """Decoder that will prepend an underscore to all string values"""

        def read_utf8(self, **kwargs):
            symbol = self._parser.advance(String())
            if self._parser.stack[-1] == MapKeyMarker():
                self._parser.advance(MapKeyMarker())
                for key in self._current:
                    self._key = key
                    break
                return self._key
            else:
                return "_" + self.read_value(symbol)

    schema = {
        "doc": "A weather reading.",
        "name": "Weather",
        "namespace": "test",
        "type": "record",
        "fields": [
            {"name": "station", "type": "string"},
            {"name": "time", "type": "long"},
            {"name": "temp", "type": "int"},
        ],
    }

    records = [
        {"station": "011990-99999", "temp": 0, "time": 1433269388},
        {"station": "011990-99999", "temp": 22, "time": 1433269389},
        {"station": "011990-99999", "temp": -11, "time": 1433273379},
        {"station": "012650-99999", "temp": 111.9, "time": 1433275478},
    ]

    new_file = StringIO()
    json_writer(new_file, schema, records, encoder=CustomJSONEncoder)
    assert "_011990-99999" in new_file.getvalue()

    new_file.seek(0)
    for record in json_reader(new_file, schema, decoder=CustomJSONDecoder):
        assert record["station"].startswith("__")


def test_strict_option():
    """https://github.com/fastavro/fastavro/issues/549"""
    schema = {
        "namespace": "namespace",
        "name": "name",
        "type": "record",
        "fields": [
            {"name": "field_1", "type": "boolean"},
            {"name": "field_2", "type": ["null", "string"], "default": None},
        ],
    }

    test_record1 = {"field_1": True, "field_2": "foo", "field_3": "something"}
    test_record2 = {"field_1": True}
    test_record3 = {"field_2": "foo"}

    with pytest.raises(ValueError, match="field_3"):
        roundtrip(schema, [test_record1], writer_kwargs={"strict": True})

    with pytest.raises(ValueError, match="field_2 is specified .*? but missing"):
        roundtrip(schema, [test_record2], writer_kwargs={"strict": True})

    with pytest.raises(ValueError, match="field_1 is specified .*? but missing"):
        roundtrip(schema, [test_record3], writer_kwargs={"strict": True})


def test_strict_allow_default_option():
    """https://github.com/fastavro/fastavro/issues/549"""
    schema = {
        "namespace": "namespace",
        "name": "name",
        "type": "record",
        "fields": [
            {"name": "field_1", "type": "boolean"},
            {"name": "field_2", "type": ["null", "string"], "default": None},
        ],
    }

    test_record1 = {"field_1": True, "field_2": "foo", "field_3": "something"}
    test_record2 = {"field_1": True}
    test_record3 = {"field_2": "foo"}

    with pytest.raises(ValueError, match="field_3"):
        roundtrip(schema, [test_record1], writer_kwargs={"strict_allow_default": True})

    roundtrip(schema, [test_record2], writer_kwargs={"strict_allow_default": True})

    with pytest.raises(ValueError, match="field_1 is specified .*? but missing"):
        roundtrip(schema, [test_record3], writer_kwargs={"strict_allow_default": True})


def test_json_with_map():
    """https://github.com/fastavro/fastavro/issues/629"""
    schema = {
        "type": "record",
        "name": "User",
        "fields": [
            {"name": "name", "type": "string"},
            {"name": "age", "type": "long"},
            {
                "name": "addresses",
                "type": {
                    "type": "map",
                    "values": {
                        "type": "record",
                        "name": "Address",
                        "fields": [
                            {"name": "street", "type": "string"},
                            {"name": "street_number", "type": "long"},
                        ],
                        "doc": "An Address",
                    },
                    "name": "address",
                },
            },
        ],
        "doc": "User with multiple Address",
    }

    payload = {
        "name": "TogYzVenzFrgcVunpkfo",
        "age": 5694,
        "addresses": {
            "HGbZkCCabEbwaTXjbTEA": {
                "street": "tNXiLgAYswaCPLazSfus",
                "street_number": 1316,
            }
        },
    }

    roundtrip(schema, [payload])


def test_disable_tuple_notation_option():
    """https://github.com/fastavro/fastavro/issues/548"""
    schema = {
        "namespace": "namespace",
        "name": "name",
        "type": "record",
        "fields": [
            {"name": "foo", "type": ["string", {"type": "array", "items": "string"}]}
        ],
    }

    new_records = roundtrip(
        schema,
        [{"foo": ("string", "0")}],
        writer_kwargs={"disable_tuple_notation": True},
    )
    assert new_records == [{"foo": ["string", "0"]}]


def test_strict_allow_default_bug():
    """https://github.com/fastavro/fastavro/issues/638"""
    schema = {
        "namespace": "namespace",
        "name": "name",
        "type": "record",
        "fields": [{"name": "some_field", "type": "string", "default": "test"}],
    }

    test_record = {"eggs": "eggs"}

    with pytest.raises(ValueError, match="record contains more fields .*? eggs"):
        roundtrip(schema, [test_record], writer_kwargs={"strict_allow_default": True})


def test_json_aliases():
    """https://github.com/fastavro/fastavro/issues/669"""
    schema = {
        "name": "test_json_aliases",
        "type": "record",
        "fields": [
            {"name": "field_1", "type": "string"},
            {"name": "field_2", "type": "long"},
        ],
    }

    reader_schema = {
        "name": "test_json_aliases",
        "type": "record",
        "fields": [
            {"name": "new_field_1", "type": "string", "aliases": ["field_1"]},
            {"name": "field_2", "type": "long"},
        ],
    }

    records = [{"field_1": "foo", "field_2": 10}]

    output_records = roundtrip(schema, records, reader_schema=reader_schema)
    assert output_records == [{"new_field_1": "foo", "field_2": 10}]


@pytest.mark.parametrize(
    "value_schema, value",
    [("int", 0), ("boolean", False), ("string", ""), ("null", None)],
)
def test_map_empty_string_key(value_schema, value):
    schema = {"type": "map", "values": value_schema}
    records = [{"": value, "other": value}, {"": value}]
    stream = StringIO()
    json_writer(stream, schema, records)
    assert [json.loads(line) for line in stream.getvalue().splitlines()] == records
    stream.seek(0)
    assert list(json_reader(stream, schema)) == records


def test_nested_map_empty_string_key():
    schema = {
        "type": "record",
        "name": "NestedEmptyMapKey",
        "fields": [
            {"name": "before", "type": "int"},
            {"name": "mapping", "type": {"type": "map", "values": ["null", "int"]}},
            {"name": "after", "type": "int"},
        ],
    }
    records = [{"before": 1, "mapping": {"": 2, "other": None}, "after": 3}]
    assert roundtrip(schema, records) == records


@pytest.mark.parametrize("text", ["", "a", "abc", "abcde"])
def test_json_reader_rejects_wrong_fixed_size(text):
    schema = {"type": "fixed", "name": "FourBytes", "size": 4}
    with pytest.raises(ValueError, match="Expected 4 bytes"):
        list(json_reader(StringIO(json.dumps(text)), schema))


def test_json_reader_fixed_size_counts_encoded_bytes():
    schema = {"type": "fixed", "name": "FourBytes", "size": 4}
    encoded = b"\x00\x7f\x80\xff"
    assert list(
        json_reader(StringIO(json.dumps(encoded.decode("iso-8859-1"))), schema)
    ) == [encoded]


def test_json_reader_rejects_nested_wrong_fixed_size():
    schema = {
        "type": "record",
        "name": "HasFixed",
        "fields": [
            {"name": "fixed", "type": {"type": "fixed", "name": "FourBytes", "size": 4}}
        ],
    }
    with pytest.raises(ValueError, match="Expected 4 bytes"):
        list(json_reader(StringIO('{"fixed": "abc"}'), schema))


def test_json_reader_preserves_mutable_array_defaults_across_records():
    """https://github.com/fastavro/fastavro/issues/918"""
    schema = {
        "type": "record",
        "name": "Example",
        "fields": [
            {
                "name": "values",
                "type": {"type": "array", "items": "int"},
                "default": [1, 2],
            }
        ],
    }
    records = list(json_reader(StringIO("{}\n{}\n"), schema))
    assert records == [{"values": [1, 2]}, {"values": [1, 2]}]
    assert schema["fields"][0]["default"] == [1, 2]


def test_json_reader_preserves_mutable_map_and_nested_defaults():
    """https://github.com/fastavro/fastavro/issues/918"""
    schema = {
        "type": "record",
        "name": "Example",
        "fields": [
            {
                "name": "props",
                "type": {"type": "map", "values": "int"},
                "default": {"a": 1, "b": 2},
            },
            {
                "name": "nested",
                "type": {
                    "type": "record",
                    "name": "Sub",
                    "fields": [
                        {
                            "name": "nums",
                            "type": {"type": "array", "items": "int"},
                            "default": [3, 4],
                        }
                    ],
                },
                "default": {"nums": [3, 4]},
            },
        ],
    }
    records = list(json_reader(StringIO("{}\n{}\n"), schema))
    assert records == [
        {"props": {"a": 1, "b": 2}, "nested": {"nums": [3, 4]}},
        {"props": {"a": 1, "b": 2}, "nested": {"nums": [3, 4]}},
    ]
    assert schema["fields"][0]["default"] == {"a": 1, "b": 2}
    assert schema["fields"][1]["default"] == {"nums": [3, 4]}


_INNER = {"type": "record", "name": "Inner", "fields": [{"name": "x", "type": "int"}]}


@pytest.mark.parametrize(
    "inner_type,values",
    [
        (["null", _INNER], [{"x": 1}, None, {"x": 3}]),
        (_INNER, [{"x": 1}, {"x": 2}]),
        ({"type": "array", "items": _INNER}, [[{"x": 1}], [], [{"x": 2}]]),
        ({"type": "map", "values": _INNER}, [{"a": {"x": 1}}, {}, {"b": {"x": 2}}]),
    ],
)
def test_map_of_records_with_nested_record(inner_type, values):
    """https://github.com/fastavro/fastavro/issues/937"""
    outer = {
        "type": "record",
        "name": "Outer",
        "fields": [{"name": "inner", "type": inner_type}],
    }
    schema = {
        "type": "record",
        "name": "Root",
        "fields": [
            {"name": "m", "type": {"type": "map", "values": outer}},
            {"name": "after", "type": "int"},
        ],
    }
    entries = {f"k{i}": {"inner": value} for i, value in enumerate(values)}
    records = [{"m": entries, "after": 7}] * 2

    assert records == roundtrip(schema, records)


def test_default_for_named_enum_reference():
    schema = {
        "type": "record",
        "name": "Pair",
        "fields": [
            {
                "name": "left",
                "type": {"type": "enum", "name": "Color", "symbols": ["RED", "BLUE"]},
            },
            {"name": "right", "type": "Color", "default": "BLUE"},
        ],
    }
    records = StringIO('{"left":"RED"}\n{"left":"BLUE","right":"RED"}')
    assert list(json_reader(records, schema)) == [
        {"left": "RED", "right": "BLUE"},
        {"left": "BLUE", "right": "RED"},
    ]


@pytest.mark.parametrize("indent", [None, 2])
@pytest.mark.parametrize("separator", ["\n", "\r\n", "\n\n", " "])
@pytest.mark.parametrize("binary", [False, True])
def test_json_reader_does_not_depend_on_line_breaks(indent, separator, binary):
    """https://github.com/fastavro/fastavro/issues/778"""
    schema = {
        "type": "record",
        "name": "Reading",
        "fields": [
            {"name": "station", "type": "string"},
            {"name": "temps", "type": {"type": "array", "items": "int"}},
        ],
    }
    records = [
        {"station": "Zürich\n{1}", "temps": [1, -2]},
        {"station": "", "temps": []},
    ]
    text = separator.join(
        json.dumps(record, indent=indent, ensure_ascii=False) for record in records
    )
    text += separator

    fo = BytesIO(text.encode()) if binary else StringIO(text)
    assert list(json_reader(fo, schema)) == records


@pytest.mark.parametrize("text", ["", "\n", " \n\n"])
def test_json_reader_without_records(text):
    assert list(json_reader(StringIO(text), "int")) == []


@pytest.mark.parametrize("text", ['{"a": 1}}', '{"a": 1', '{"a": 1}\n{"a": 2},\n'])
def test_json_reader_rejects_malformed_json(text):
    schema = {
        "type": "record",
        "name": "R",
        "fields": [{"name": "a", "type": "int"}],
    }
    with pytest.raises(json.JSONDecodeError):
        json_reader(StringIO(text), schema)


def test_json_reader_accepts_an_iterable_of_lines():
    assert list(json_reader(iter(["1", "2"]), "int")) == [1, 2]
