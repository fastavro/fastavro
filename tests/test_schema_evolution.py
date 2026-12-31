import datetime
from decimal import Decimal
import math
import re
import uuid

from fastavro import writer as fastavro_writer
from fastavro.read import SchemaResolutionError
from fastavro.utils import generate_one
from fastavro import _read_py
import fastavro

import pytest

from io import BytesIO

schema_dict_a = {
    "namespace": "example.avro2",
    "type": "record",
    "name": "evtest",
    "fields": [{"name": "a", "type": "int"}],
}

record_a = {"a": 123}

schema_dict_a_b = {
    "namespace": "example.avro2",
    "type": "record",
    "name": "evtest",
    "fields": [
        {"name": "a", "type": "int"},
        {"name": "b", "type": ["null", "int"], "default": None},
    ],
}

record_a_b = {"a": 234, "b": 345}

schema_dict_a_c = {
    "namespace": "example.avro2",
    "type": "record",
    "name": "evtest",
    "fields": [{"name": "a", "type": "int"}, {"name": "c", "type": ["null", "int"]}],
}


def avro_to_bytes_with_schema(avro_schema, avro_dict):
    with BytesIO() as bytes_io:
        fastavro_writer(bytes_io, avro_schema, [avro_dict])
        return bytes_io.getvalue()


def bytes_with_schema_to_avro(avro_read_schema, binary):
    with BytesIO(binary) as bytes_io:
        reader = fastavro.reader(bytes_io, avro_read_schema)
        return next(reader)


def test_evolution_drop_field():
    record_bytes_a_b = avro_to_bytes_with_schema(schema_dict_a_b, record_a_b)
    record_a = bytes_with_schema_to_avro(schema_dict_a, record_bytes_a_b)
    assert "b" not in record_a


def test_evolution_add_field_with_default():
    record_bytes_a = avro_to_bytes_with_schema(schema_dict_a, record_a)
    record_b = bytes_with_schema_to_avro(schema_dict_a_b, record_bytes_a)
    assert "b" in record_b
    assert record_b.get("b") is None


def test_evolution_add_field_without_default():
    with pytest.raises(
        SchemaResolutionError,
        match="No default value for field c in example.avro2.evtest",
    ):
        record_bytes_a = avro_to_bytes_with_schema(schema_dict_a, record_a)
        bytes_with_schema_to_avro(schema_dict_a_c, record_bytes_a)


def test_enum_evolution_no_default_failure():
    original_schema = {
        "type": "enum",
        "name": "test",
        "symbols": ["FOO", "BAR"],
    }

    new_schema = {
        "type": "enum",
        "name": "test",
        "symbols": ["BAZ", "BAR"],
    }

    original_records = ["FOO"]

    bio = BytesIO()
    fastavro.writer(bio, original_schema, original_records)
    bio.seek(0)

    with pytest.raises(
        fastavro.read.SchemaResolutionError,
        match=re.escape(
            "FOO not found in reader symbol list test, known symbols: ['BAZ', 'BAR']"
        ),
    ):
        list(fastavro.reader(bio, new_schema))


def test_enum_evolution_using_default():
    original_schema = {
        "type": "enum",
        "name": "test",
        "symbols": ["A", "B"],
    }

    new_schema = {
        "type": "enum",
        "name": "test",
        "symbols": ["C", "D"],
        "default": "C",
    }

    original_records = ["A"]

    bio = BytesIO()
    fastavro.writer(bio, original_schema, original_records)
    bio.seek(0)

    new_records = list(fastavro.reader(bio, new_schema))
    assert new_records == ["C"]


def test_schema_matching_with_records_in_arrays():
    """https://github.com/fastavro/fastavro/issues/363"""
    original_schema = {
        "type": "record",
        "name": "DataRecord",
        "fields": [
            {
                "name": "string1",
                "type": "string",
            },
            {
                "name": "subrecord",
                "type": {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "SubRecord",
                        "fields": [
                            {
                                "name": "string2",
                                "type": "string",
                            }
                        ],
                    },
                },
            },
        ],
    }

    new_schema = {
        "type": "record",
        "name": "DataRecord",
        "fields": [
            {
                "name": "string1",
                "type": "string",
            },
            {
                "name": "subrecord",
                "type": {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "SubRecord",
                        "fields": [
                            {
                                "name": "string2",
                                "type": "string",
                            },
                            {
                                "name": "logs",
                                "default": None,
                                "type": [
                                    "null",
                                    {
                                        "type": "array",
                                        "items": {
                                            "type": "record",
                                            "name": "LogRecord",
                                            "fields": [
                                                {
                                                    "name": "msg",
                                                    "type": "string",
                                                    "default": "",
                                                }
                                            ],
                                        },
                                    },
                                ],
                            },
                        ],
                    },
                },
            },
        ],
    }

    record = {
        "string1": "test",
        "subrecord": [{"string2": "foo"}],
    }

    binary = avro_to_bytes_with_schema(original_schema, record)

    output_using_original_schema = bytes_with_schema_to_avro(original_schema, binary)
    assert output_using_original_schema == record

    output_using_new_schema = bytes_with_schema_to_avro(new_schema, binary)
    assert output_using_new_schema == {
        "string1": "test",
        "subrecord": [{"string2": "foo", "logs": None}],
    }


def test_schema_migrate_record_to_union():
    """https://github.com/fastavro/fastavro/issues/406"""
    original_schema = {
        "name": "Item",
        "type": "record",
        "fields": [
            {
                "name": "category",
                "type": {
                    "type": "record",
                    "name": "Category",
                    "fields": [{"name": "name", "type": "string"}],
                },
            }
        ],
    }

    new_schema_record_first = {
        "name": "Item",
        "type": "record",
        "fields": [
            {
                "name": "category",
                "type": [
                    {
                        "type": "record",
                        "name": "Category",
                        "fields": [{"name": "name", "type": "string"}],
                    },
                    "null",
                ],
            }
        ],
    }

    new_schema_null_first = {
        "name": "Item",
        "type": "record",
        "fields": [
            {
                "name": "category",
                "type": [
                    "null",
                    {
                        "type": "record",
                        "name": "Category",
                        "fields": [{"name": "name", "type": "string"}],
                    },
                ],
            }
        ],
    }

    record = {"category": {"name": "my-category"}}

    binary = avro_to_bytes_with_schema(original_schema, record)

    output_using_original_schema = bytes_with_schema_to_avro(original_schema, binary)
    assert output_using_original_schema == record

    output_using_new_schema_record_first = bytes_with_schema_to_avro(
        new_schema_record_first, binary
    )
    assert output_using_new_schema_record_first == record

    output_using_new_schema_null_first = bytes_with_schema_to_avro(
        new_schema_null_first, binary
    )
    assert output_using_new_schema_null_first == record


def test_union_of_lists_evolution_with_doc():
    """https://github.com/fastavro/fastavro/issues/486"""
    original_schema = {
        "name": "test_union_of_lists_evolution_with_doc",
        "type": "record",
        "fields": [
            {
                "name": "id",
                "type": [
                    "null",
                    {
                        "name": "some_record",
                        "type": "record",
                        "fields": [{"name": "field", "type": "string"}],
                    },
                ],
            }
        ],
    }

    new_schema = {
        "name": "test_union_of_lists_evolution_with_doc",
        "type": "record",
        "fields": [
            {
                "name": "id",
                "type": [
                    "null",
                    {
                        "name": "some_record",
                        "type": "record",
                        "doc": "some documentation",
                        "fields": [{"name": "field", "type": "string"}],
                    },
                ],
            }
        ],
    }

    record = {"id": {"field": "foo"}}

    binary = avro_to_bytes_with_schema(original_schema, record)

    output_using_new_schema = bytes_with_schema_to_avro(new_schema, binary)
    assert output_using_new_schema == record


def test_union_of_lists_evolution_with_extra_type():
    """https://github.com/fastavro/fastavro/issues/486"""
    original_schema = {
        "name": "test_union_of_lists_evolution_with_extra_type",
        "type": "record",
        "fields": [
            {
                "name": "id",
                "type": [
                    "null",
                    {
                        "name": "some_record",
                        "type": "record",
                        "fields": [{"name": "field", "type": "string"}],
                    },
                ],
            }
        ],
    }

    new_schema = {
        "name": "test_union_of_lists_evolution_with_extra_type",
        "type": "record",
        "fields": [
            {
                "name": "id",
                "type": [
                    "null",
                    {
                        "name": "some_record",
                        "type": "record",
                        "fields": [{"name": "field", "type": "string"}],
                    },
                    "string",
                ],
            }
        ],
    }

    record = {"id": {"field": "foo"}}

    binary = avro_to_bytes_with_schema(original_schema, record)

    output_using_new_schema = bytes_with_schema_to_avro(new_schema, binary)
    assert output_using_new_schema == record


INT_ARRAY = {"type": "array", "items": "int"}
LONG_ARRAY = {"type": "array", "items": "long"}
INT_MAP = {"type": "map", "values": "int"}
LONG_MAP = {"type": "map", "values": "long"}
ENUM_AB = {"type": "enum", "name": "enum", "symbols": ["A", "B"]}
ENUM2_AB = {"type": "enum", "name": "enum2", "symbols": ["A", "B"]}
ENUM_ABC = {"type": "enum", "name": "enum", "symbols": ["A", "B", "C"]}
INT_UNION = ["int"]
LONG_UNION = ["long"]
FLOAT_UNION = ["float"]
DOUBLE_UNION = ["double"]
STRING_UNION = ["string"]
BYTES_UNION = ["bytes"]
INT_LONG_UNION = ["int", "long"]
INT_FLOAT_UNION = ["int", "float"]
INT_LONG_FLOAT_DOUBLE_UNION = ["int", "long", "float", "double"]
INT_STRING_UNION = ["int", "string"]
STRING_INT_UNION = ["string", "int"]
FIXED_4_BYTES = {"type": "fixed", "name": "fixed", "size": 4}
FIXED_8_BYTES = {"type": "fixed", "name": "fixed", "size": 8}
EMPTY_RECORD = {"type": "record", "name": "record", "fields": []}
A_INT_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [{"name": "a", "type": "int"}],
}
A_DINT_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [{"name": "a", "type": "int", "default": 0}],
}
A_LONG_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [{"name": "a", "type": "long"}],
}
A_INT_B_INT_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
}
A_INT_B_DINT_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [
        {"name": "a", "type": "int"},
        {"name": "b", "type": "int", "default": 0},
    ],
}
A_DINT_B_DINT_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [
        {"name": "a", "type": "int", "default": 0},
        {"name": "b", "type": "int", "default": 0},
    ],
}
ENUM_ABC_ENUM_DEFAULT_A_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [
        {
            "name": "Field",
            "type": {
                "type": "enum",
                "name": "enum",
                "symbols": ["A", "B", "C"],
                "default": "A",
            },
        },
    ],
}
ENUM_AB_ENUM_DEFAULT_A_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [
        {
            "name": "Field",
            "type": {
                "type": "enum",
                "name": "enum",
                "symbols": ["A", "B"],
                "default": "A",
            },
        },
    ],
}
ENUM_ABC_FIELD_DEFAULT_B_ENUM_DEFAULT_A_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [
        {
            "name": "Field",
            "type": {
                "type": "enum",
                "name": "enum",
                "symbols": ["A", "B", "C"],
                "default": "A",
            },
            "default": "B",
        },
    ],
}
ENUM_AB_FIELD_DEFAULT_A_ENUM_DEFAULT_B_RECORD = {
    "type": "record",
    "name": "record",
    "fields": [
        {
            "name": "Field",
            "type": {
                "type": "enum",
                "name": "enum",
                "symbols": ["A", "B"],
                "default": "B",
            },
            "default": "A",
        }
    ],
}
NS_RECORD1 = {
    "type": "record",
    "name": "record",
    "fields": [
        {
            "name": "f1",
            "type": [
                "null",
                {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "inner_record",
                        "namespace": "ns1",
                        "fields": [{"name": "a", "type": "int"}],
                    },
                },
            ],
        }
    ],
}
NS_RECORD2 = {
    "type": "record",
    "name": "record",
    "fields": [
        {
            "name": "f1",
            "type": [
                "null",
                {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "inner_record",
                        "namespace": "ns2",
                        "fields": [{"name": "a", "type": "int"}],
                    },
                },
            ],
        }
    ],
}


@pytest.mark.parametrize(
    "writer_schema,reader_schema",
    [
        ("boolean", "boolean"),
        ("int", "int"),
        ("int", "long"),
        ("long", "long"),
        ("int", "float"),
        ("long", "float"),
        ("int", "double"),
        ("long", "double"),
        ("float", "double"),
        ("string", "string"),
        ("bytes", "bytes"),
        ("string", "bytes"),
        # ("bytes", "string"),
        (INT_ARRAY, INT_ARRAY),
        (INT_ARRAY, LONG_ARRAY),
        (INT_MAP, INT_MAP),
        (INT_MAP, LONG_MAP),
        (ENUM_AB, ENUM_AB),
        (ENUM_AB, ENUM_ABC),
        (INT_UNION, FLOAT_UNION),
        (LONG_UNION, FLOAT_UNION),
        (INT_LONG_UNION, FLOAT_UNION),
        (INT_UNION, INT_UNION),
        (STRING_INT_UNION, INT_STRING_UNION),
        (INT_UNION, LONG_UNION),
        (INT_UNION, FLOAT_UNION),
        (INT_UNION, DOUBLE_UNION),
        (LONG_UNION, FLOAT_UNION),
        (LONG_UNION, DOUBLE_UNION),
        (FLOAT_UNION, DOUBLE_UNION),
        (STRING_UNION, BYTES_UNION),
        # (BYTES_UNION, STRING_UNION),
        (INT_FLOAT_UNION, DOUBLE_UNION),
        (INT_FLOAT_UNION, "float"),
        (INT_LONG_UNION, "long"),
        (INT_FLOAT_UNION, "double"),
        (INT_LONG_FLOAT_DOUBLE_UNION, "double"),
        (FIXED_4_BYTES, FIXED_4_BYTES),
        (EMPTY_RECORD, EMPTY_RECORD),
        (A_INT_RECORD, EMPTY_RECORD),
        (A_INT_RECORD, A_INT_RECORD),
        (A_INT_RECORD, A_DINT_RECORD),
        (A_DINT_RECORD, A_DINT_RECORD),
        (A_DINT_RECORD, A_INT_RECORD),
        (A_INT_RECORD, A_LONG_RECORD),
        (A_INT_B_INT_RECORD, A_INT_RECORD),
        (A_INT_B_INT_RECORD, A_DINT_RECORD),
        (A_INT_RECORD, A_INT_B_DINT_RECORD),
        (EMPTY_RECORD, A_DINT_B_DINT_RECORD),
        (A_INT_RECORD, A_DINT_B_DINT_RECORD),
        (A_DINT_B_DINT_RECORD, A_INT_B_INT_RECORD),
        ({"type": "null"}, {"type": "null"}),
        ("null", "null"),
        (ENUM_ABC_ENUM_DEFAULT_A_RECORD, ENUM_AB_ENUM_DEFAULT_A_RECORD),
        (
            ENUM_ABC_FIELD_DEFAULT_B_ENUM_DEFAULT_A_RECORD,
            ENUM_AB_FIELD_DEFAULT_A_ENUM_DEFAULT_B_RECORD,
        ),
        (A_DINT_B_DINT_RECORD, A_INT_B_INT_RECORD),
        (NS_RECORD2, NS_RECORD1),
    ],
)
def test_schema_compatibility(writer_schema, reader_schema):
    bio = BytesIO()
    writer_data = generate_one(writer_schema)
    fastavro.writer(bio, writer_schema, [writer_data])
    bio.seek(0)

    # This should not throw an exception if the schemas are compatible
    list(fastavro.reader(bio, reader_schema))


def test_bytes_writer_string_reader():
    writer_schema = "bytes"
    reader_schema = "string"

    # If the bytes are utf-8 encoded, reader should work
    bio = BytesIO()
    fastavro.writer(bio, writer_schema, [b"123"])
    bio.seek(0)
    list(fastavro.reader(bio, reader_schema))

    # If the bytes are not utf-8, decoding will fail
    bio = BytesIO()
    fastavro.writer(bio, writer_schema, ["かわいい".encode("cp932")])
    bio.seek(0)
    with pytest.raises(UnicodeDecodeError):
        list(fastavro.reader(bio, reader_schema))


@pytest.mark.parametrize(
    "writer_schema,reader_schema",
    [
        ("int", "null"),
        ("long", "null"),
        ("int", "boolean"),
        ("null", "int"),
        ("boolean", "int"),
        ("long", "int"),
        ("float", "int"),
        ("double", "int"),
        ("float", "long"),
        ("double", "long"),
        ("double", "float"),
        ("string", "double"),
        ("string", FIXED_4_BYTES),
        ("boolean", "string"),
        ("int", "string"),
        ("null", "bytes"),
        ("int", "bytes"),
        ("int", A_INT_RECORD),
        (LONG_ARRAY, INT_ARRAY),
        (INT_ARRAY, INT_MAP),
        (INT_MAP, INT_ARRAY),
        (LONG_MAP, INT_MAP),
        (ENUM2_AB, "int"),
        ("int", ENUM2_AB),
        (FIXED_4_BYTES, FIXED_8_BYTES),
        (FIXED_8_BYTES, FIXED_4_BYTES),
    ],
)
def test_schema_incompatibility(writer_schema, reader_schema):
    bio = BytesIO()
    writer_data = generate_one(writer_schema)
    fastavro.writer(bio, writer_schema, [writer_data])
    bio.seek(0)

    with pytest.raises(SchemaResolutionError):
        list(fastavro.reader(bio, reader_schema))


def test_union_writer_simple_reader():
    writer_schema = INT_LONG_FLOAT_DOUBLE_UNION
    writer_data = ("float", generate_one("float"))
    for reader_schema in INT_LONG_FLOAT_DOUBLE_UNION:
        bio = BytesIO()
        fastavro.writer(bio, writer_schema, [writer_data])
        bio.seek(0)

        # If we are reading as an int or long, it should fail. If we are reading
        # as a float or double, it should pass
        if reader_schema in ("int", "long"):
            with pytest.raises(SchemaResolutionError):
                list(fastavro.reader(bio, reader_schema))
        else:
            list(fastavro.reader(bio, reader_schema))


def test_writer_enum_more_symbols_than_reader_enum():
    writer_schema = ENUM_ABC
    reader_schema = ENUM_AB

    for symbol in writer_schema["symbols"]:
        bio = BytesIO()
        fastavro.writer(bio, writer_schema, [symbol])
        bio.seek(0)

        # If the symbol is in the reader symbols, it should work. Otherwise it
        # should fail
        if symbol in reader_schema["symbols"]:
            list(fastavro.reader(bio, reader_schema))
        else:
            with pytest.raises(
                SchemaResolutionError,
                match=re.escape(
                    "C not found in reader symbol list enum, known symbols: ['A', 'B']"
                ),
            ):
                list(fastavro.reader(bio, reader_schema))


def test_union_of_schemas_evolution():
    """https://github.com/fastavro/fastavro/issues/553"""
    original_schema = [
        {
            "name": "other_record",
            "type": "record",
            "fields": [
                {"name": "other_one", "type": "boolean"},
                {"name": "other_two", "type": "float"},
            ],
        },
        {
            "name": "root_record",
            "type": "record",
            "fields": [
                {"name": "one", "type": "boolean"},
                {"name": "two", "type": "float"},
                {"name": "three", "type": "other_record"},
            ],
        },
    ]

    new_schema = [
        {
            "name": "other_record",
            "type": "record",
            "fields": [
                {"name": "other_two", "type": "float"},
                {"name": "new_three", "type": "float", "default": 0.0},
            ],
        },
        {
            "name": "root_record",
            "type": "record",
            "fields": [{"name": "three", "type": "other_record"}],
        },
    ]

    record = {"one": True, "two": 0.0, "three": {"other_one": False, "other_two": 1.0}}

    binary = avro_to_bytes_with_schema(original_schema, record)

    output_using_new_schema = bytes_with_schema_to_avro(new_schema, binary)
    assert output_using_new_schema == {"three": {"other_two": 1.0, "new_three": 0.0}}


def test_records_match_by_unnamespaced_name():
    """https://issues.apache.org/jira/browse/AVRO-3561"""
    original_schema = {
        "name": "ns.test_record",
        "type": "record",
        "fields": [{"name": "f1", "type": "int"}],
    }

    new_schema = {
        "name": "ns.foo.test_record",
        "type": "record",
        "fields": [
            {"name": "f1", "type": "int"},
            {"name": "f2", "type": "int", "default": 3},
        ],
    }

    record = {"f1": 0}

    binary = avro_to_bytes_with_schema(original_schema, record)

    output_using_new_schema = bytes_with_schema_to_avro(new_schema, binary)
    assert output_using_new_schema == {"f1": 0, "f2": 3}


def test_named_type_inline_writer_named_reference_reader():
    """https://github.com/fastavro/fastavro/issues/896"""
    writer_schema = {
        "type": "record",
        "name": "Envelope",
        "fields": [
            {
                "name": "event",
                "type": [
                    {
                        "type": "record",
                        "name": "A",
                        "fields": [
                            {
                                "name": "c",
                                "type": {
                                    "type": "enum",
                                    "name": "Color",
                                    "symbols": ["RED", "GREEN"],
                                },
                            },
                        ],
                    },
                    {
                        "type": "record",
                        "name": "B",
                        "fields": [
                            {"name": "c", "type": "Color"},
                        ],
                    },
                ],
            },
        ],
    }

    reader_schema = {
        "type": "record",
        "name": "Envelope",
        "fields": [
            {
                "name": "event",
                "type": [
                    {
                        "type": "record",
                        "name": "B",
                        "fields": [
                            {
                                "name": "c",
                                "type": {
                                    "type": "enum",
                                    "name": "Color",
                                    "symbols": ["RED", "GREEN"],
                                },
                            },
                        ],
                    },
                    {
                        "type": "record",
                        "name": "A",
                        "fields": [
                            {"name": "c", "type": "Color"},
                        ],
                    },
                ],
            },
        ],
    }

    parsed_writer = fastavro.parse_schema(writer_schema)
    parsed_reader = fastavro.parse_schema(reader_schema)

    for record_name in ("A", "B"):
        record = {"event": (record_name, {"c": "GREEN"})}
        bio = BytesIO()
        fastavro.schemaless_writer(bio, parsed_writer, record)
        bio.seek(0)
        decoded = fastavro.schemaless_reader(
            bio, parsed_writer, parsed_reader, return_record_name=True
        )
        assert decoded == record


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
@pytest.mark.parametrize(
    "named_type,option",
    [
        (
            {
                "type": "record",
                "name": "Part",
                "fields": [{"name": "x", "type": "int"}],
            },
            "return_record_name",
        ),
        (
            {
                "type": "record",
                "name": "Part",
                "fields": [{"name": "x", "type": "int"}],
            },
            "return_named_type",
        ),
        (
            {"type": "enum", "name": "Part", "symbols": ["A", "B"]},
            "return_named_type",
        ),
        (
            {"type": "fixed", "name": "Part", "size": 2},
            "return_named_type",
        ),
    ],
)
def test_union_name_when_named_type_definition_moves_between_fields(
    reader, named_type, option
):
    """https://github.com/fastavro/fastavro/issues/921"""
    writer_schema = {
        "type": "record",
        "name": "Root",
        "fields": [
            {"name": "first", "type": ["null", named_type]},
            {"name": "second", "type": ["null", "Part"]},
        ],
    }
    # Same fields, but the reader defines Part in the other field
    reader_schema = {
        "type": "record",
        "name": "Root",
        "fields": [
            {"name": "second", "type": ["null", named_type]},
            {"name": "first", "type": ["null", "Part"]},
        ],
    }
    values = {
        "record": ({"x": 3}, {"x": 4}),
        "enum": ("A", "B"),
        "fixed": (b"ab", b"cd"),
    }[named_type["type"]]

    bio = BytesIO()
    fastavro.schemaless_writer(
        bio, writer_schema, {"first": values[0], "second": values[1]}
    )
    bio.seek(0)
    decoded = reader(bio, writer_schema, reader_schema, **{option: True})
    assert decoded == {"first": ("Part", values[0]), "second": ("Part", values[1])}


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
def test_nullable_named_schema_reference_in_reader_union(reader):
    """A reader union reference resolves an inline writer named schema.

    https://github.com/fastavro/fastavro/issues/780
    """
    writer_schema = {
        "type": "record",
        "name": "ProtocolA",
        "namespace": "test",
        "fields": [
            {
                "name": "foo",
                "type": {
                    "type": "record",
                    "name": "simpleRecord",
                    "fields": [
                        {"name": "a", "type": "long"},
                        {"name": "b", "type": "int"},
                    ],
                },
            }
        ],
    }
    reader_schema = {
        "type": "record",
        "name": "ProtocolA",
        "namespace": "test",
        "fields": [
            {
                "name": "bar",
                "type": [
                    "null",
                    {
                        "type": "record",
                        "name": "simpleRecord",
                        "fields": [
                            {"name": "a", "type": "long"},
                            {"name": "b", "type": "int"},
                        ],
                    },
                ],
                "default": None,
            },
            {"name": "foo", "type": ["null", "simpleRecord"], "default": None},
        ],
    }

    bio = BytesIO()
    fastavro.schemaless_writer(bio, writer_schema, {"foo": {"a": 101, "b": 1512}})
    bio.seek(0)
    decoded = reader(bio, writer_schema, reader_schema, return_record_name=True)
    assert decoded == {"foo": {"a": 101, "b": 1512}, "bar": None}


def _same_name_types(kind):
    """Two named types that only differ in their namespace, and their values"""
    if kind == "record":
        v1 = {"fields": [{"name": "id", "type": "long"}]}
        v2 = {
            "fields": [
                {"name": "id", "type": "long"},
                {"name": "total", "type": "double"},
            ]
        }
        values = {"id": 1}, {"id": 7, "total": 9.5}
    elif kind == "enum":
        v1 = {"symbols": ["A", "B"], "default": "A"}
        v2 = {"symbols": ["B", "C"]}
        values = "A", "C"
    else:
        v1 = v2 = {"size": 2}
        values = b"v1", b"v2"
    types = [
        {"type": kind, "name": "Order", "namespace": namespace, **schema}
        for namespace, schema in (("v1", v1), ("v2", v2))
    ]
    return types, values


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
@pytest.mark.parametrize("by_reference", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("kind", ["record", "enum", "fixed"])
def test_reader_union_prefers_branch_with_same_full_name(
    reader, by_reference, reverse, kind
):
    """Named types match on their unqualified name, but if several branches of
    the reader's union do, the one with the writer's full name has to be used."""
    types, values = _same_name_types(kind)

    def schema(union, extra_fields):
        fields = []
        if by_reference:
            fields += [{"name": t["namespace"], "type": t} for t in types]
            union = [f"{t['namespace']}.Order" for t in union]
        fields += [{"name": "union", "type": union}, {"name": "single", "type": "int"}]
        return {"type": "record", "name": "Event", "fields": fields + extra_fields}

    writer_schema = schema(types, [])
    reader_schema = schema(
        types[::-1] if reverse else types,
        [{"name": "new", "type": "string", "default": ""}],
    )

    for name, value in zip(("v1.Order", "v2.Order"), values):
        record = {"union": (name, value), "single": 3}
        if by_reference:
            record.update(v1=values[0], v2=values[1])
        bio = BytesIO()
        fastavro.schemaless_writer(bio, writer_schema, record)
        bio.seek(0)
        decoded = reader(bio, writer_schema, reader_schema, return_named_type=True)
        assert decoded == {**record, "new": ""}


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
def test_reader_union_full_name_when_writer_is_not_a_union(reader):
    (v1, v2), (_, value) = _same_name_types("record")
    bio = BytesIO()
    fastavro.schemaless_writer(bio, v2, value)
    bio.seek(0)
    assert reader(bio, v2, ["null", v1, v2]) == value


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
def test_reader_union_prefers_branch_with_full_name_as_alias(reader):
    (v1, v2), (_, value) = _same_name_types("record")
    renamed = {**v2, "name": "Purchase", "aliases": ["v2.Order"]}
    bio = BytesIO()
    fastavro.schemaless_writer(bio, [v1, v2], ("v2.Order", value))
    bio.seek(0)
    decoded = reader(bio, [v1, v2], [v1, renamed], return_record_name=True)
    assert decoded == ("v2.Purchase", value)


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
def test_reader_union_falls_back_to_first_unqualified_match(reader):
    (v1, v2), (value, _) = _same_name_types("record")
    writer_schema = {**v1, "namespace": "v0"}
    bio = BytesIO()
    fastavro.schemaless_writer(bio, writer_schema, value)
    bio.seek(0)
    decoded = reader(bio, writer_schema, ["null", v1, v2])
    assert decoded == value


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("kind", ["record", "enum", "fixed"])
def test_reader_union_defines_type_that_writer_refers_to(reader, reverse, kind):
    """The writer uses the name of a type it has defined before, and the reader's
    union has the definition of that type."""
    (v1, v2), (_, value) = _same_name_types(kind)
    writer_schema = {
        "type": "record",
        "name": "Event",
        "fields": [{"name": "old", "type": v2}, {"name": "order", "type": "v2.Order"}],
    }
    union = ["v1.Order", v2]
    reader_schema = {
        "type": "record",
        "name": "Event",
        "fields": [
            {"name": "first", "type": ["null", v1], "default": None},
            {"name": "order", "type": union[::-1] if reverse else union},
        ],
    }
    bio = BytesIO()
    fastavro.schemaless_writer(bio, writer_schema, {"old": value, "order": value})
    bio.seek(0)
    decoded = reader(bio, writer_schema, reader_schema)
    assert decoded == {"first": None, "order": value}


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
@pytest.mark.parametrize("by_reference", [False, True])
@pytest.mark.parametrize(
    "kind,other",
    [
        ("record", {"type": "enum", "symbols": ["A"]}),
        ("record", {"type": "fixed", "size": 2}),
        ("enum", {"type": "record", "fields": []}),
        ("enum", {"type": "fixed", "size": 2}),
        ("fixed", {"type": "record", "fields": []}),
        ("fixed", {"type": "enum", "symbols": ["A"]}),
        ("fixed", {"type": "fixed", "size": 3}),
    ],
)
def test_reader_union_ignores_full_name_of_incompatible_type(
    reader, by_reference, kind, other
):
    (v1, _), (value, _) = _same_name_types(kind)
    writer_type = {**v1, "namespace": "v2"}
    other = {**other, "name": "v2.Order"}

    def schema(types, order):
        fields = [
            {"name": f"type{i}", "type": ["null", t], "default": None}
            for i, t in enumerate(types)
        ]
        fields.append({"name": "order", "type": order})
        return {"type": "record", "name": "Event", "fields": fields}

    if by_reference:
        writer_schema = schema([writer_type], ["v2.Order"])
        reader_schema = schema([v1, other], ["v1.Order", "v2.Order"])
    else:
        writer_schema = schema([], [writer_type])
        reader_schema = schema([], [v1, other])

    bio = BytesIO()
    fastavro.schemaless_writer(bio, writer_schema, {"order": ("v2.Order", value)})
    bio.seek(0)
    decoded = reader(bio, writer_schema, reader_schema, return_named_type=True)
    assert decoded["order"] == ("v1.Order", value)


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
@pytest.mark.parametrize("by_reference", [False, True])
@pytest.mark.parametrize(
    "writer_name,renamed,expected",
    [
        # The alias is v2.Order
        ("v2.Order", "v2.Purchase", "v2.Purchase"),
        ("Order", "v2.Purchase", "v1.Order"),
        ("v3.Order", "v2.Purchase", "v1.Order"),
        # The alias is Order, without a namespace
        ("Order", "Purchase", "Purchase"),
        ("v2.Order", "Purchase", "v1.Order"),
    ],
)
def test_reader_union_alias_without_namespace(
    reader, by_reference, writer_name, renamed, expected
):
    """An alias without a namespace is in the namespace of the reader's type"""
    fields = [{"name": "id", "type": "long"}]
    writer_schema = [{"type": "record", "name": writer_name, "fields": fields}]
    types = [
        {"type": "record", "name": "v1.Order", "fields": fields},
        {"type": "record", "name": renamed, "aliases": ["Order"], "fields": fields},
    ]
    names = ["v1.Order", renamed]
    reader_schema = {
        "type": "record",
        "name": "Event",
        "fields": [
            {"name": "first", "type": ["null", *types], "default": None},
            {"name": "order", "type": names},
        ],
    }
    if by_reference:
        writer_schema = {
            "type": "record",
            "name": "Event",
            "fields": [{"name": "order", "type": writer_schema}],
        }
    else:
        reader_schema = types

    data = (writer_name, {"id": 7})
    bio = BytesIO()
    fastavro.schemaless_writer(
        bio, writer_schema, {"order": data} if by_reference else data
    )
    bio.seek(0)
    decoded = reader(bio, writer_schema, reader_schema, return_record_name=True)
    if by_reference:
        decoded = decoded["order"]
    assert decoded == (expected, {"id": 7})


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
@pytest.mark.parametrize("exact", [False, True])
def test_reader_union_ignores_alias_metadata_on_array(reader, exact):
    (v1, v2), (_, value) = _same_name_types("record")
    types = [v1, {"type": "array", "items": "int", "aliases": ["unused"]}]
    if exact:
        types.append(v2)

    bio = BytesIO()
    fastavro.schemaless_writer(bio, v2, value)
    bio.seek(0)
    expected = value if exact else {"id": value["id"]}
    assert reader(bio, v2, types) == expected


def test_evolution_bytes_and_fixed_defaults_are_bytes():
    """When schema resolution fills in a default for a ``bytes`` or ``fixed``
    field, the value should be encoded to ``bytes`` (ISO-8859-1) rather than
    returned verbatim as ``str``. See https://github.com/fastavro/fastavro/issues/869
    """
    writer_schema = {
        "type": "record",
        "name": "TestRecord",
        "fields": [{"name": "id", "type": "int"}],
    }
    reader_schema = {
        "type": "record",
        "name": "TestRecord",
        "fields": [
            {"name": "id", "type": "int"},
            {"name": "bytes_field", "type": "bytes", "default": "default bytes"},
            {
                "name": "fixed_field",
                "type": {"type": "fixed", "name": "FixedField", "size": 5},
                "default": "fixed",
            },
        ],
    }

    with BytesIO() as bio:
        fastavro.schemaless_writer(bio, writer_schema, {"id": 1})
        bio.seek(0)
        decoded = fastavro.schemaless_reader(bio, writer_schema, reader_schema)

    assert decoded["bytes_field"] == b"default bytes"
    assert isinstance(decoded["bytes_field"], bytes)
    assert decoded["fixed_field"] == b"fixed"
    assert isinstance(decoded["fixed_field"], bytes)


def test_evolution_nested_bytes_defaults_are_bytes():
    """``bytes``/``fixed`` defaults nested inside union, array, map and record
    types (and behind named-type references) should also be encoded to bytes.
    """
    writer_schema = {
        "type": "record",
        "name": "TestRecord",
        "fields": [{"name": "id", "type": "int"}],
    }
    reader_schema = {
        "type": "record",
        "name": "TestRecord",
        "fields": [
            {"name": "id", "type": "int"},
            {"name": "opt_bytes", "type": ["bytes", "null"], "default": "u"},
            {
                "name": "arr",
                "type": {"type": "array", "items": "bytes"},
                "default": ["a", "b"],
            },
            {
                "name": "mp",
                "type": {"type": "map", "values": "bytes"},
                "default": {"k": "v"},
            },
            {
                "name": "nested",
                "type": {
                    "type": "record",
                    "name": "Inner",
                    "fields": [{"name": "b", "type": "bytes"}],
                },
                "default": {"b": "x"},
            },
            {
                "name": "first_fixed",
                "type": {"type": "fixed", "name": "F", "size": 3},
                "default": "abc",
            },
            {"name": "ref_fixed", "type": "F", "default": "xyz"},
        ],
    }

    with BytesIO() as bio:
        fastavro.schemaless_writer(bio, writer_schema, {"id": 1})
        bio.seek(0)
        decoded = fastavro.schemaless_reader(bio, writer_schema, reader_schema)

    assert decoded["opt_bytes"] == b"u"
    assert decoded["arr"] == [b"a", b"b"]
    assert decoded["mp"] == {"k": b"v"}
    assert decoded["nested"] == {"b": b"x"}
    assert decoded["first_fixed"] == b"abc"
    assert decoded["ref_fixed"] == b"xyz"


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
def test_evolution_float_and_double_defaults_are_floats(reader):
    """Defaults such as "NaN" for ``float``/``double`` fields are converted to
    ``float`` just like the writer does.
    See https://github.com/fastavro/fastavro/issues/926
    """
    writer_schema = {
        "type": "record",
        "name": "TestRecord",
        "fields": [{"name": "id", "type": "int"}],
    }
    reader_schema = {
        "type": "record",
        "name": "TestRecord",
        "fields": [
            {"name": "id", "type": "int"},
            {"name": "nan", "type": "double", "default": "NaN"},
            {"name": "inf", "type": "float", "default": "Infinity"},
            {"name": "one", "type": "float", "default": 1},
            {"name": "opt", "type": ["double", "null"], "default": "-Infinity"},
            {
                "name": "arr",
                "type": {"type": "array", "items": "double"},
                "default": ["NaN", 2],
            },
            {"name": "name", "type": "string", "default": "NaN"},
        ],
    }

    with BytesIO() as bio:
        fastavro.schemaless_writer(bio, writer_schema, {"id": 1})
        bio.seek(0)
        decoded = reader(bio, writer_schema, reader_schema)

    assert math.isnan(decoded["nan"])
    assert decoded["inf"] == math.inf
    assert decoded["one"] == 1.0
    assert isinstance(decoded["one"], float)
    assert decoded["opt"] == -math.inf
    assert math.isnan(decoded["arr"][0])
    assert decoded["arr"][1] == 2.0
    assert isinstance(decoded["arr"][1], float)
    assert decoded["name"] == "NaN"


UTC = datetime.timezone.utc
UUID_STRING = "a4818e1e-8e59-11eb-8dcd-0242ac130003"
DATE = {"type": "int", "logicalType": "date"}
DECIMAL = {"type": "bytes", "logicalType": "decimal", "precision": 4, "scale": 2}
FIXED_DECIMAL = {
    "type": "fixed",
    "name": "Price",
    "size": 2,
    "logicalType": "decimal",
    "precision": 4,
    "scale": 2,
}


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
@pytest.mark.parametrize(
    "field_type,default,expected",
    [
        (DATE, 1, datetime.date(1970, 1, 2)),
        (
            {"type": "long", "logicalType": "timestamp-millis"},
            1500,
            datetime.datetime(1970, 1, 1, 0, 0, 1, 500000, tzinfo=UTC),
        ),
        ({"type": "long", "logicalType": "time-micros"}, 7, datetime.time(0, 0, 0, 7)),
        (
            {"type": "string", "logicalType": "uuid"},
            UUID_STRING,
            uuid.UUID(UUID_STRING),
        ),
        (DECIMAL, "\u0001\u00ff", Decimal("5.11")),
        (FIXED_DECIMAL, "\u00ff\u00ff", Decimal("-0.01")),
        (["null", DATE], 1, datetime.date(1970, 1, 2)),
        (["null", DATE], None, None),
        ({"type": "array", "items": DATE}, [0], [datetime.date(1970, 1, 1)]),
        ({"type": "map", "values": DECIMAL}, {"a": "\u0001"}, {"a": Decimal("0.01")}),
        (
            {
                "type": "record",
                "name": "Item",
                "fields": [
                    {"name": "price", "type": FIXED_DECIMAL},
                    {"name": "old_price", "type": "Price", "default": "\u0000\u0002"},
                ],
            },
            {"price": "\u0000\u0001"},
            {"price": Decimal("0.01"), "old_price": Decimal("0.02")},
        ),
        ({"type": "int", "logicalType": "unknown"}, 1, 1),
    ],
)
def test_evolution_defaults_use_logical_types(reader, field_type, default, expected):
    """A default has the same type as a value that is read from the data"""
    writer_schema = {"type": "record", "name": "TestRecord", "fields": []}
    reader_schema = {
        "type": "record",
        "name": "TestRecord",
        "fields": [{"name": "value", "type": field_type, "default": default}],
    }

    with BytesIO() as bio:
        fastavro.schemaless_writer(bio, writer_schema, {})
        bio.seek(0)
        decoded = reader(bio, writer_schema, reader_schema)

    assert decoded == {"value": expected}
    assert type(decoded["value"]) is type(expected)


RECORD_A = {
    "type": "record",
    "name": "A",
    "fields": [
        {"name": "a", "type": "string"},
        {"name": "n", "type": "int", "default": 7},
    ],
}
RECORD_B = {
    "type": "record",
    "name": "B",
    "fields": [{"name": "b", "type": "bytes"}],
}


def record_with(name, field_type, **field):
    fields = [{"name": "items", "type": field_type, **field}]
    return {"type": "record", "name": name, "fields": fields}


INT_ARRAY = {"type": "array", "items": "int"}
BYTES_ARRAY = {"type": "array", "items": "bytes"}
ENUM = {"type": "enum", "name": "E", "symbols": ["X"]}
FIXED = {"type": "fixed", "name": "F", "size": 2}


@pytest.mark.parametrize(
    "reader", [fastavro.schemaless_reader, _read_py.schemaless_reader]
)
@pytest.mark.parametrize(
    "union,default,expected",
    [
        (["float", "null"], None, None),
        (["double", "null"], None, None),
        ([{"type": "array", "items": "int"}, "null"], None, None),
        ([{"type": "map", "values": "int"}, "null"], None, None),
        ([RECORD_A, "null"], None, None),
        (["double", "string"], "abc", "abc"),
        (["bytes", "string"], "\u0100", "\u0100"),
        (["double", "boolean"], True, True),
        (["null", "bytes"], "\u00ff", b"\xff"),
        (["null", "double"], "Infinity", math.inf),
        (["null", RECORD_A], {"a": "x"}, {"a": "x", "n": 7}),
        ([RECORD_A, RECORD_B], {"b": "\u00ff"}, {"b": b"\xff"}),
        ([{"type": "array", "items": RECORD_A}, "A"], {"a": "x"}, {"a": "x", "n": 7}),
        # Records whose fields have the same name, only the values differ
        (
            ["null", record_with("A", INT_ARRAY), record_with("B", "int")],
            {"items": 7},
            {"items": 7},
        ),
        (
            [record_with("A", INT_ARRAY), record_with("B", BYTES_ARRAY)],
            {"items": ["\u00ff"]},
            {"items": [b"\xff"]},
        ),
        (
            [
                record_with("A", {"type": "map", "values": ["null", "int"]}),
                record_with("B", {"type": "map", "values": ["null", "bytes"]}),
            ],
            {"items": {"k": "\u00ff"}},
            {"items": {"k": b"\xff"}},
        ),
        (
            [
                record_with("A", ENUM),
                record_with("B", FIXED),
                record_with("C", "bytes"),
            ],
            {"items": "\u00ff"},
            {"items": b"\xff"},
        ),
        # The first record doesn't have this field
        (["null", record_with("A", "int", default=1), RECORD_B], {"b": ""}, {"b": b""}),
        # No branch matches, so the first one is used
        (["double", "null"], True, 1.0),
    ],
)
def test_evolution_union_default_uses_the_branch_it_matches(
    reader, union, default, expected
):
    """The default of a union can belong to any of its branches.
    See https://github.com/fastavro/fastavro/issues/723
    """
    writer_schema = {"type": "record", "name": "TestRecord", "fields": []}
    reader_schema = {
        "type": "record",
        "name": "TestRecord",
        "fields": [{"name": "value", "type": union, "default": default}],
    }

    decoded = reader(BytesIO(b""), writer_schema, reader_schema)
    assert decoded == {"value": expected}
    assert type(decoded["value"]) is type(expected)


@pytest.mark.parametrize(
    "reader", [fastavro.read.schemaless_reader, fastavro._read_py.schemaless_reader]
)
def test_schema_mismatch_different_named_kinds(reader):
    fixed_schema = {"type": "fixed", "name": "Foo", "size": 4}
    enum_schema = {"type": "enum", "name": "Foo", "symbols": ["A", "B"]}
    record_schema = {
        "type": "record",
        "name": "Foo",
        "fields": [{"name": "x", "type": "int"}],
    }

    cases = [
        (fixed_schema, enum_schema, b"1234"),
        (enum_schema, fixed_schema, "A"),
        (record_schema, fixed_schema, {"x": 1}),
    ]
    for w_schema, r_schema, datum in cases:
        with BytesIO() as bio:
            fastavro.schemaless_writer(bio, w_schema, datum)
            bio.seek(0)
            with pytest.raises(SchemaResolutionError):
                reader(bio, w_schema, r_schema)
