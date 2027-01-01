from io import BytesIO
import pickle
from os.path import join, abspath, dirname
import pytest
import fastavro
from fastavro import _schema_py
from fastavro.repository import AbstractSchemaRepository, SchemaRepositoryError
from fastavro.schema import (
    SchemaParseException,
    UnknownType,
    parse_schema,
    expand_schema,
)

# fastavro.schema is the compiled module when it is available, so the pure python
# module needs to be tested explicitly
both_implementations = pytest.mark.parametrize(
    "schema_module", [fastavro.schema, _schema_py], ids=["default", "pure_python"]
)


def test_named_types_have_names():
    record_schema = {"type": "record", "fields": [{"name": "field", "type": "string"}]}

    with pytest.raises(SchemaParseException):
        fastavro.parse_schema(record_schema)

    error_schema = {"type": "error", "fields": [{"name": "field", "type": "string"}]}

    with pytest.raises(SchemaParseException):
        fastavro.parse_schema(error_schema)

    fixed_schema = {"type": "fixed", "size": 1}

    with pytest.raises(SchemaParseException):
        fastavro.parse_schema(fixed_schema)

    enum_schema = {"type": "enum", "symbols": ["FOO"]}

    with pytest.raises(SchemaParseException):
        fastavro.parse_schema(enum_schema)

    # Should parse with name
    for schema in (record_schema, error_schema, fixed_schema, enum_schema):
        schema["name"] = "test_named_types_have_names"
        fastavro.parse_schema(schema)


def test_malformed_record_field_raises():
    # A record field that is not a dict, or is missing name/type, must raise
    # SchemaParseException rather than a bare AttributeError/KeyError.
    for fields in (
        "notalist",
        [42],
        ["astring"],
        [{"name": "f"}],
        [{"type": "int"}],
    ):
        with pytest.raises(SchemaParseException):
            fastavro.parse_schema(
                {
                    "type": "record",
                    "name": "test_malformed_record_field",
                    "fields": fields,
                }
            )


def test_parse_schema():
    schema = {
        "type": "record",
        "name": "test_parse_schema",
        "fields": [{"name": "field", "type": "string"}],
    }

    parsed_schema = parse_schema(schema)
    assert "__fastavro_parsed" in parsed_schema

    parsed_schema_again = parse_schema(parsed_schema)
    assert parsed_schema_again == parsed_schema


def test_unknown_type():
    with pytest.raises(UnknownType):
        parse_schema({"type": "unknown"})


def test_aliases_are_preserved():
    schema = {
        "type": "record",
        "name": "test_parse_schema",
        "fields": [{"name": "field", "type": "string", "aliases": ["test"]}],
    }

    parsed_schema = parse_schema(schema)
    assert "aliases" in parsed_schema["fields"][0]


def test_aliases_is_a_list():
    """https://github.com/fastavro/fastavro/issues/206"""
    schema = {
        "type": "record",
        "name": "test_parse_schema",
        "fields": [{"name": "field", "type": "string", "aliases": "foobar"}],
    }

    with pytest.raises(SchemaParseException):
        parse_schema(schema)


def test_decimal_scale_is_an_int():
    """https://github.com/fastavro/fastavro/issues/262"""
    schema = {
        "type": "record",
        "name": "test_scale_is_an_int",
        "fields": [
            {
                "name": "field",
                "type": {
                    "logicalType": "decimal",
                    "precision": 5,
                    "scale": "2",
                    "type": "bytes",
                },
            }
        ],
    }

    with pytest.raises(
        SchemaParseException, match="decimal scale must be a positive integer"
    ):
        parse_schema(schema)


def test_decimal_scale_is_a_positive_int():
    """https://github.com/fastavro/fastavro/issues/457"""
    schema = {
        "type": "record",
        "name": "test_scale_is_an_int",
        "fields": [
            {
                "name": "field",
                "type": {
                    "logicalType": "decimal",
                    "precision": 5,
                    "scale": -2,
                    "type": "bytes",
                },
            }
        ],
    }

    with pytest.raises(
        SchemaParseException, match="decimal scale must be a positive integer"
    ):
        parse_schema(schema)


def test_decimal_precision_is_an_int():
    """https://github.com/fastavro/fastavro/issues/262"""
    schema = {
        "type": "record",
        "name": "test_scale_is_an_int",
        "fields": [
            {
                "name": "field",
                "type": {
                    "logicalType": "decimal",
                    "precision": "5",
                    "scale": 2,
                    "type": "bytes",
                },
            }
        ],
    }

    with pytest.raises(
        SchemaParseException,
        match="decimal precision must be a positive integer",
    ):
        parse_schema(schema)


def test_decimal_precision_is_a_positive_int():
    """https://github.com/fastavro/fastavro/issues/457"""
    schema = {
        "type": "record",
        "name": "test_scale_is_an_int",
        "fields": [
            {
                "name": "field",
                "type": {
                    "logicalType": "decimal",
                    "precision": -5,
                    "scale": 2,
                    "type": "bytes",
                },
            }
        ],
    }

    with pytest.raises(
        SchemaParseException,
        match="decimal precision must be a positive integer",
    ):
        parse_schema(schema)


def test_decimal_precision_is_greater_than_scale():
    """https://github.com/fastavro/fastavro/issues/457"""
    schema = {
        "type": "record",
        "name": "test_scale_is_an_int",
        "fields": [
            {
                "name": "field",
                "type": {
                    "logicalType": "decimal",
                    "precision": 5,
                    "scale": 10,
                    "type": "bytes",
                },
            }
        ],
    }

    with pytest.raises(
        SchemaParseException,
        match="decimal scale must be less than or equal to",
    ):
        parse_schema(schema)


def test_decimal_fixed_accommodates_precision():
    """https://github.com/fastavro/fastavro/issues/457"""
    schema = {
        "type": "record",
        "name": "test_scale_is_an_int",
        "fields": [
            {
                "name": "field",
                "type": {
                    "name": "fixed_decimal",
                    "logicalType": "decimal",
                    "precision": 10,
                    "scale": 2,
                    "type": "fixed",
                    "size": 2,
                },
            }
        ],
    }

    with pytest.raises(
        SchemaParseException,
        match=r"decimal precision of \d+ doesn't fit into array of length \d+ which has a max precision of \d+",
    ):
        parse_schema(schema)


@pytest.mark.parametrize(
    "schema",
    [
        {"type": "bytes", "logicalType": "decimal"},
        {"type": "bytes", "logicalType": "decimal", "precision": 0},
        {"type": "bytes", "logicalType": "decimal", "precision": True},
        {
            "type": "bytes",
            "logicalType": "decimal",
            "precision": 5,
            "scale": True,
        },
    ],
)
def test_decimal_precision_is_required(schema):
    with pytest.raises(
        SchemaParseException,
        match="decimal (precision|scale) must be a positive integer",
    ):
        parse_schema(schema)


@pytest.mark.parametrize("size", [None, 0, -1, 1.5, "3", True])
def test_fixed_size_is_a_positive_int(size):
    schema = {"type": "fixed", "name": "fixed_size", "size": size}

    with pytest.raises(
        SchemaParseException, match="fixed size must be a positive integer"
    ):
        parse_schema(schema)


def test_named_type_cannot_be_redefined():
    schema = {
        "type": "record",
        "namespace": "test.avro.training",
        "name": "SomeMessage",
        "fields": [
            {"name": "is_error", "type": "boolean", "default": False},
            {
                "name": "outcome",
                "type": [
                    {"type": "record", "name": "SomeMessage", "fields": []},
                    {
                        "type": "record",
                        "name": "ErrorRecord",
                        "fields": [
                            {
                                "name": "errors",
                                "type": {"type": "map", "values": "string"},
                                "doc": "doc",
                            }
                        ],
                    },
                ],
            },
        ],
    }

    with pytest.raises(
        SchemaParseException,
        match="redefined named type: test.avro.training.SomeMessage",
    ):
        parse_schema(schema)

    schema = {
        "type": "record",
        "name": "SomeMessage",
        "fields": [
            {
                "name": "field1",
                "type": {"type": "record", "name": "ThisName", "fields": []},
            },
            {
                "name": "field2",
                "type": {"type": "enum", "name": "ThisName", "symbols": ["FOO", "BAR"]},
            },
        ],
    }

    with pytest.raises(SchemaParseException, match="redefined named type: ThisName"):
        parse_schema(schema)

    schema = {
        "type": "record",
        "name": "SomeMessage",
        "fields": [
            {
                "name": "field1",
                "type": {"type": "record", "name": "ThatName", "fields": []},
            },
            {
                "name": "field2",
                "type": {"type": "fixed", "name": "ThatName", "size": 8},
            },
        ],
    }

    with pytest.raises(SchemaParseException, match="redefined named type: ThatName"):
        parse_schema(schema)


def test_doc_left_in_parse_schema():
    schema = {
        "type": "record",
        "name": "test_doc_left_in_parse_schema",
        "doc": "blah",
        "fields": [{"name": "field1", "type": "string", "default": ""}],
    }
    assert schema == parse_schema(schema, _write_hint=False)


@both_implementations
def test_schema_fullname_api(schema_module):
    schema = {
        "type": "record",
        "namespace": "namespace",
        "name": "test_schema_fullname_api",
        "fields": [],
    }

    assert schema_module.fullname(schema) == "namespace.test_schema_fullname_api"


@both_implementations
@pytest.mark.parametrize(
    "schema,expected",
    [
        ("string", "string"),
        ({"type": "string"}, "string"),
        ({"type": "long", "logicalType": "timestamp-millis"}, "long"),
        ({"type": "string", "namespace": "ns"}, "string"),
        ({"type": "string", "name": "alias", "namespace": "ns"}, "ns.alias"),
    ],
)
def test_schema_fullname_primitive(schema_module, schema, expected):
    assert schema_module.fullname(schema) == expected


@both_implementations
@pytest.mark.parametrize("schema", [{"type": "record"}, {"type": ["null", "string"]}])
def test_schema_fullname_missing_name(schema_module, schema):
    with pytest.raises(SchemaParseException, match='"name" is a required field'):
        schema_module.fullname(schema)


def test_schema_expansion():
    """https://github.com/fastavro/fastavro/issues/314"""
    sub_schema = {
        "name": "Dependency",
        "namespace": "com.namespace.dependencies",
        "type": "record",
        "fields": [{"name": "sub_field_1", "type": "string"}],
    }

    outer_schema = {
        "name": "MasterSchema",
        "namespace": "com.namespace.master",
        "type": "record",
        "fields": [
            {"name": "field_1", "type": "com.namespace.dependencies.Dependency"}
        ],
    }

    combined = {
        "name": "com.namespace.master.MasterSchema",
        "type": "record",
        "fields": [
            {
                "name": "field_1",
                "type": {
                    "name": "com.namespace.dependencies.Dependency",
                    "type": "record",
                    "fields": [{"name": "sub_field_1", "type": "string"}],
                },
            }
        ],
    }

    parsed = expand_schema([sub_schema, outer_schema])

    assert parsed[1] == combined


def test_schema_expansion_2():
    """https://github.com/fastavro/fastavro/issues/314"""
    original_schema = {
        "name": "MasterSchema",
        "namespace": "com.namespace.master",
        "type": "record",
        "fields": [
            {
                "name": "field_1",
                "type": {
                    "name": "Dependency",
                    "namespace": "com.namespace.dependencies",
                    "type": "record",
                    "fields": [{"name": "sub_field_1", "type": "string"}],
                },
            },
            {"name": "field_2", "type": "com.namespace.dependencies.Dependency"},
        ],
    }

    expanded_schema = {
        "name": "com.namespace.master.MasterSchema",
        "type": "record",
        "fields": [
            {
                "name": "field_1",
                "type": {
                    "name": "com.namespace.dependencies.Dependency",
                    "type": "record",
                    "fields": [{"name": "sub_field_1", "type": "string"}],
                },
            },
            {
                "name": "field_2",
                "type": {
                    "name": "com.namespace.dependencies.Dependency",
                    "type": "record",
                    "fields": [{"name": "sub_field_1", "type": "string"}],
                },
            },
        ],
    }

    assert expanded_schema == expand_schema(original_schema)


def test_expanding_recursive_schemas_should_stop():
    """https://github.com/fastavro/fastavro/issues/314"""
    sub_schema = {
        "name": "LongList",
        "type": "record",
        "fields": [
            {"name": "value", "type": "long"},
            {"name": "next", "type": ["LongList", "null"]},
        ],
    }

    parsed = expand_schema(sub_schema)
    assert sub_schema == parsed


def test_parse_schema_includes_hint_with_list():
    """https://github.com/fastavro/fastavro/issues/444"""
    schema = [
        {
            "type": "record",
            "name": "test_parse_schema_includes_hint_with_list_1",
            "doc": "blah",
            "fields": [{"name": "field1", "type": "string", "default": ""}],
        },
        {
            "type": "record",
            "name": "test_parse_schema_includes_hint_with_list_2",
            "doc": "blah",
            "fields": [{"name": "field2", "type": "string", "default": ""}],
        },
    ]
    parsed_schema = parse_schema(schema)
    for s in parsed_schema:
        assert "__fastavro_parsed" in s


def test_union_schemas_must_have_names_in_order():
    """https://github.com/fastavro/fastavro/issues/450"""
    schema1 = [
        {
            "name": "Location",
            "type": "record",
            "fields": [{"name": "city", "type": "long"}],
        },
        {
            "name": "Weather",
            "type": "record",
            "fields": [{"name": "of", "type": "Location"}],
        },
    ]
    # This should work because Location is defined first
    parse_schema(schema1)

    schema2 = [
        {
            "name": "Weather",
            "type": "record",
            "fields": [{"name": "of", "type": "Location"}],
        },
        {
            "name": "Location",
            "type": "record",
            "fields": [{"name": "city", "type": "long"}],
        },
    ]
    # This should not work because Location is defined after it is used
    with pytest.raises(UnknownType):
        parse_schema(schema2)


def test_using_named_schemas_to_handle_references():
    location = {
        "name": "Location",
        "type": "record",
        "fields": [{"name": "city", "type": "long"}],
    }
    weather = {
        "name": "Weather",
        "type": "record",
        "fields": [{"name": "of", "type": "Location"}],
    }

    named_schemas = {}
    parse_schema(location, named_schemas)
    parse_schema(weather, named_schemas)

    # This should not work because didn't supply the named schemas
    with pytest.raises(UnknownType):
        parse_schema(weather)


def test_load_schema_does_not_make_unions_of_unions():
    """https://github.com/fastavro/fastavro/issues/443"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path)
    assert isinstance(loaded_schema, dict)


def test_load_schema_does_not_make_unions_of_unions_2():
    """https://github.com/fastavro/fastavro/issues/443"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_2")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path)
    assert isinstance(loaded_schema, list)
    for schema in loaded_schema:
        assert not isinstance(schema, list)


def test_load_schema_output_is_correct():
    """https://github.com/fastavro/fastavro/issues/476"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": [
                    "null",
                    {
                        "name": "B",
                        "type": "record",
                        "fields": [
                            {
                                "name": "c",
                                "type": [
                                    "null",
                                    {
                                        "name": "C",
                                        "type": "record",
                                        "fields": [{"name": "foo", "type": "string"}],
                                    },
                                ],
                                "default": None,
                            }
                        ],
                    },
                ],
                "default": None,
            },
            {
                "name": "d",
                "type": [
                    "null",
                    {
                        "name": "D",
                        "type": "record",
                        "fields": [{"name": "bar", "type": "string"}],
                    },
                ],
                "default": None,
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_output_is_correct_3():
    """https://github.com/fastavro/fastavro/issues/476"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_3")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": [
                    "null",
                    {
                        "name": "B",
                        "type": "record",
                        "fields": [
                            {
                                "name": "c",
                                "type": [
                                    "null",
                                    {
                                        "name": "C",
                                        "type": "record",
                                        "fields": [{"name": "foo", "type": "string"}],
                                    },
                                ],
                                "default": None,
                            }
                        ],
                    },
                ],
                "default": None,
            },
            {"name": "c", "type": ["null", "C"], "default": None},
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_output_is_correct_4():
    """https://github.com/fastavro/fastavro/issues/476"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_4")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": [
                    "null",
                    {
                        "name": "B",
                        "type": "record",
                        "fields": [{"name": "foo", "type": "string"}],
                    },
                ],
                "default": None,
            },
            {
                "name": "c",
                "type": [
                    "null",
                    {
                        "name": "C",
                        "type": "record",
                        "fields": [
                            {
                                "name": "b",
                                "type": ["null", "B"],
                                "default": None,
                            },
                        ],
                    },
                ],
                "default": None,
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_output_is_correct_5():
    """https://github.com/fastavro/fastavro/issues/476"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_5")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "map_field",
                "type": {
                    "type": "map",
                    "values": {
                        "name": "B",
                        "type": "record",
                        "fields": [{"name": "foo", "type": "string"}],
                    },
                },
            },
            {"name": "b", "type": "B"},
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_output_is_correct_6():
    """https://github.com/fastavro/fastavro/issues/476"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_6")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "array_field",
                "type": {
                    "type": "array",
                    "items": {
                        "name": "B",
                        "type": "record",
                        "fields": [{"name": "foo", "type": "string"}],
                    },
                },
            },
            {"name": "b", "type": "B"},
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_resolve_namespace():
    """https://github.com/fastavro/fastavro/issues/490"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_7")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "namespace.A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": {
                    "name": "namespace.B",
                    "type": "record",
                    "fields": [{"name": "foo", "type": "string"}],
                },
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_resolve_namespace_enums():
    """https://github.com/fastavro/fastavro/issues/490"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_8")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "namespace.A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": {
                    "name": "namespace.B",
                    "type": "enum",
                    "symbols": ["THIS", "THAT"],
                },
            },
            {
                "name": "c",
                "type": {
                    "name": "namespace.C",
                    "type": "enum",
                    "symbols": ["AND_THIS", "AND_THAT"],
                },
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_resolve_namespace_fixed():
    """https://github.com/fastavro/fastavro/issues/490"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_9")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "namespace.A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": {
                    "name": "namespace.B",
                    "type": "fixed",
                    "size": 4,
                },
            },
            {
                "name": "c",
                "type": {
                    "name": "namespace.C",
                    "type": "fixed",
                    "size": 8,
                },
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_bug():
    """https://github.com/fastavro/fastavro/issues/494"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_10")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": [
                    "null",
                    {
                        "name": "B",
                        "type": "record",
                        "fields": [{"name": "foo", "type": "string"}],
                    },
                ],
                "default": None,
            },
            {
                "name": "c",
                "type": [
                    "null",
                    {
                        "name": "C",
                        "type": "record",
                        "fields": [
                            {
                                "name": "b",
                                "type": ["null", "B"],
                                "default": None,
                            },
                            {
                                "name": "d",
                                "type": [
                                    "null",
                                    {
                                        "name": "D",
                                        "type": "record",
                                        "fields": [{"name": "bar", "type": "string"}],
                                    },
                                ],
                                "default": None,
                            },
                        ],
                    },
                ],
                "default": None,
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_bug_2():
    """https://github.com/fastavro/fastavro/issues/494"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_11")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": {
                    "name": "B",
                    "type": "record",
                    "fields": [
                        {
                            "name": "e",
                            "type": {
                                "name": "E",
                                "type": "record",
                                "fields": [{"name": "baz", "type": "string"}],
                            },
                        },
                    ],
                },
            },
            {
                "name": "c",
                "type": {
                    "name": "C",
                    "type": "record",
                    "fields": [
                        {
                            "name": "d",
                            "type": {
                                "name": "D",
                                "type": "record",
                                "fields": [{"name": "bar", "type": "string"}],
                            },
                        },
                        {"name": "e", "type": "E"},
                    ],
                },
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_ordered():
    """https://github.com/fastavro/fastavro/issues/493"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_12")
    load_order = [
        join(load_schema_dir, "com", "namespace", "E.avsc"),
        join(load_schema_dir, "com", "namespace", "D.avsc"),
        join(load_schema_dir, "com", "C.avsc"),
        join(load_schema_dir, "com", "B.avsc"),
        join(load_schema_dir, "A.avsc"),
    ]

    loaded_schema = fastavro.schema.load_schema_ordered(load_order, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "b",
                "type": {
                    "name": "com.B",
                    "type": "record",
                    "fields": [
                        {
                            "name": "e",
                            "type": {
                                "name": "com.namespace.E",
                                "type": "record",
                                "fields": [{"name": "baz", "type": "string"}],
                            },
                        },
                    ],
                },
            },
            {
                "name": "c",
                "type": {
                    "name": "com.C",
                    "type": "record",
                    "fields": [
                        {
                            "name": "d",
                            "type": {
                                "name": "com.namespace.D",
                                "type": "record",
                                "fields": [{"name": "bar", "type": "string"}],
                            },
                        },
                        {"name": "e", "type": "com.namespace.E"},
                    ],
                },
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_top_level_names():
    """https://github.com/fastavro/fastavro/issues/527"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_13")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = {
        "name": "B",
        "type": "record",
        "fields": [{"name": "foo", "type": "string"}],
    }
    assert loaded_schema == expected_schema


def test_load_schema_top_level_primitive():
    """https://github.com/fastavro/fastavro/issues/527"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_14")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = "string"
    assert loaded_schema == expected_schema


def test_load_schema_union_names():
    """https://github.com/fastavro/fastavro/issues/527"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_15")
    schema_path = join(load_schema_dir, "A.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path, _write_hint=False)

    expected_schema = [
        {
            "name": "B",
            "type": "record",
            "fields": [{"name": "foo", "type": "string"}],
        },
        {
            "name": "C",
            "type": "record",
            "fields": [{"name": "bar", "type": "string"}],
        },
    ]
    assert loaded_schema == expected_schema


def test_load_schema_accepts_custom_repository():
    class LocalSchemaRepository(AbstractSchemaRepository):
        def __init__(self, schemas):
            self.schemas = schemas

        def load(self, subject):
            return self.schemas.get(subject)

    repo = LocalSchemaRepository(
        {
            "A": {
                "name": "A",
                "type": "record",
                "fields": [{"name": "foo", "type": "B"}],
            },
            "B": {
                "name": "B",
                "type": "record",
                "fields": [{"name": "bar", "type": "string"}],
            },
        }
    )

    loaded_schema = fastavro.schema.load_schema("A", repo=repo, _write_hint=False)

    expected_schema = {
        "name": "A",
        "type": "record",
        "fields": [
            {
                "name": "foo",
                "type": {
                    "name": "B",
                    "type": "record",
                    "fields": [{"name": "bar", "type": "string"}],
                },
            },
        ],
    }
    assert loaded_schema == expected_schema


def test_load_schema_with_shared_dependency_across_loads():
    class Repository(dict, AbstractSchemaRepository):
        load = dict.__getitem__

    cat = {"type": "record", "name": "Cat", "fields": []}
    child = {
        "type": "record",
        "name": "Child",
        "fields": [{"name": "cat", "type": "Cat"}],
    }
    parent = {
        "type": "record",
        "name": "Parent",
        "fields": [
            {"name": "child", "type": "Child"},
            {"name": "grandchild", "type": "GrandChild"},
        ],
    }
    grandchild = {
        "type": "record",
        "name": "GrandChild",
        "fields": [{"name": "cat", "type": "Cat"}],
    }
    repo = Repository(Parent=parent, Child=child, GrandChild=grandchild, Cat=cat)
    for name in ("Child", "GrandChild"):
        fastavro.schema.load_schema(name, repo=repo)
    loaded = fastavro.schema.load_schema("Parent", repo=repo)
    assert loaded["fields"][0]["type"]["fields"][0]["type"] == cat
    assert loaded["fields"][1]["type"]["fields"][0]["type"] == "Cat"
    assert child["fields"][0]["type"] == "Cat"


def test_schema_expansion_3():
    """https://github.com/fastavro/fastavro/issues/538"""
    references = {
        "com.namespace.dependencies.Dependency": {
            "name": "Dependency",
            "namespace": "com.namespace.dependencies",
            "type": "record",
            "fields": [{"name": "sub_field_1", "type": "string"}],
        }
    }

    original_schema = {
        "name": "MasterSchema",
        "namespace": "com.namespace.master",
        "type": "record",
        "fields": [
            {"name": "field_2", "type": "com.namespace.dependencies.Dependency"}
        ],
    }

    expected_expanded_schema_fields = [
        {
            "name": "field_2",
            "type": {
                "name": "Dependency",
                "namespace": "com.namespace.dependencies",
                "type": "record",
                "fields": [{"name": "sub_field_1", "type": "string"}],
            },
        }
    ]

    assert isinstance(original_schema, dict)

    try:
        parsed_schema = parse_schema(original_schema, named_schemas=references)
        assert expected_expanded_schema_fields == expand_schema(parsed_schema)["fields"]
    except UnknownType:
        pytest.fail(
            "expand_schema raised UnknownType even though referenced type is part of named_schemas"
        )


def test_explicit_null_namespace():
    """https://github.com/fastavro/fastavro/issues/537"""
    schema = {
        "type": "record",
        "name": "my_schema",
        "namespace": "",
        "fields": [{"name": "subfield", "type": "string"}],
    }
    parsed_schema = parse_schema(schema)
    assert parsed_schema["name"] == "my_schema"


def test_explicit_null_namespace_2():
    """https://github.com/fastavro/fastavro/issues/537"""
    schema = {
        "type": "record",
        "name": "my_schema",
        "namespace": None,
        "fields": [{"name": "subfield", "type": "string"}],
    }
    parsed_schema = parse_schema(schema)
    assert parsed_schema["name"] == "my_schema"


@pytest.mark.parametrize("symbol", [None, 0, "Ż", "0nope", "string with spaces"])
def test_enum_symbols_validation__invalid(symbol):
    """https://github.com/fastavro/fastavro/issues/551"""
    invalid_schema = {
        "type": "record",
        "name": "my_schema",
        "fields": [
            {
                "name": "enum_field",
                "type": {
                    "name": "my_enum",
                    "type": "enum",
                    "symbols": [symbol],
                },
            }
        ],
    }

    with pytest.raises(SchemaParseException) as err:
        parse_schema(invalid_schema)

    assert (
        str(err.value)
        == "Every symbol must match the regular expression [A-Za-z_][A-Za-z0-9_]*"
    )


@pytest.mark.parametrize("symbol", ["OK", "_123", "None", "Enum"])
def test_enum_symbols_validation__correct(symbol):
    """https://github.com/fastavro/fastavro/issues/551"""
    invalid_schema = {
        "type": "record",
        "name": "my_schema",
        "fields": [
            {
                "name": "enum_field",
                "type": {
                    "name": "my_enum",
                    "type": "enum",
                    "symbols": [symbol],
                },
            }
        ],
    }

    try:
        parse_schema(invalid_schema)
    except SchemaParseException:
        pytest.fail(f"valid symbol {symbol} has been incorrectly marked as invalid.")


def test_enum_symbols_validation__uniqueness():
    """https://github.com/fastavro/fastavro/issues/551"""
    invalid_schema = {
        "type": "record",
        "name": "my_schema",
        "fields": [
            {
                "name": "enum_field",
                "type": {
                    "name": "my_enum",
                    "type": "enum",
                    "symbols": ["FOO", "BAR", "FOO"],
                },
            }
        ],
    }

    with pytest.raises(SchemaParseException) as err:
        parse_schema(invalid_schema)

    assert str(err.value) == "All symbols in an enum must be unique"


def test_enum_with_bad_default():
    """https://github.com/fastavro/fastavro/issues/563"""

    schema = {
        "type": "record",
        "name": "test_schema",
        "fields": [
            {
                "name": "test_enum",
                "type": {
                    "name": "test_enum_type",
                    "type": "enum",
                    "symbols": ["NONE"],
                    "default": "UNKNOWN",
                },
            }
        ],
    }

    with pytest.raises(
        SchemaParseException, match="Default value for enum must be in symbols list"
    ):
        fastavro.parse_schema(schema)


def test_foobar():
    """https://github.com/fastavro/fastavro/issues/608"""
    load_schema_dir = join(abspath(dirname(__file__)), "load_schema_test_16")
    schema_path = join(load_schema_dir, "namespace.match.avsc")
    loaded_schema = fastavro.schema.load_schema(schema_path)

    record = {
        "id": "123",
        "team1": {"name": "A"},
        "team2": {"name": "B"},
    }

    bio = BytesIO()
    fastavro.writer(bio, loaded_schema, [record])
    fastavro.writer(bio, loaded_schema, [record])

    bio.seek(0)

    records = list(fastavro.reader(bio))
    assert records == [record, record]


@pytest.mark.parametrize(
    "field_type,default_value",
    (
        (["string", "long"], 10),
        (["float", "null"], None),
        (["float", "string"], "some string"),
    ),
)
def test_default_matches_one_of_union_type(field_type, default_value):
    """https://github.com/fastavro/fastavro/issues/723"""

    schema = {
        "type": "record",
        "name": "test",
        "fields": [
            {
                "name": "union",
                "type": field_type,
                "default": default_value,
            }
        ],
    }

    parse_schema(schema)


@pytest.mark.parametrize(
    "field_type,default_value",
    (
        (["string", "boolean"], 2),
        (["float", "null"], "some string"),
    ),
)
def test_default_matches_none_of_union_type(field_type, default_value):
    """https://github.com/fastavro/fastavro/issues/723"""

    schema = {
        "type": "record",
        "name": "test",
        "fields": [
            {
                "name": "union",
                "type": field_type,
                "default": default_value,
            }
        ],
    }

    with pytest.raises(
        SchemaParseException,
        match=f"Default value <{default_value}> must match a schema in union",
    ):
        parse_schema(schema)


@pytest.mark.parametrize(
    "field_type,default_value",
    (
        ("string", 0),
        ({"type": "map", "values": "string"}, 0),
        ({"type": "enum", "name": "somename", "symbols": ["FOO"]}, 0),
        ({"type": "fixed", "name": "somename", "size": 4}, 0),
        ({"type": "record", "name": "somename", "fields": []}, 0),
        ({"type": "string"}, 0),
        ({"type": "double"}, "foo"),
    ),
)
def test_default_matches_type(field_type, default_value):
    schema = {
        "type": "record",
        "name": "test_default_matches_type",
        "fields": [
            {
                "name": "field",
                "type": field_type,
                "default": default_value,
            }
        ],
    }

    with pytest.raises(
        SchemaParseException,
        match=f"Default value <{default_value}> must match schema type",
    ):
        fastavro.parse_schema(schema)


def test_correct_exception_text_for_default_value_test():
    """https://github.com/fastavro/fastavro/issues/649"""

    schema = {
        "type": "record",
        "name": "test_default_matches_first_union_type",
        "fields": [
            {
                "name": "first_union",
                "type": [
                    "null",
                    {
                        "type": "record",
                        "name": "internal",
                        "fields": [
                            {
                                "name": "internal_field",
                                "type": {"type": "array", "items": "string"},
                                "default": 10,
                            }
                        ],
                    },
                ],
                "default": None,
            }
        ],
    }

    with pytest.raises(
        SchemaParseException,
        match="Default value <10> must match schema type",
    ):
        fastavro.parse_schema(schema)


@both_implementations
@pytest.mark.parametrize("default_value", (0, "NaN"))
@pytest.mark.parametrize(
    "field_type", ("float", "double", {"type": "float"}, {"type": "double"})
)
def test_special_case_defaults(schema_module, field_type, default_value):
    schema = {
        "type": "record",
        "name": "test_special_case_defaults",
        "fields": [
            {
                "name": "field",
                "type": field_type,
                "default": default_value,
            }
        ],
    }

    schema_module.parse_schema(schema)


@both_implementations
@pytest.mark.parametrize(
    "field_type,default_value",
    (
        ("int", True),
        ("int", 2**31),
        ("long", 2**63),
        ("bytes", "€"),
        ({"type": "array", "items": "int"}, [1, "x"]),
        ({"type": "map", "values": "int"}, {"a": "x"}),
        ({"type": "enum", "name": "E", "symbols": ["A"]}, "B"),
        ({"type": "fixed", "name": "F", "size": 3}, "ab"),
        (
            {
                "type": "record",
                "name": "Inner",
                "fields": [{"name": "x", "type": "int"}],
            },
            {"x": "bad"},
        ),
        (
            {
                "type": "record",
                "name": "Inner",
                "fields": [{"name": "x", "type": "int"}],
            },
            {},
        ),
    ),
)
def test_default_value_must_match_nested_schema(
    schema_module, field_type, default_value
):
    schema = {
        "type": "record",
        "name": "test_default_value_must_match_nested_schema",
        "fields": [
            {
                "name": "field",
                "type": field_type,
                "default": default_value,
            }
        ],
    }

    with pytest.raises(SchemaParseException, match="must match"):
        schema_module.parse_schema(schema)


def test_namespace_respected():
    """https://github.com/fastavro/fastavro/issues/690"""
    schema = {
        "type": "record",
        "name": "explicit_namespace.foo",
        "fields": [
            {
                "name": "field1",
                "type": {
                    "type": "record",
                    "name": "bar",
                    "fields": [{"name": "bar_field", "type": "int"}],
                },
            },
            {"name": "field2", "type": "explicit_namespace.bar"},
        ],
    }

    fastavro.parse_schema(schema)


def _record(name, field_type, **kwargs):
    return {
        "type": "record",
        "name": name,
        "fields": [{"name": "field", "type": field_type}],
        **kwargs,
    }


@both_implementations
@pytest.mark.parametrize("options", [{}, {"expand": True}, {"_force": True}])
@pytest.mark.parametrize(
    "schema,location",
    [
        (_record("outer", "bad"), "outer.field"),
        (_record("outer", {"type": "bad"}), "outer.field"),
        (_record("outer", ["null", "bad"]), "outer.field"),
        (_record("outer", {"type": "array", "items": "bad"}), "outer.field[]"),
        (_record("outer", {"type": "map", "values": "bad"}), "outer.field{}"),
        (
            _record("outer", {"type": "map", "values": {"type": "bad"}}),
            "outer.field{}",
        ),
        (_record("outer", _record("sub", "bad")), "outer.field.sub.field"),
        (_record("some.namespace.outer", {"type": "bad"}), "outer.field"),
        (["null", _record("outer", "bad")], "outer.field"),
        ({"type": "array", "items": _record("sub", "bad")}, "[].sub.field"),
        (
            {
                "type": "record",
                "name": "outer",
                "fields": [
                    {"name": "first", "type": _record("sub", "int")},
                    {"name": "second", "type": "bad"},
                ],
            },
            "outer.second",
        ),
    ],
)
def test_unknown_type_location(schema, location, options, schema_module):
    """https://github.com/fastavro/fastavro/issues/656"""
    with pytest.raises(UnknownType) as exc_info:
        schema_module.parse_schema(schema, **options)

    assert str(exc_info.value) == f"unknown type 'bad' used in {location}"


@both_implementations
def test_unknown_type_location_nested_with_namespace(schema_module):
    """https://github.com/fastavro/fastavro/issues/656"""
    schema = {
        "name": "outer",
        "namespace": "test",
        "type": "record",
        "fields": [
            {
                "name": "nested",
                "type": {
                    "type": "array",
                    "items": {"type": "array", "items": _record("sub", "invalid_type")},
                },
            }
        ],
    }

    with pytest.raises(UnknownType) as exc_info:
        schema_module.parse_schema(schema)

    error = exc_info.value
    assert error.name == "test.invalid_type"
    expected = "unknown type 'test.invalid_type' used in outer.nested[][].sub.field"
    assert str(error) == expected
    assert str(pickle.loads(pickle.dumps(error))) == expected


@both_implementations
def test_unknown_type_location_in_already_parsed_schema(schema_module):
    """Old parsed schemas without __named_schemas get parsed again"""
    schema = _record("test.outer", "test.bad", __fastavro_parsed=True)

    with pytest.raises(UnknownType, match="'test.bad' used in outer.field$"):
        schema_module.parse_schema(schema)


@both_implementations
def test_unknown_type_location_with_load_schema(schema_module):
    """https://github.com/fastavro/fastavro/issues/656"""

    class Repo(AbstractSchemaRepository):
        schemas = {"A": _record("A", "B"), "B": _record("B", "C")}

        def load(self, name):
            if name not in self.schemas:
                raise SchemaRepositoryError(name)
            return self.schemas[name]

    with pytest.raises(UnknownType, match="^unknown type 'C' used in B.field$"):
        schema_module.load_schema("A", repo=Repo())


@both_implementations
def test_unknown_type_without_a_location(schema_module):
    with pytest.raises(UnknownType) as exc_info:
        schema_module.parse_schema("bad")

    assert str(exc_info.value) == "bad"
