from .schema import extract_record_type

VERSION = 1
MAGIC = b"Obj" + chr(VERSION).encode()
SYNC_SIZE = 16
HEADER_SCHEMA = {
    "type": "record",
    "name": "org.apache.avro.file.Header",
    "fields": [
        {
            "name": "magic",
            "type": {"type": "fixed", "name": "magic", "size": len(MAGIC)},
        },
        {"name": "meta", "type": {"type": "map", "values": "bytes"}},
        {"name": "sync", "type": {"type": "fixed", "name": "sync", "size": SYNC_SIZE}},
    ],
}


PROMOTABLE_TYPES = frozenset(("int", "long", "float", "string", "bytes"))

# The Python types of the defaults in a parsed JSON schema
DEFAULT_TYPES = {
    "null": type(None),
    "boolean": bool,
    "int": int,
    "long": int,
    "string": str,
}


class SchemaResolutionError(Exception):
    pass


def reader_union_candidates(writer_schema, reader_union):
    """The branches of a reader union to try for a writer schema.

    A branch of the writer's own type wins over an earlier branch the writer
    type could only be promoted to.
    """
    writer_type = (
        writer_schema["type"] if isinstance(writer_schema, dict) else writer_schema
    )
    if isinstance(writer_type, str) and writer_type in PROMOTABLE_TYPES:
        for schema in reader_union:
            schema_type = schema["type"] if isinstance(schema, dict) else schema
            if schema_type == writer_type:
                return (schema,)
    return reader_union


def union_default_branch(union, default, reader_schemas):
    """The branch of a reader union that a default belongs to, which is the first
    one that it matches."""
    for schema in union:
        if _default_matches(schema, default, reader_schemas):
            return schema
    return union[0]


def _default_matches(schema, default, reader_schemas):
    """Whether a default, including the values inside it, is valid for a schema"""
    record_type = extract_record_type(schema)

    if record_type in DEFAULT_TYPES:
        return isinstance(default, DEFAULT_TYPES[record_type])
    elif record_type in ("float", "double"):
        if isinstance(default, str):
            # Values like "NaN" are strings in JSON
            try:
                float(default)
            except ValueError:
                return False
            return True
        return isinstance(default, (int, float)) and not isinstance(default, bool)
    elif record_type == "enum":
        return default in schema["symbols"]
    elif record_type in ("bytes", "fixed"):
        # Each character stands for one byte
        return (
            isinstance(default, str)
            and all(ord(character) < 256 for character in default)
            and (record_type == "bytes" or len(default) == schema["size"])
        )
    elif record_type == "array":
        return isinstance(default, list) and all(
            _default_matches(schema["items"], item, reader_schemas) for item in default
        )
    elif record_type == "map":
        return isinstance(default, dict) and all(
            _default_matches(schema["values"], value, reader_schemas)
            for value in default.values()
        )
    elif record_type == "union":
        return any(_default_matches(s, default, reader_schemas) for s in schema)
    elif record_type in ("record", "error"):
        fields = {field["name"]: field for field in schema["fields"]}
        return (
            isinstance(default, dict)
            and default.keys() <= fields.keys()
            and all(
                (
                    _default_matches(field["type"], default[name], reader_schemas)
                    if name in default
                    else "default" in field
                )
                for name, field in fields.items()
            )
        )
    else:
        return _default_matches(reader_schemas[record_type], default, reader_schemas)


def missing_codec_lib(codec, *libraries):
    def missing(fo):
        raise ValueError(
            f"{codec} codec is supported but you need to install one of the "
            + f"following libraries: {libraries}"
        )

    return missing
