import os
from warnings import warn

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


# Array items that take no bytes, such as null, never run out of input, so only a
# limit stops a few bytes from asking for an enormous list. The default and the
# count over a whole datum follow the Python package of Apache Avro.
MAX_ZERO_BYTE_ITEMS_ENV = "FASTAVRO_MAX_ZERO_BYTE_ITEMS"
DEFAULT_MAX_ZERO_BYTE_ITEMS = 10_000_000

# Every value of these types takes at least one byte
TYPES_WITH_BYTES = frozenset(
    (
        "boolean",
        "int",
        "long",
        "float",
        "double",
        "bytes",
        "string",
        "enum",
        "array",
        "map",
        "union",
        "error_union",
    )
)


class SchemaResolutionError(Exception):
    pass


def _max_zero_byte_items():
    value = os.environ.get(MAX_ZERO_BYTE_ITEMS_ENV)
    if value is None:
        return DEFAULT_MAX_ZERO_BYTE_ITEMS
    try:
        limit = int(value)
    except ValueError:
        limit = -1
    if limit < 0:
        warn(
            f"Ignoring {MAX_ZERO_BYTE_ITEMS_ENV}={value!r}, "
            + "it must be an integer that is not negative"
        )
        return DEFAULT_MAX_ZERO_BYTE_ITEMS
    return limit


# Looked up only once, because a lookup for each array would slow down the readers
MAX_ZERO_BYTE_ITEMS = _max_zero_byte_items()


def check_zero_byte_items(count):
    """Raise an error if one datum has too many array items that take no bytes"""
    if count > MAX_ZERO_BYTE_ITEMS:
        raise ValueError(
            f"Cannot read {count} array items that take no bytes in the data, "
            + f"the limit for one datum is {MAX_ZERO_BYTE_ITEMS}. If the data is "
            + "valid, raise the limit with the environment variable "
            + f"{MAX_ZERO_BYTE_ITEMS_ENV}"
        )


def takes_no_bytes(schema, named_schemas):
    """Whether every value of a schema is encoded as zero bytes, which is the case
    for null and for records with nothing but such fields.

    The schema can come from the file that is read. So this doesn't call itself,
    because records can nest without a limit, and it looks up every name that the
    readers would look up.
    """
    record_type = extract_record_type(schema)
    if record_type in TYPES_WITH_BYTES:
        return False
    if record_type == "null":
        return True

    if record_type == "record":
        # A quick answer for most records
        for field in schema["fields"]:
            if extract_record_type(field["type"]) in TYPES_WITH_BYTES:
                return False

    pending = [schema]
    # One look at each schema is enough, and ends the search in a record that
    # contains itself
    seen = set()
    while pending:
        schema = pending.pop()
        record_type = extract_record_type(schema)
        if record_type in TYPES_WITH_BYTES:
            return False
        if record_type == "null" or id(schema) in seen:
            continue
        if record_type == "record" or record_type == "error":
            seen.add(id(schema))
            pending.extend([field["type"] for field in schema["fields"]])
        elif record_type == "fixed":
            if schema["size"] > 0:
                return False
        else:
            seen.add(id(schema))
            pending.append(named_schemas["writer"][record_type])
    return True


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
