from io import BytesIO
from typing import IO, Any, Mapping, Optional, Set

from ._schema_common import PRIMITIVES
from .read import schemaless_reader
from .schema import UnknownType, fingerprint, parse_schema, to_parsing_canonical_form
from .types import AvroMessage, Schema
from .write import schemaless_writer

_MARKER = b"\xc3\x01"
_HEADER_SIZE = len(_MARKER) + 8


def _check_named_references(schema: Schema, names: Set[str]) -> None:
    if isinstance(schema, str):
        if schema not in PRIMITIVES and schema not in names:
            raise UnknownType(schema)
    elif isinstance(schema, list):
        for branch in schema:
            _check_named_references(branch, names)
    else:
        schema_type = schema["type"]
        if schema_type in ("record", "error"):
            names.add(schema["name"])
            for field in schema["fields"]:
                _check_named_references(field["type"], names)
        elif schema_type in ("enum", "fixed"):
            names.add(schema["name"])
        elif schema_type == "array":
            _check_named_references(schema["items"], names)
        elif schema_type == "map":
            _check_named_references(schema["values"], names)


def single_object_writer(
    fo: IO[bytes],
    schema: Schema,
    record: Any,
    *,
    strict: bool = False,
    strict_allow_default: bool = False,
    disable_tuple_notation: bool = False,
) -> None:
    """Write one record in Avro single object encoding.

    fo must be a blocking, buffered binary stream, such as a file opened in "wb" mode
    or a BytesIO instance.
    The marker and writer schema fingerprint precede the binary record.
    The schema must define each named type before it is referenced.
    An undefined reference raises :class:`~fastavro.schema.UnknownType`.
    Encoding the record must succeed before anything is written to fo.
    The keyword options have the same meaning as for
    :func:`~fastavro.write.schemaless_writer`.
    """
    parsed_schema = parse_schema(schema)
    _check_named_references(parsed_schema, set())
    # Unmarked schemas are parsed again by canonicalization and encoding.
    # Use their original form so explicit empty namespaces are preserved.
    if isinstance(parsed_schema, dict) and "__fastavro_parsed" in parsed_schema:
        schema = parsed_schema
    canonical_schema = to_parsing_canonical_form(schema)

    payload = BytesIO()
    schemaless_writer(
        payload,
        schema,
        record,
        strict=strict,
        strict_allow_default=strict_allow_default,
        disable_tuple_notation=disable_tuple_notation,
    )
    schema_fingerprint = fingerprint(canonical_schema, "CRC-64-AVRO")
    fo.write(_MARKER + bytes.fromhex(schema_fingerprint) + payload.getvalue())


def single_object_reader(
    fo: IO[bytes],
    writer_schemas: Mapping[str, Schema],
    reader_schema: Optional[Schema] = None,
    return_record_name: bool = False,
    return_record_name_override: bool = False,
    handle_unicode_errors: str = "strict",
    return_named_type: bool = False,
    return_named_type_override: bool = False,
) -> AvroMessage:
    """Read one Avro single object message from fo.

    fo must be a blocking, buffered binary stream, such as a file opened in "rb" mode
    or a BytesIO instance.
    writer_schemas maps CRC-64-AVRO fingerprint strings to writer schemas.
    Compute each key from the corresponding self-contained writer schema.
    reader_schema and the remaining options have the same meaning as for
    :func:`~fastavro.read.schemaless_reader`.

    Raises EOFError for an incomplete header and ValueError for an invalid
    marker or an unknown fingerprint.
    """
    header = fo.read(_HEADER_SIZE)
    if len(header) < _HEADER_SIZE:
        raise EOFError("Incomplete Avro single object header")
    if not header.startswith(_MARKER):
        raise ValueError("Invalid Avro single object marker")

    schema_fingerprint = header[len(_MARKER) :].hex()
    try:
        writer_schema = writer_schemas[schema_fingerprint]
    except KeyError:
        raise ValueError(
            f"Unknown Avro schema fingerprint: {schema_fingerprint}"
        ) from None

    return schemaless_reader(
        fo,
        writer_schema,
        reader_schema,
        return_record_name=return_record_name,
        return_record_name_override=return_record_name_override,
        handle_unicode_errors=handle_unicode_errors,
        return_named_type=return_named_type,
        return_named_type_override=return_named_type_override,
    )
