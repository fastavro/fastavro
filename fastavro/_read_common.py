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


def missing_codec_lib(codec, *libraries):
    def missing(fo):
        raise ValueError(
            f"{codec} codec is supported but you need to install one of the "
            + f"following libraries: {libraries}"
        )

    return missing
