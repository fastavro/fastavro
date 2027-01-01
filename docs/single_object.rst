fastavro.single_object
======================

Single object encoding stores one binary record with a marker and the
CRC-64-AVRO fingerprint of its writer schema. The reader uses that fingerprint
to look up the writer schema and can use a reader schema to resolve changes.

Both functions require ``fo`` to be a blocking, buffered binary stream, such as a file
opened in ``"rb"`` or ``"wb"`` mode or a ``BytesIO`` instance.

The writer schema must define each named type before it is referenced, or the
writer raises :class:`~fastavro.schema.UnknownType` before writing. Compute
each key in ``writer_schemas`` from the corresponding self-contained writer schema.

This example reads records written with two versions of a schema. The reader
schema supplies a default for the field added in the second version.

::

    from io import BytesIO

    from fastavro import single_object_reader, single_object_writer
    from fastavro.schema import fingerprint, to_parsing_canonical_form

    v1 = {
        "type": "record",
        "name": "Reading",
        "fields": [{"name": "value", "type": "long"}],
    }
    v2 = {
        **v1,
        "fields": v1["fields"] + [
            {"name": "unit", "type": "string", "default": "C"},
        ],
    }
    writer_schemas = {
        fingerprint(to_parsing_canonical_form(schema), "CRC-64-AVRO"): schema
        for schema in (v1, v2)
    }

    stream = BytesIO()
    single_object_writer(stream, v1, {"value": 20})
    single_object_writer(stream, v2, {"value": 68, "unit": "F"})
    stream.seek(0)
    assert single_object_reader(stream, writer_schemas, v2) == {"value": 20, "unit": "C"}
    assert single_object_reader(stream, writer_schemas, v2) == {"value": 68, "unit": "F"}

.. autofunction:: fastavro.single_object.single_object_writer

.. autofunction:: fastavro.single_object.single_object_reader
