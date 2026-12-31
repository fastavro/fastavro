from io import BytesIO

import pytest

from fastavro import block_reader, reader
from fastavro._write_py import Writer as PythonWriter
from fastavro.validation import ValidationError
from fastavro.write import Writer


@pytest.mark.parametrize(
    "writer_class", [Writer, PythonWriter], ids=["default", "python"]
)
@pytest.mark.parametrize("codec", ["null", "deflate"])
@pytest.mark.parametrize("sync_interval", [1, 16000], ids=["every_record", "one_block"])
@pytest.mark.parametrize("validator", [False, True])
@pytest.mark.parametrize("append", [False, True])
def test_failed_record_preserves_valid_records(
    writer_class, codec, sync_interval, validator, append
):
    schema = {
        "type": "record",
        "name": "Sample",
        "fields": [
            {"name": "label", "type": "string"},
            {"name": "count", "type": "int"},
        ],
    }
    valid_records = [{"label": "before", "count": 1}, {"label": "after", "count": 2}]
    output = BytesIO()
    if append:
        existing = writer_class(output, schema, codec=codec)
        existing.write(valid_records[0])
        existing.flush()

    writer = writer_class(
        output, schema, codec=codec, sync_interval=sync_interval, validator=validator
    )
    if not append:
        writer.write(valid_records[0])

    expected_error = ValidationError if validator else TypeError
    with pytest.raises(expected_error):
        writer.write({"label": "partially encoded", "count": None})
    writer.write(valid_records[1])
    with pytest.raises(expected_error):
        writer.write({"label": "failed final record", "count": None})
    writer.flush()
    writer.flush()

    output.seek(0)
    assert list(reader(output)) == valid_records
    output.seek(0)
    assert sum(block.num_records for block in block_reader(output)) == len(
        valid_records
    )


@pytest.mark.parametrize(
    "writer_class", [Writer, PythonWriter], ids=["default", "python"]
)
def test_interrupted_record_preserves_valid_records(writer_class):
    interrupt = KeyboardInterrupt()

    class InterruptingFloat:
        def __float__(self):
            raise interrupt

    schema = {
        "type": "record",
        "name": "Sample",
        "fields": [
            {"name": "count", "type": "int"},
            {"name": "value", "type": "double"},
        ],
    }
    records = [{"count": 1, "value": 2.0}, {"count": 3, "value": 4.0}]
    output = BytesIO()
    writer = writer_class(output, schema)

    writer.write(records[0])
    with pytest.raises(KeyboardInterrupt) as exc_info:
        writer.write({"count": 7, "value": InterruptingFloat()})
    assert exc_info.value is interrupt
    writer.write(records[1])
    writer.flush()

    output.seek(0)
    assert list(reader(output)) == records
