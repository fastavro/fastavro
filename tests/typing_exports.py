"""Checked by mypy in run-tests.sh. All three public names are types."""

import fastavro
from fastavro.read import iter_avro, reader


def as_reader(records: fastavro.reader) -> reader:
    legacy: iter_avro = records
    return legacy
