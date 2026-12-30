fastavro.read
=============

.. autoclass:: fastavro._read_py.reader

.. autoclass:: fastavro._read_py.block_reader

.. autoclass:: fastavro._read_py.Block

.. autofunction:: fastavro._read_py.schemaless_reader

.. autofunction:: fastavro._read_py.is_avro

Limit on array items that take no bytes
---------------------------------------

An array states how many items follow. Some items take no bytes in the binary
data: ``null``, and records that have no fields or only such fields. A few bytes
could therefore ask for a list that fills the memory, so by default fastavro reads
at most 10,000,000 such items for each datum and raises a ``ValueError`` for more.
Other arrays are not limited.

Set the environment variable ``FASTAVRO_MAX_ZERO_BYTE_ITEMS`` to change the limit::

    FASTAVRO_MAX_ZERO_BYTE_ITEMS=50000000 python read_my_data.py

The variable is read once, when fastavro is imported.
