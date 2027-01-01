import hashlib

PRIMITIVES = {
    "boolean",
    "bytes",
    "double",
    "float",
    "int",
    "long",
    "null",
    "string",
}

RESERVED_PROPERTIES = {
    "type",
    "name",
    "namespace",
    "fields",  # Record
    "items",  # Array
    "size",  # Fixed
    "symbols",  # Enum
    "values",  # Map
    "doc",
}

OPTIONAL_FIELD_PROPERTIES = {
    "doc",
    "aliases",
    "default",
}

RESERVED_FIELD_PROPERTIES = {"type", "name"} | OPTIONAL_FIELD_PROPERTIES

RABIN_64 = "CRC-64-AVRO"
JAVA_FINGERPRINT_MAPPING = {"SHA-256": "sha256", "MD5": "md5"}
FINGERPRINT_ALGORITHMS = (
    hashlib.algorithms_guaranteed | JAVA_FINGERPRINT_MAPPING.keys() | {RABIN_64}
)


class UnknownType(ValueError):
    """Raised when a schema uses a type that is not defined

    `name` is the unknown type and `location`, if known, is where in the schema
    it is used. In a location, `[]` stands for the items of an array and `{}`
    for the values of a map, for example `outer.nested[].sub.field`.
    """

    def __init__(self, name, location=""):
        super().__init__(name)
        self.name = name
        self.location = location

    def __str__(self):
        if not self.location:
            return super().__str__()
        # For a schema like {"type": "unknown"}, name is that whole dictionary
        type_name = self.name["type"] if isinstance(self.name, dict) else self.name
        return f"unknown type '{type_name}' used in {self.location}"


class SchemaParseException(Exception):
    pass


_EMPTY_64 = 0xC15D213AA4D7A795


def _make_rabin_table():
    fp_table = []
    for i in range(256):
        fp = i
        for j in range(8):
            mask = -(fp & 1)
            fp = (fp >> 1) ^ (_EMPTY_64 & mask)
        fp_table.append(fp)
    return tuple(fp_table)


_RABIN_TABLE = _make_rabin_table()


def rabin_fingerprint(data):
    result = _EMPTY_64
    for byte in data:
        result = (result >> 8) ^ _RABIN_TABLE[(result ^ byte) & 0xFF]

    # Although not mentioned in the Avro specification, the Java
    # implementation gives fingerprint bytes in little-endian order
    return result.to_bytes(length=8, byteorder="little", signed=False).hex()
