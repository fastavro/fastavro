from .symbols import (
    Root,
    Terminal,
    Boolean,
    Sequence,
    Repeater,
    Action,
    RecordStart,
    RecordEnd,
    FieldStart,
    FieldEnd,
    Int,
    Null,
    String,
    Alternative,
    Union,
    Long,
    Float,
    Double,
    Bytes,
    MapEnd,
    MapStart,
    MapKeyMarker,
    Enum,
    EnumLabels,
    Fixed,
    ArrayStart,
    ArrayEnd,
    ItemEnd,
    NO_DEFAULT,
)
from .._read_common import union_default_branch
from ..schema import extract_record_type


def _get_label(schema):
    """The name of a union branch in JSON"""
    if isinstance(schema, dict):
        return schema.get("name", schema.get("type"))
    return schema


class Parser:
    def __init__(self, schema, named_schemas, action_function):
        self.schema = schema
        self._record_fields = {}
        self.named_schemas = named_schemas
        self.action_function = action_function
        self.stack = self.parse()

    def parse(self):
        symbol = self._parse(self.schema)
        root = Root([symbol])
        root.production.insert(0, root)
        return [root, symbol]

    def _process_record(self, schema, default):
        name = schema["name"]
        if name not in self._record_fields:
            # Register the fields before parsing them so recursive references
            # can reuse the same sequence when the parser expands it.
            fields = self._record_fields[name] = Sequence()
            for field in schema["fields"]:
                default_value = field.get("default", NO_DEFAULT)
                if default_value is not NO_DEFAULT:
                    default_value = self._encode_default(field["type"], default_value)
                fields.production.append(FieldStart(field["name"]))
                fields.production.append(self._parse(field["type"], default_value))
                fields.production.append(FieldEnd())
            fields.production.reverse()

        # Each use of the record has its own default.
        return Sequence(
            RecordEnd(), self._record_fields[name], RecordStart(default=default)
        )

    def _encode_default(self, schema, default):
        """Encode a default from the schema like JSON data, which also names the
        branch of a union, e.g. ``{"string": "a"}`` instead of ``"a"``."""
        record_type = extract_record_type(schema)

        if record_type == "union":
            if default is None:
                return None
            branch = union_default_branch(schema, default, self.named_schemas)
            return {_get_label(branch): self._encode_default(branch, default)}
        elif record_type == "array" and isinstance(default, list):
            return [self._encode_default(schema["items"], item) for item in default]
        elif record_type == "map" and isinstance(default, dict):
            return {
                key: self._encode_default(schema["values"], value)
                for key, value in default.items()
            }
        elif record_type == "record" and isinstance(default, dict):
            # Fields that are missing here have their own default
            types = {field["name"]: field["type"] for field in schema["fields"]}
            return {
                key: self._encode_default(types[key], value) if key in types else value
                for key, value in default.items()
            }
        elif record_type in ("float", "double"):
            # A whole number in JSON is an int, and "NaN" a string
            return float(default)
        elif record_type in self.named_schemas:
            return self._encode_default(self.named_schemas[record_type], default)
        else:
            return default

    def _parse(self, schema, default=NO_DEFAULT):
        record_type = extract_record_type(schema)

        if record_type == "record":
            return self._process_record(schema, default)

        elif record_type == "union":
            symbols = []
            labels = []
            for candidate_schema in schema:
                symbols.append(self._parse(candidate_schema))
                labels.append(_get_label(candidate_schema))

            return Sequence(Alternative(symbols, labels, default=default), Union())

        elif record_type == "map":
            repeat = Repeater(
                MapEnd(),
                # ItemEnd(),  # TODO: Maybe need this?
                self._parse(schema["values"]),
                MapKeyMarker(),
                String(),
            )
            return Sequence(repeat, MapStart(default=default))

        elif record_type == "array":
            repeat = Repeater(
                ArrayEnd(),
                ItemEnd(),
                self._parse(schema["items"]),
            )
            return Sequence(repeat, ArrayStart(default=default))

        elif record_type == "enum":
            return Sequence(EnumLabels(schema["symbols"]), Enum(default=default))

        elif record_type == "null":
            return Null()
        elif record_type == "boolean":
            return Boolean(default=default)
        elif record_type == "string":
            return String(default=default)
        elif record_type == "bytes":
            return Bytes(default=default)
        elif record_type == "int":
            return Int(default=default)
        elif record_type == "long":
            return Long(default=default)
        elif record_type == "float":
            return Float(default=default)
        elif record_type == "double":
            return Double(default=default)
        elif record_type == "fixed":
            return Fixed(default=default)
        elif record_type in self.named_schemas:
            return self._parse(self.named_schemas[record_type], default=default)
        else:
            raise Exception(f"Unhandled type: {record_type}")

    def advance(self, symbol):
        while True:
            top = self.stack.pop()

            if top == symbol:
                return top
            elif isinstance(top, Action):
                self.action_function(top)
            elif isinstance(top, Terminal):
                raise Exception(f"Internal Parser Exception: {top}")
            elif isinstance(top, Repeater) and top.end == symbol:
                return symbol
            else:
                self.stack.extend(top.production)

    def drain_actions(self):
        while True:
            top = self.stack.pop()

            if isinstance(top, Root):
                self.push_symbol(top)
                break
            elif isinstance(top, Action):
                self.action_function(top)
            elif not isinstance(top, Terminal):
                self.stack.extend(top.production)
            else:
                raise Exception(f"Internal Parser Exception: {top}")

    def pop_symbol(self):
        return self.stack.pop()

    def push_symbol(self, symbol):
        self.stack.append(symbol)

    def flush(self):
        while len(self.stack) > 0:
            top = self.stack.pop()

            if isinstance(top, Action) or isinstance(top, Root):
                self.action_function(top)
            else:
                raise Exception(f"Internal Parser Exception: {top}")
