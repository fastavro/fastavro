from .const import AVRO_TYPES
from .schema import extract_record_type


def _is_appendable(file_like):
    if file_like.seekable() and file_like.tell() != 0:
        if "<stdout>" == getattr(file_like, "name", ""):
            # In OSX, sys.stdout is seekable and has a non-zero tell() but
            # we wouldn't want to append to a stdout. In the python REPL,
            # sys.stdout is named `<stdout>`
            return False
        if file_like.readable():
            return True
        else:
            raise ValueError(
                "When appending to an avro file you must use the "
                + "'a+' mode, not just 'a'"
            )
    else:
        return False


def _default_value(schema, default, named_schemas):
    """Convert a field's JSON default value into the corresponding Python value."""
    record_type = extract_record_type(schema)

    if record_type in ("bytes", "fixed"):
        if isinstance(default, str):
            return default.encode("iso-8859-1")
        return default
    elif record_type in ("float", "double"):
        # Handle float values like "NaN"
        if default is not None:
            return float(default)
        return default
    elif record_type == "array" and isinstance(default, list):
        return [
            _default_value(schema["items"], item, named_schemas) for item in default
        ]
    elif record_type == "map" and isinstance(default, dict):
        return {
            key: _default_value(schema["values"], value, named_schemas)
            for key, value in default.items()
        }
    elif record_type == "union" and isinstance(schema, list) and schema:
        # The default value of a union corresponds to its first schema
        return _default_value(schema[0], default, named_schemas)
    elif record_type in ("record", "error") and isinstance(default, dict):
        result = {}
        for field in schema["fields"]:
            if field["name"] in default:
                result[field["name"]] = _default_value(
                    field["type"], default[field["name"]], named_schemas
                )
            elif "default" in field:
                result[field["name"]] = _default_value(
                    field["type"], field["default"], named_schemas
                )
        return result
    elif record_type not in AVRO_TYPES and record_type in named_schemas:
        return _default_value(named_schemas[record_type], default, named_schemas)
    else:
        return default
