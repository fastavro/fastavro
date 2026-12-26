from ._schema_common import PRIMITIVES
from .const import NAMED_TYPES
from .schema import schema_name


def _schema_for_header(schema, named_schemas):
    """Emit each reachable named type at its first use in the container schema."""
    roots = schema if isinstance(schema, list) else (schema,)
    if not any(
        isinstance(root, dict)
        and ("__fastavro_parsed" in root or "__named_schemas" in root)
        for root in roots
    ):
        return schema

    defined = set()

    def without_hints(node):
        return {
            key: value
            for key, value in node.items()
            if key not in ("__fastavro_parsed", "__named_schemas")
        }

    def resolve(node, namespace, parsed):
        if isinstance(node, list):
            return [resolve(branch, namespace, parsed) for branch in node]
        if isinstance(node, str):
            if node in PRIMITIVES:
                return node
            name = f"{namespace}.{node}" if namespace and "." not in node else node
            if name in defined:
                return node
            definition = without_hints(named_schemas[name])
            parsed_definition = (
                definition["name"] == name and "namespace" not in definition
            )
            definition["name"] = name
            return resolve(definition, namespace, parsed_definition)

        result = node.copy()
        kind = node["type"]
        if kind in NAMED_TYPES:
            # Parsed names are full names, even when their namespace is empty.
            child_namespace, name = schema_name(node, "" if parsed else namespace)
            if name in defined:
                return name
            if namespace and not child_namespace:
                result["namespace"] = ""
            namespace = child_namespace
            # Declare the name before visiting fields, which may refer back to it.
            defined.add(name)
        if kind in ("record", "error") and "fields" in node:
            result["fields"] = [
                {**field, "type": resolve(field["type"], namespace, parsed)}
                for field in node["fields"]
            ]
        elif kind == "array":
            result["items"] = resolve(node["items"], namespace, parsed)
        elif kind == "map":
            result["values"] = resolve(node["values"], namespace, parsed)
        return result

    def resolve_root(root):
        parsed = isinstance(root, dict) and "__named_schemas" in root
        if isinstance(root, dict):
            root = without_hints(root)
        return resolve(root, "", parsed) if named_schemas else root

    if isinstance(schema, list):
        return [resolve_root(root) for root in schema]
    return resolve_root(schema)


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


# Logical types that can store a datetime.datetime without losing the time of day
DATETIME_LOGICAL_TYPES = frozenset(
    (
        "long-timestamp-millis",
        "long-timestamp-micros",
        "long-local-timestamp-millis",
        "long-local-timestamp-micros",
    )
)
