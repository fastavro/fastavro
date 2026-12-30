import array
import numbers
from collections.abc import Mapping, Sequence
from typing import Any, Iterable, List

from .const import (
    INT_MAX_VALUE,
    INT_MIN_VALUE,
    LONG_MAX_VALUE,
    LONG_MIN_VALUE,
    NAMED_TYPES,
)
from ._validate_common import ValidationError, ValidationErrorData
from .schema import extract_record_type, extract_logical_type, schema_name, parse_schema
from .logical_writers import LOGICAL_WRITERS
from ._schema_common import UnknownType
from .types import Schema, NamedSchemas

NoValue = object()


def _validate_null(datum, **kwargs):
    """Checks that the data value is None."""
    return datum is None


def _validate_boolean(datum, **kwargs):
    """Check that the data value is bool instance"""
    return isinstance(datum, bool)


def _validate_string(datum, **kwargs):
    """Check that the data value is string"""
    return isinstance(datum, str)


def _validate_bytes(datum, **kwargs):
    """Check that the data value is python bytes type"""
    return isinstance(datum, (bytes, bytearray))


def _validate_int(datum, **kwargs):
    """
    Check that the data value is a non floating
    point number with size less that Int32.

    Int32 = -2147483648<=datum<=2147483647

    conditional python types: int, numbers.Integral
    """
    return (
        isinstance(datum, (int, numbers.Integral))
        and INT_MIN_VALUE <= datum <= INT_MAX_VALUE
        and not isinstance(datum, bool)
    )


def _validate_long(datum, **kwargs):
    """
    Check that the data value is a non floating
    point number with size less that long64.

    Int64 = -9223372036854775808 <= datum <= 9223372036854775807

    conditional python types: int, numbers.Integral
    """
    return (
        isinstance(datum, (int, numbers.Integral))
        and LONG_MIN_VALUE <= datum <= LONG_MAX_VALUE
        and not isinstance(datum, bool)
    )


def _validate_float(datum, **kwargs):
    """
    Check that the data value is a floating
    point number or double precision.

    conditional python types
    (int, float, numbers.Real)
    """
    return isinstance(datum, (int, float, numbers.Real)) and not isinstance(datum, bool)


def _validate_fixed(datum, schema, **kwargs):
    """
    Check that the data value is fixed width bytes,
    matching the schema['size'] exactly!
    """
    return isinstance(datum, (bytes, bytearray)) and len(datum) == schema["size"]


def _validate_enum(datum, schema, **kwargs):
    """Check that the data value matches one of the enum symbols."""
    return datum in schema["symbols"]


def _collect_errors(errors, datum, schema, named_schemas, field, options):
    """Validate one value, adding its errors to the list instead of raising."""
    if datum is NoValue:
        datum = None
        if options.get("strict"):
            errors.append(ValidationErrorData(datum, schema, field))
            return

    try:
        _validate(
            datum,
            schema=schema,
            named_schemas=named_schemas,
            field=field,
            raise_errors=True,
            options=options,
        )
    except ValidationError as e:
        errors.extend(e.errors)
    except ValueError:
        # As in a union, a value that cannot be checked is not of this type
        errors.append(ValidationErrorData(datum, schema, field))


def _validate_array(datum, schema, named_schemas, parent_ns, raise_errors, options):
    """Check that the data list values all match schema['items']."""
    if (
        raise_errors
        and not options.get("fail_fast", True)
        and isinstance(datum, (Sequence, array.array))
        and not isinstance(datum, str)
    ):
        errors = []
        for d in datum:
            _collect_errors(
                errors, d, schema["items"], named_schemas, parent_ns, options
            )
        if errors:
            raise ValidationError(*errors)
        return True

    return (
        isinstance(datum, (Sequence, array.array))
        and not isinstance(datum, str)
        and all(
            _validate(
                datum=d,
                schema=schema["items"],
                named_schemas=named_schemas,
                field=parent_ns,
                raise_errors=raise_errors,
                options=options,
            )
            for d in datum
        )
    )


def _validate_map(datum, schema, named_schemas, parent_ns, raise_errors, options):
    """
    Check that the data is a Map(k,v)
    matching values to schema['values'] type.
    """
    if (
        raise_errors
        and not options.get("fail_fast", True)
        and isinstance(datum, Mapping)
    ):
        errors = []
        if not all(isinstance(k, str) for k in datum):
            errors.append(ValidationErrorData(datum, schema, parent_ns))
        for v in datum.values():
            _collect_errors(
                errors, v, schema["values"], named_schemas, parent_ns, options
            )
        if errors:
            raise ValidationError(*errors)
        return True

    return (
        isinstance(datum, Mapping)
        and all(isinstance(k, str) for k in datum)
        and all(
            _validate(
                datum=v,
                schema=schema["values"],
                named_schemas=named_schemas,
                field=parent_ns,
                raise_errors=raise_errors,
                options=options,
            )
            for v in datum.values()
        )
    )


def _get_field_value(datum, field):
    if field["name"] in datum:
        return datum[field["name"]]
    for alias in field.get("aliases", []):
        if alias in datum:
            return datum[alias]
    return field.get("default", NoValue)


def _validate_record(datum, schema, named_schemas, parent_ns, raise_errors, options):
    """
    Check that the data is a Mapping type with all schema defined fields
    validated as True.
    """
    _, fullname = schema_name(schema, parent_ns)
    if (
        raise_errors
        and not options.get("fail_fast", True)
        and isinstance(datum, Mapping)
        and not ("-type" in datum and datum["-type"] != fullname)
    ):
        errors = []
        for f in schema["fields"]:
            _collect_errors(
                errors,
                _get_field_value(datum, f),
                f["type"],
                named_schemas,
                f"{fullname}.{f['name']}",
                options,
            )
        if errors:
            raise ValidationError(*errors)
        return True

    return (
        isinstance(datum, Mapping)
        and not ("-type" in datum and datum["-type"] != fullname)
        and all(
            _validate(
                datum=_get_field_value(datum, f),
                schema=f["type"],
                named_schemas=named_schemas,
                field=f"{fullname}.{f['name']}",
                raise_errors=raise_errors,
                options=options,
            )
            for f in schema["fields"]
        )
    )


def _validate_union(datum, schema, named_schemas, parent_ns, raise_errors, options):
    """
    Check that the data is a list type with possible options to
    validate as True.
    """
    if isinstance(datum, tuple) and not options.get("disable_tuple_notation"):
        name, datum = datum
        for candidate in schema:
            extracted_type = extract_record_type(candidate)
            if extracted_type in NAMED_TYPES:
                schema_name = candidate["name"]
            else:
                schema_name = extracted_type
            if schema_name == name:
                return _validate(
                    datum,
                    schema=candidate,
                    named_schemas=named_schemas,
                    field=parent_ns,
                    raise_errors=raise_errors,
                    options=options,
                )
        else:
            return False

    errors = []
    if raise_errors and not options.get("fail_fast", True):
        for s in schema:
            branch_errors = []
            _collect_errors(branch_errors, datum, s, named_schemas, parent_ns, options)
            if not branch_errors:
                return True
            errors.extend(branch_errors)
        if not errors:
            errors.append(ValidationErrorData(datum, schema, parent_ns))
        raise ValidationError(*errors)

    conversion_error = None
    for s in schema:
        try:
            ret = _validate(
                datum,
                schema=s,
                named_schemas=named_schemas,
                field=parent_ns,
                raise_errors=raise_errors,
                options=options,
            )
            if ret:
                # We exit on the first passing type in Unions
                return True
        except ValidationError as e:
            errors.extend(e.errors)
            if conversion_error is None and isinstance(e.__cause__, ValueError):
                conversion_error = e.__cause__
        except ValueError as e:
            if conversion_error is None:
                conversion_error = e
            # A logical type conversion failed (e.g. a plain string checked
            # against an int-date branch), so the datum is not of this type
            errors.append(ValidationErrorData(datum, s, parent_ns))
    if raise_errors:
        if conversion_error is not None:
            raise ValidationError(*errors) from conversion_error
        raise ValidationError(*errors)
    return False


VALIDATORS = {
    "null": _validate_null,
    "boolean": _validate_boolean,
    "string": _validate_string,
    "int": _validate_int,
    "long": _validate_long,
    "float": _validate_float,
    "double": _validate_float,
    "bytes": _validate_bytes,
    "fixed": _validate_fixed,
    "enum": _validate_enum,
    "array": _validate_array,
    "map": _validate_map,
    "union": _validate_union,
    "error_union": _validate_union,
    "record": _validate_record,
    "error": _validate_record,
    "request": _validate_record,
}


def _validate(datum, schema, named_schemas, field, raise_errors, options):
    # This function expects the schema to already be parsed
    record_type = extract_record_type(schema)
    result = None
    conversion_error = None

    if datum is NoValue and options.get("strict"):
        result = False
    else:
        if datum is NoValue:
            datum = None

        logical_type = extract_logical_type(schema)
        if logical_type:
            prepare = LOGICAL_WRITERS.get(logical_type)
            if prepare:
                try:
                    datum = prepare(datum, schema)
                except ValueError as e:
                    # A logical type conversion failure (e.g. a malformed
                    # uuid or date string) means the datum is not valid for
                    # this schema, as in _validate_union. Report it as a
                    # validation failure below instead of letting the bare
                    # ValueError escape validate(), keeping it as the cause.
                    result = False
                    conversion_error = e
                except (ArithmeticError, TypeError):
                    if raise_errors and not options.get("fail_fast", True):
                        raise ValidationError(ValidationErrorData(datum, schema, field))
                    raise

        validator = VALIDATORS.get(record_type)
        if result is False:
            pass
        elif validator:
            result = validator(
                datum,
                schema=schema,
                named_schemas=named_schemas,
                parent_ns=field,
                raise_errors=raise_errors,
                options=options,
            )
        elif record_type in named_schemas:
            result = _validate(
                datum,
                schema=named_schemas[record_type],
                named_schemas=named_schemas,
                field=field,
                raise_errors=raise_errors,
                options=options,
            )
        else:
            raise UnknownType(record_type)

    # Checking a numpy integer gives a numpy bool, so "is False" is not enough
    if raise_errors and not result:
        if conversion_error is not None:
            raise ValidationError(
                ValidationErrorData(datum, schema, field)
            ) from conversion_error
        raise ValidationError(ValidationErrorData(datum, schema, field))

    return result


def validate(
    datum: Any,
    schema: Schema,
    field: str = "",
    raise_errors: bool = True,
    strict: bool = False,
    disable_tuple_notation: bool = False,
    fail_fast: bool = True,
) -> bool:
    """
    Determine if a python datum is an instance of a schema.

    Parameters
    ----------
    datum
        Data being validated
    schema
        Schema
    field
        Record field being validated
    raise_errors
        If true, errors are raised for invalid data. If false, a simple
        True (valid) or False (invalid) result is returned
    strict
        If true, fields without values will raise errors rather than implicitly
        defaulting to None
    disable_tuple_notation
        If set to True, tuples will not be treated as a special case. Therefore,
        using a tuple to indicate the type of a record will not work
    fail_fast
        If true, validation of a record stops at its first invalid value. If
        false, the raised ValidationError lists every invalid record field,
        array item and map value, including values that cannot be converted to
        their logical type. This has no effect if raise_errors is false


    Example::

        from fastavro.validation import validate
        schema = {...}
        record = {...}
        validate(record, schema)
    """
    named_schemas: NamedSchemas = {}
    parsed_schema = parse_schema(schema, named_schemas)
    options = {
        "strict": strict,
        "disable_tuple_notation": disable_tuple_notation,
        "fail_fast": fail_fast,
    }
    if raise_errors and not fail_fast:
        errors: List[ValidationErrorData] = []
        _collect_errors(errors, datum, parsed_schema, named_schemas, field, options)
        if errors:
            raise ValidationError(*errors)
        return True

    return _validate(
        datum,
        parsed_schema,
        named_schemas,
        field,
        raise_errors,
        options=options,
    )


def validate_many(
    records: Iterable[Any],
    schema: Schema,
    raise_errors: bool = True,
    strict: bool = False,
    disable_tuple_notation: bool = False,
    fail_fast: bool = True,
) -> bool:
    """
    Validate a list of data!

    Parameters
    ----------
    records
        List of records to validate
    schema
        Schema
    raise_errors
        If true, errors are raised for invalid data. If false, a simple
        True (valid) or False (invalid) result is returned
    strict
        If true, fields without values will raise errors rather than implicitly
        defaulting to None
    disable_tuple_notation
        If set to True, tuples will not be treated as a special case. Therefore,
        using a tuple to indicate the type of a record will not work
    fail_fast
        If true, validation of a record stops at its first invalid value. If
        false, the raised ValidationError lists every invalid record field,
        array item and map value, including values that cannot be converted to
        their logical type. This has no effect if raise_errors is false


    Example::

        from fastavro.validation import validate_many
        schema = {...}
        records = [{...}, {...}, ...]
        validate_many(records, schema)
    """
    named_schemas: NamedSchemas = {}
    parsed_schema = parse_schema(schema, named_schemas)
    options = {
        "strict": strict,
        "disable_tuple_notation": disable_tuple_notation,
        "fail_fast": fail_fast,
    }
    errors: List[ValidationErrorData] = []
    results = []
    for record in records:
        if raise_errors and not fail_fast:
            _collect_errors(errors, record, parsed_schema, named_schemas, "", options)
            continue
        try:
            results.append(
                _validate(
                    record,
                    parsed_schema,
                    named_schemas,
                    field="",
                    raise_errors=raise_errors,
                    options=options,
                )
            )
        except ValidationError as e:
            errors.extend(e.errors)
    if raise_errors and errors:
        raise ValidationError(*errors)
    return all(results)
