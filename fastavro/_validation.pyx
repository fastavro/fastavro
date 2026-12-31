# cython: language_level=3
# cython: freethreading_compatible=True

import array
import numbers
from collections.abc import Mapping, Sequence

from . import const
from ._schema import (
    extract_record_type, extract_logical_type, schema_name, parse_schema
)
from ._logical_writers import LOGICAL_WRITERS
from ._schema_common import UnknownType
from ._validate_common import ValidationError, ValidationErrorData

ctypedef int int32
ctypedef unsigned int uint32
ctypedef unsigned long long ulong64
ctypedef long long long64

cdef int32 INT_MIN_VALUE = const.INT_MIN_VALUE
cdef int32 INT_MAX_VALUE = const.INT_MAX_VALUE
cdef long64 LONG_MIN_VALUE = const.LONG_MIN_VALUE
cdef long64 LONG_MAX_VALUE = const.LONG_MAX_VALUE

NoValue = object()


cdef inline bint validate_null(datum):
    return datum is None


cdef inline bint validate_boolean(datum):
    return isinstance(datum, bool)


cdef inline bint validate_string(datum):
    return isinstance(datum, str)


cdef inline bint validate_bytes(datum):
    return isinstance(datum, (bytes, bytearray))


cdef inline bint validate_int(datum):
    return (
        isinstance(datum, (int, numbers.Integral))
        and INT_MIN_VALUE <= datum <= INT_MAX_VALUE
        and not isinstance(datum, bool)
    )


cdef inline bint validate_long(datum):
    return (
        isinstance(datum, (int, numbers.Integral))
        and LONG_MIN_VALUE <= datum <= LONG_MAX_VALUE
        and not isinstance(datum, bool)
    )


cdef inline bint validate_float(datum):
    return (
        isinstance(datum, (int, float, numbers.Real))
        and not isinstance(datum, bool)
    )


cdef inline bint validate_fixed(datum, dict schema):
    return (
        (isinstance(datum, bytes) or isinstance(datum, bytearray))
        and len(datum) == schema["size"]
    )


cdef inline bint validate_enum(datum, dict schema):
    return datum in schema["symbols"]


cdef collect_errors(
    list errors,
    object datum,
    object schema,
    dict named_schemas,
    str field,
    dict options,
):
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


cdef inline bint validate_array(
    datum,
    dict schema,
    dict named_schemas,
    str parent_ns,
    bint raise_errors,
    dict options,
) except -1:
    if not isinstance(datum, (Sequence, array.array)) or isinstance(datum, str):
        return False

    cdef list errors
    if raise_errors and not options.get("fail_fast", True):
        errors = []
        for d in datum:
            collect_errors(
                errors, d, schema["items"], named_schemas, parent_ns, options
            )
        if errors:
            raise ValidationError(*errors)
        return True

    for d in datum:
        if not _validate(
            datum=d,
            schema=schema["items"],
            named_schemas=named_schemas,
            field=parent_ns,
            raise_errors=raise_errors,
            options=options,
        ):
            return False
    return True


cdef inline bint validate_map(
    object datum,
    dict schema,
    dict named_schemas,
    str parent_ns,
    bint raise_errors,
    dict options,
) except -1:
    # initial checks for map type
    if not isinstance(datum, Mapping):
        return False

    cdef list errors
    if raise_errors and not options.get("fail_fast", True):
        errors = []
        for k in datum:
            if not isinstance(k, str):
                errors.append(ValidationErrorData(datum, schema, parent_ns))
                break
        for v in datum.values():
            collect_errors(
                errors, v, schema["values"], named_schemas, parent_ns, options
            )
        if errors:
            raise ValidationError(*errors)
        return True

    for k in datum:
        if not isinstance(k, str):
            return False

    for v in datum.values():
        if not _validate(
            datum=v,
            schema=schema["values"],
            named_schemas=named_schemas,
            field=parent_ns,
            raise_errors=raise_errors,
            options=options,
        ):
            return False
    return True


cdef inline object _get_field_value(object datum, dict f):
    if f["name"] in datum:
        return datum[f["name"]]
    for alias in f.get("aliases", []):
        if alias in datum:
            return datum[alias]
    return f.get("default", NoValue)


cdef inline bint validate_record(
    object datum,
    dict schema,
    dict named_schemas,
    str parent_ns,
    bint raise_errors,
    dict options,
) except -1:
    if not isinstance(datum, Mapping):
        return False
    _, fullname = schema_name(schema, parent_ns)
    if "-type" in datum and datum["-type"] != fullname:
        return False

    cdef list errors
    if raise_errors and not options.get("fail_fast", True):
        errors = []
        for f in schema["fields"]:
            collect_errors(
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

    for f in schema["fields"]:
        datum_value = _get_field_value(datum, f)
        if datum_value is NoValue and options.get("strict"):
            return False
        elif datum_value is NoValue:
            datum_value = None

        if not _validate(
            datum=datum_value,
            schema=f["type"],
            named_schemas=named_schemas,
            field=f"{fullname}.{f['name']}",
            raise_errors=raise_errors,
            options=options,
        ):
            return False
    return True


cdef inline bint validate_union(
    object datum,
    list schema,
    dict named_schemas,
    str parent_ns,
    bint raise_errors,
    dict options,
) except -1:
    if isinstance(datum, tuple) and not options.get("disable_tuple_notation"):
        (name, datum) = datum
        for candidate in schema:
            extracted_type = extract_record_type(candidate)
            if extracted_type in const.NAMED_TYPES:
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

    cdef list errors = []
    cdef list branch_errors
    if raise_errors and not options.get("fail_fast", True):
        for s in schema:
            branch_errors = []
            collect_errors(branch_errors, datum, s, named_schemas, parent_ns, options)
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


cpdef _validate(
    object datum,
    object schema,
    dict named_schemas,
    str field,
    bint raise_errors,
    dict options,
):
    record_type = extract_record_type(schema)
    result = None
    conversion_error = None

    logical_type = extract_logical_type(schema)
    if logical_type:
        prepare = LOGICAL_WRITERS.get(logical_type)
        if prepare:
            try:
                datum = prepare(datum, schema)
            except ValueError as e:
                # A logical type conversion failure (e.g. a malformed
                # uuid or date string) means the datum is not valid for
                # this schema, as in validate_union. Report it as a
                # validation failure below instead of letting the bare
                # ValueError escape validate(), keeping it as the cause.
                result = False
                conversion_error = e
            except (ArithmeticError, TypeError):
                if raise_errors and not options.get("fail_fast", True):
                    raise ValidationError(ValidationErrorData(datum, schema, field))
                raise

    # explicit, so that cython is faster, but only for Base Validators
    if result is False:
        pass
    elif record_type == "null":
        result = validate_null(datum)
    elif record_type == "boolean":
        result = validate_boolean(datum)
    elif record_type == "string":
        result = validate_string(datum)
    elif record_type == "int":
        result = validate_int(datum)
    elif record_type == "long":
        result = validate_long(datum)
    elif record_type in ("float", "double"):
        result = validate_float(datum)
    elif record_type == "bytes":
        result = validate_bytes(datum)
    elif record_type == "fixed":
        result = validate_fixed(datum, schema=schema)
    elif record_type == "enum":
        result = validate_enum(datum, schema=schema)
    elif record_type == "array":
        result = validate_array(
            datum,
            schema=schema,
            named_schemas=named_schemas,
            parent_ns=field,
            raise_errors=raise_errors,
            options=options,
        )
    elif record_type == "map":
        result = validate_map(
            datum,
            schema=schema,
            named_schemas=named_schemas,
            parent_ns=field,
            raise_errors=raise_errors,
            options=options,
        )
    elif record_type in ("union", "error_union"):
        result = validate_union(
            datum,
            schema=schema,
            named_schemas=named_schemas,
            parent_ns=field,
            raise_errors=raise_errors,
            options=options,
        )
    elif record_type in ("record", "error", "request"):
        result = validate_record(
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

    if raise_errors and result is False:
        if conversion_error is not None:
            raise ValidationError(
                ValidationErrorData(datum, schema, field)
            ) from conversion_error
        raise ValidationError(ValidationErrorData(datum, schema, field))

    return bool(result)


cpdef validate(
    object datum,
    object schema,
    str field="",
    bint raise_errors=True,
    bint strict=False,
    bint disable_tuple_notation=False,
    bint fail_fast=True,
):
    named_schemas = {}
    parsed_schema = parse_schema(schema, named_schemas)
    options = {
        "strict": strict,
        "disable_tuple_notation": disable_tuple_notation,
        "fail_fast": fail_fast,
    }
    cdef list errors
    if raise_errors and not fail_fast:
        errors = []
        collect_errors(errors, datum, parsed_schema, named_schemas, field, options)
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


cpdef validate_many(
    object records,
    object schema,
    bint raise_errors=True,
    bint strict=False,
    bint disable_tuple_notation=False,
    bint fail_fast=True,
):
    cdef bint result
    cdef list errors = []
    cdef list results = []
    named_schemas = {}
    parsed_schema = parse_schema(schema, named_schemas)
    options = {
        "strict": strict,
        "disable_tuple_notation": disable_tuple_notation,
        "fail_fast": fail_fast,
    }
    for record in records:
        if raise_errors and not fail_fast:
            collect_errors(errors, record, parsed_schema, named_schemas, "", options)
            continue
        try:
            result = _validate(
                record,
                parsed_schema,
                named_schemas,
                field="",
                raise_errors=raise_errors,
                options=options,
            )
            results.append(result)
        except ValidationError as e:
            errors.extend(e.errors)
    if raise_errors and errors:
        raise ValidationError(*errors)
    return all(results)
