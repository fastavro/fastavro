import datetime
import json
from collections import UserDict
from decimal import Decimal

import numpy as np
import pytest

from fastavro import _validation_py
from fastavro.validation import ValidationError, ValidationErrorData, validate
from fastavro.validation import validate_many

# The compiled module is only there when the Cython extensions are built
implementations = [(validate, validate_many)]
if validate is not _validation_py.validate:
    implementations.append((_validation_py.validate, _validation_py.validate_many))

both_implementations = pytest.mark.parametrize(
    "validate,validate_many", implementations
)

schema = {
    "type": "record",
    "name": "Person",
    "fields": [
        {"name": "age", "type": "int"},
        {"name": "name", "type": "string"},
        {"name": "scores", "type": {"type": "array", "items": "int"}},
        {"name": "labels", "type": {"type": "map", "values": "string"}},
        {
            "name": "address",
            "type": {
                "type": "record",
                "name": "Address",
                "fields": [
                    {"name": "street", "type": "string"},
                    {"name": "number", "type": "int"},
                ],
            },
        },
    ],
}

valid = {
    "age": 1,
    "name": "a",
    "scores": [1, 2],
    "labels": {"x": "y"},
    "address": {"street": "s", "number": 1},
}

invalid = {
    "age": "old",
    "name": 5,
    "scores": [1, "two", 3, "four"],
    "labels": {"a": 1, "b": "ok", "c": 2},
    "address": {"street": 7, "number": "eight"},
}

invalid_errors = (
    ValidationErrorData("old", "int", "Person.age"),
    ValidationErrorData(5, "string", "Person.name"),
    ValidationErrorData("two", "int", "Person.scores"),
    ValidationErrorData("four", "int", "Person.scores"),
    ValidationErrorData(1, "string", "Person.labels"),
    ValidationErrorData(2, "string", "Person.labels"),
    ValidationErrorData(7, "string", "Person.address.Address.street"),
    ValidationErrorData("eight", "int", "Person.address.Address.number"),
)


@both_implementations
def test_all_errors_are_reported(validate, validate_many):
    """https://github.com/fastavro/fastavro/issues/350"""
    with pytest.raises(ValidationError) as exc:
        validate(invalid, schema, fail_fast=False)

    assert exc.value.errors == invalid_errors
    assert json.loads(str(exc.value)) == [str(error) for error in invalid_errors]


@both_implementations
def test_default_stops_at_the_first_error(validate, validate_many):
    with pytest.raises(ValidationError) as exc:
        validate(invalid, schema)

    assert exc.value.errors == invalid_errors[:1]


@both_implementations
def test_valid_data_and_raise_errors_false(validate, validate_many):
    assert validate(valid, schema, fail_fast=False) is True
    assert validate_many([valid, valid], schema, fail_fast=False) is True
    assert validate(invalid, schema, raise_errors=False, fail_fast=False) is False
    assert (
        validate_many([valid, invalid], schema, raise_errors=False, fail_fast=False)
        is False
    )


@both_implementations
def test_validate_many_reports_all_errors_of_every_record(validate, validate_many):
    other = dict(valid, age=None, name=None)

    with pytest.raises(ValidationError) as exc:
        validate_many(iter([invalid, valid, other]), schema, fail_fast=False)

    assert exc.value.errors == invalid_errors + (
        ValidationErrorData(None, "int", "Person.age"),
        ValidationErrorData(None, "string", "Person.name"),
    )


@both_implementations
@pytest.mark.parametrize("strict", [True, False])
def test_every_missing_field_is_reported(validate, validate_many, strict):
    optional = {
        "type": "record",
        "name": "Optional",
        "fields": [
            {"name": "a", "type": "int"},
            {"name": "b", "type": ["null", "int"]},
            {"name": "c", "type": "int", "default": 3},
            {"name": "d", "type": "string"},
        ],
    }

    with pytest.raises(ValidationError) as exc:
        validate({}, optional, strict=strict, fail_fast=False)

    # Only strict requires a value for the nullable field
    missing = [ValidationErrorData(None, ["null", "int"], "Optional.b")]
    assert exc.value.errors == (
        ValidationErrorData(None, "int", "Optional.a"),
        *(missing if strict else []),
        ValidationErrorData(None, "string", "Optional.d"),
    )


@both_implementations
def test_wrong_container_type_is_one_error(validate, validate_many):
    data = dict(valid, scores="12", labels={1: "x"}, address=[])

    with pytest.raises(ValidationError) as exc:
        validate(data, schema, fail_fast=False)

    assert [(e.datum, e.field) for e in exc.value.errors] == [
        ("12", "Person.scores"),
        ({1: "x"}, "Person.labels"),
        ([], "Person.address"),
    ]


@both_implementations
def test_union_reports_the_errors_of_each_branch(validate, validate_many):
    union = ["null", {"type": "array", "items": "int"}]

    assert validate([1, 2], union, fail_fast=False) is True
    with pytest.raises(ValidationError) as exc:
        validate([1, "a", "b"], union, "f", fail_fast=False)

    assert exc.value.errors == (
        ValidationErrorData([1, "a", "b"], "null", "f"),
        ValidationErrorData("a", "int", "f"),
        ValidationErrorData("b", "int", "f"),
    )


@both_implementations
def test_failed_logical_type_conversion_does_not_hide_other_errors(
    validate, validate_many
):
    date = {"type": "int", "logicalType": "date"}
    dated = {
        "type": "record",
        "name": "Dated",
        "fields": [
            {"name": "day", "type": date},
            {"name": "count", "type": "int"},
        ],
    }
    expected = (
        ValidationErrorData("not a date", date, "Dated.day"),
        ValidationErrorData("x", "int", "Dated.count"),
    )

    assert validate(
        {"day": datetime.date(2026, 1, 1), "count": 1}, dated, fail_fast=False
    )
    with pytest.raises(ValidationError) as exc:
        validate({"day": "not a date", "count": "x"}, dated, fail_fast=False)
    assert exc.value.errors == expected

    # The same holds when the value is not inside a record
    with pytest.raises(ValidationError) as exc:
        validate_many(["not a date", "also not"], date, fail_fast=False)
    assert [e.datum for e in exc.value.errors] == ["not a date", "also not"]


@both_implementations
@pytest.mark.parametrize("nullable", [True, False])
@pytest.mark.parametrize("value", [Decimal("NaN"), Decimal("Infinity"), Decimal(12345)])
def test_unusable_decimal_does_not_hide_other_errors(
    validate, validate_many, value, nullable
):
    decimal = {"type": "bytes", "logicalType": "decimal", "precision": 3, "scale": 0}
    priced = {
        "type": "record",
        "name": "Priced",
        "fields": [
            {"name": "a", "type": "int"},
            {"name": "price", "type": ["null", decimal] if nullable else decimal},
            {"name": "b", "type": "int"},
        ],
    }

    with pytest.raises(ValidationError) as exc:
        validate({"a": "x", "price": value, "b": "y"}, priced, fail_fast=False)

    branches = ["null", decimal] if nullable else [decimal]
    assert [(e.field, e.schema) for e in exc.value.errors] == [
        ("Priced.a", "int"),
        *(("Priced.price", branch) for branch in branches),
        ("Priced.b", "int"),
    ]


@both_implementations
def test_later_union_branch_can_accept_a_failed_conversion(validate, validate_many):
    date = {"type": "int", "logicalType": "date"}
    decimal = {"type": "bytes", "logicalType": "decimal", "precision": 3, "scale": 0}

    assert validate("text", [date, "string"], fail_fast=False) is True
    # A non-finite decimal raises a TypeError when it is converted
    nan = Decimal("NaN")
    with pytest.raises(ValidationError) as exc:
        validate(nan, ["null", decimal, "string"], "f", fail_fast=False)
    assert [e.schema for e in exc.value.errors] == ["null", decimal, "string"]


@both_implementations
def test_map_with_a_wrong_key_still_reports_its_values(validate, validate_many):
    data = {1: 0, "a": "bad", "b": "also bad"}
    int_map = {"type": "map", "values": "int"}

    with pytest.raises(ValidationError) as exc:
        validate(data, int_map, "f", fail_fast=False)

    assert exc.value.errors == (
        ValidationErrorData(data, int_map, "f"),
        ValidationErrorData("bad", "int", "f"),
        ValidationErrorData("also bad", "int", "f"),
    )


@both_implementations
def test_empty_union_is_still_invalid(validate, validate_many):
    record = {"type": "record", "name": "R", "fields": [{"name": "a", "type": []}]}

    with pytest.raises(ValidationError) as exc:
        validate({"a": 5}, record, fail_fast=False)

    assert exc.value.errors == (ValidationErrorData(5, [], "R.a"),)


@both_implementations
def test_errors_raised_by_the_data_are_not_hidden(validate, validate_many):
    class Broken(UserDict):
        def __getitem__(self, key):
            raise TypeError("broken lookup")

    with pytest.raises(TypeError, match="broken lookup"):
        validate(Broken(valid), schema, fail_fast=False)


@both_implementations
@pytest.mark.parametrize("value", [(), ("int",), ("int", 1, 2), ("string", "x")])
def test_wrong_tuple_notation_does_not_hide_other_errors(
    validate, validate_many, value
):
    tagged = {
        "type": "record",
        "name": "Tagged",
        "fields": [
            {"name": "u", "type": ["null", "int"]},
            {"name": "b", "type": "int"},
        ],
    }

    assert validate({"u": ("int", 1), "b": 1}, tagged, fail_fast=False) is True
    with pytest.raises(ValidationError) as exc:
        validate({"u": value, "b": "bad"}, tagged, fail_fast=False)

    assert exc.value.errors == (
        ValidationErrorData(value, ["null", "int"], "Tagged.u"),
        ValidationErrorData("bad", "int", "Tagged.b"),
    )


@both_implementations
def test_value_that_cannot_be_checked_does_not_hide_other_errors(
    validate, validate_many
):
    enum = {"type": "enum", "name": "Status", "symbols": ["X", "Y"]}
    record = {
        "type": "record",
        "name": "R",
        "fields": [{"name": "status", "type": enum}, {"name": "n", "type": "int"}],
    }
    # Looking up an array in the symbols raises a ValueError
    data = {"status": np.array(["X", "Y"]), "n": "bad"}

    with pytest.raises(ValidationError) as exc:
        validate(data, record, fail_fast=False)
    assert [e.field for e in exc.value.errors] == ["R.status", "R.n"]

    with pytest.raises(ValidationError) as exc:
        validate_many([data["status"], "Z"], enum, fail_fast=False)
    assert len(exc.value.errors) == 2


@both_implementations
def test_numpy_integer_out_of_range_is_reported(validate, validate_many):
    value = np.int64(2**31)
    data = dict(valid, age=value, name=5)
    with pytest.raises(ValidationError) as exc:
        validate(data, schema, fail_fast=False)
    assert [e.field for e in exc.value.errors] == ["Person.age", "Person.name"]
    for options in ({}, {"fail_fast": False}):
        with pytest.raises(ValidationError):
            validate_many([value], "int", **options)
        with pytest.raises(ValidationError) as exc:
            validate(("int", value), ["null", "int"], "f", **options)
        assert exc.value.errors == (ValidationErrorData(value, "int", "f"),)
