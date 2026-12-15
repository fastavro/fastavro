from collections import namedtuple
import json
import numbers

from .const import INT_MIN_VALUE, INT_MAX_VALUE, LONG_MIN_VALUE, LONG_MAX_VALUE


class ValidationErrorData(
    namedtuple("ValidationErrorData", ["datum", "schema", "field"])
):
    def __str__(self):
        if self.datum is None:
            return f"Field({self.field}) is None expected {self.schema}"

        schema_type = (
            self.schema["type"] if isinstance(self.schema, dict) else self.schema
        )
        if isinstance(self.datum, (int, numbers.Integral)) and not isinstance(
            self.datum, bool
        ):
            if schema_type == "int" and not (
                INT_MIN_VALUE <= self.datum <= INT_MAX_VALUE
            ):
                return (
                    f"{self.field} is <{self.datum}> which is out of range for "
                    + f"int ({INT_MIN_VALUE} to {INT_MAX_VALUE})"
                )
            if schema_type == "long" and not (
                LONG_MIN_VALUE <= self.datum <= LONG_MAX_VALUE
            ):
                return (
                    f"{self.field} is <{self.datum}> which is out of range for "
                    + f"long ({LONG_MIN_VALUE} to {LONG_MAX_VALUE})"
                )

        return (
            f"{self.field} is <{self.datum}> of type "
            + f"{type(self.datum)} expected {self.schema}"
        )


class ValidationError(Exception):
    def __init__(self, *errors):
        message = json.dumps([str(e) for e in errors], indent=2, ensure_ascii=False)
        super().__init__(message)
        self.errors = errors
