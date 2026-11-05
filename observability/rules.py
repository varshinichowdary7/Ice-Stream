"""
The observability rules engine — a small, dependency-free Great-Expectations-style
data-quality validator.

The spec allows this module to be "Great Expectations *or a custom Python
engine*"; this is the custom engine, deliberately mirroring GE's expectation
vocabulary (`expect_column_values_to_not_be_null`, `expect_table_columns_to_match_set`,
`expect_column_values_to_be_between`, …) so it reads the same way but stays pure
Python and fully unit-testable.

Unlike GE's columnar/batch model, this validates **one record at a time** —
because the stream can schema-drift record-by-record, the pipeline must decide
per record whether to pass it to the lakehouse or quarantine it. A record is
*clean* when it violates no expectation; otherwise `validate` returns the list of
violations (which become the DLQ `violations` field). The batch-level threshold
("> 2% bad") is not here — that is the circuit breaker's job (see breaker.py).

Each expectation owns exactly one failure mode and stays silent on the others, so
a single bad record is reported once per genuinely distinct problem:
  * ExpectTableColumnsToMatchSet  — renamed / dropped / extra columns (schema drift)
  * ExpectColumnValuesToNotBeNull — a present-but-null value (the tax null burst)
  * ExpectColumnValuesToBeOfType  — a value of the wrong type (a stringified number)
  * ExpectColumnValuesToBeBetween — a value outside an allowed range (negative total)
"""

from __future__ import annotations

from dataclasses import dataclass


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


@dataclass(frozen=True)
class Violation:
    expectation: str
    column: str | None
    detail: str

    def __str__(self) -> str:
        where = f" [{self.column}]" if self.column else ""
        return f"{self.expectation}{where}: {self.detail}"


class Expectation:
    """Return a Violation if the record breaks this expectation, else None."""

    def check(self, record: dict) -> Violation | None:  # pragma: no cover - interface
        raise NotImplementedError


class ExpectTableColumnsToMatchSet(Expectation):
    def __init__(self, columns):
        self.columns = set(columns)

    def check(self, record):
        actual = set(record.keys())
        missing = self.columns - actual
        unexpected = actual - self.columns
        if not missing and not unexpected:
            return None
        parts = []
        if missing:
            parts.append(f"missing={sorted(missing)}")
        if unexpected:
            parts.append(f"unexpected={sorted(unexpected)}")
        return Violation("expect_table_columns_to_match_set", None, "; ".join(parts))


class ExpectColumnValuesToNotBeNull(Expectation):
    def __init__(self, column):
        self.column = column

    def check(self, record):
        # A *missing* column is the column-set rule's concern, not ours.
        if self.column not in record:
            return None
        if record[self.column] is None:
            return Violation("expect_column_values_to_not_be_null", self.column, "value is null")
        return None


class ExpectColumnValuesToBeOfType(Expectation):
    def __init__(self, column, kind):
        self.column = column
        self.kind = kind  # "number" or "int"

    def check(self, record):
        if self.column not in record or record[self.column] is None:
            return None  # absence/nullness owned by other expectations
        value = record[self.column]
        ok = _is_number(value) if self.kind == "number" else (isinstance(value, int) and not isinstance(value, bool))
        if ok:
            return None
        return Violation(
            "expect_column_values_to_be_of_type", self.column,
            f"expected {self.kind}, got {type(value).__name__}",
        )


class ExpectColumnValuesToBeBetween(Expectation):
    def __init__(self, column, min=None, max=None):
        self.column = column
        self.min = min
        self.max = max

    def check(self, record):
        if self.column not in record or record[self.column] is None:
            return None
        value = record[self.column]
        if not _is_number(value):
            return None  # wrong-type is the type expectation's concern
        if self.min is not None and value < self.min:
            return Violation("expect_column_values_to_be_between", self.column, f"{value} < min {self.min}")
        if self.max is not None and value > self.max:
            return Violation("expect_column_values_to_be_between", self.column, f"{value} > max {self.max}")
        return None


class RuleSuite:
    """A named set of expectations applied to each record."""

    def __init__(self, expectations, name: str = "suite"):
        self.expectations = list(expectations)
        self.name = name

    def validate(self, record: dict) -> list[Violation]:
        """Every violation this record incurs (empty list == clean)."""
        out = []
        for exp in self.expectations:
            v = exp.check(record)
            if v is not None:
                out.append(v)
        return out

    def is_valid(self, record: dict) -> bool:
        return not self.validate(record)


def default_checkout_suite(columns) -> RuleSuite:
    """The expectations for checkout telemetry (pass the event column contract)."""
    return RuleSuite(
        [
            ExpectTableColumnsToMatchSet(columns),
            ExpectColumnValuesToNotBeNull("tax_amount"),
            ExpectColumnValuesToBeOfType("unit_price", "number"),
            ExpectColumnValuesToBeOfType("quantity", "int"),
            ExpectColumnValuesToBeBetween("quantity", min=1),
            ExpectColumnValuesToBeBetween("unit_price", min=0),
            ExpectColumnValuesToBeBetween("total_amount", min=0),
        ],
        name="checkout_quality",
    )
