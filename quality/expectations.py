from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ExpectationResult:
    expectation_type: str
    column: str | None
    success: bool
    observed_value: Any
    details: str = ""


@dataclass
class ValidationReport:
    suite_name: str
    row_count: int
    results: list[ExpectationResult] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return all(r.success for r in self.results)

    @property
    def failed_checks(self) -> list[ExpectationResult]:
        return [r for r in self.results if not r.success]

    def to_dict(self) -> dict[str, Any]:
        return {
            "suite_name": self.suite_name,
            "row_count": self.row_count,
            "success": self.success,
            "passed": sum(1 for r in self.results if r.success),
            "failed": len(self.failed_checks),
            "failures": [
                {
                    "expectation": r.expectation_type,
                    "column": r.column,
                    "observed": r.observed_value,
                    "details": r.details,
                }
                for r in self.failed_checks
            ],
        }


class ExpectationSuite:
    """Declarative Great Expectations-aligned validator that gates downstream warehouse loads."""

    def __init__(self, suite_name: str) -> None:
        self.suite_name = suite_name
        self._checks: list[tuple[str, dict[str, Any]]] = []

    def expect_table_row_count_to_be_between(
        self,
        min_value: int = 0,
        max_value: int | None = None,
    ) -> ExpectationSuite:
        self._checks.append(
            ("expect_table_row_count_to_be_between", {"min": min_value, "max": max_value})
        )
        return self

    def expect_column_values_to_not_be_null(self, column: str) -> ExpectationSuite:
        self._checks.append(("expect_column_values_to_not_be_null", {"column": column}))
        return self

    def expect_column_values_to_be_unique(self, column: str) -> ExpectationSuite:
        self._checks.append(("expect_column_values_to_be_unique", {"column": column}))
        return self

    def expect_column_values_to_be_in_set(
        self,
        column: str,
        value_set: set[Any] | list[Any],
        allow_null: bool = False,
    ) -> ExpectationSuite:
        self._checks.append(
            (
                "expect_column_values_to_be_in_set",
                {"column": column, "value_set": set(value_set), "allow_null": allow_null},
            )
        )
        return self

    def expect_column_values_to_be_between(
        self,
        column: str,
        min_value: float | None = None,
        max_value: float | None = None,
        allow_null: bool = True,
    ) -> ExpectationSuite:
        self._checks.append(
            (
                "expect_column_values_to_be_between",
                {
                    "column": column,
                    "min": min_value,
                    "max": max_value,
                    "allow_null": allow_null,
                },
            )
        )
        return self

    def validate(self, rows: list[dict[str, Any]]) -> ValidationReport:
        report = ValidationReport(suite_name=self.suite_name, row_count=len(rows))

        for exp_type, params in self._checks:
            if exp_type == "expect_table_row_count_to_be_between":
                min_v = params["min"]
                max_v = params["max"]
                ok = len(rows) >= min_v and (max_v is None or len(rows) <= max_v)
                report.results.append(
                    ExpectationResult(
                        expectation_type=exp_type,
                        column=None,
                        success=ok,
                        observed_value=len(rows),
                        details=f"expected row count in [{min_v}, {max_v}]",
                    )
                )
            elif exp_type == "expect_column_values_to_not_be_null":
                col = params["column"]
                nulls = sum(1 for r in rows if r.get(col) is None or r.get(col) == "")
                report.results.append(
                    ExpectationResult(
                        expectation_type=exp_type,
                        column=col,
                        success=(nulls == 0),
                        observed_value=nulls,
                        details=f"{nulls} null/empty values in '{col}'",
                    )
                )
            elif exp_type == "expect_column_values_to_be_unique":
                col = params["column"]
                vals = [r.get(col) for r in rows if r.get(col) is not None]
                dup_count = len(vals) - len(set(vals))
                report.results.append(
                    ExpectationResult(
                        expectation_type=exp_type,
                        column=col,
                        success=(dup_count == 0),
                        observed_value=dup_count,
                        details=f"{dup_count} duplicate values in '{col}'",
                    )
                )
            elif exp_type == "expect_column_values_to_be_in_set":
                col = params["column"]
                allowed = params["value_set"]
                allow_null = params["allow_null"]
                bad = [
                    r.get(col)
                    for r in rows
                    if not ((r.get(col) is None and allow_null) or r.get(col) in allowed)
                ]
                report.results.append(
                    ExpectationResult(
                        expectation_type=exp_type,
                        column=col,
                        success=(len(bad) == 0),
                        observed_value=len(bad),
                        details=f"unexpected values sample={bad[:5]}",
                    )
                )
            elif exp_type == "expect_column_values_to_be_between":
                col = params["column"]
                min_v = params["min"]
                max_v = params["max"]
                allow_null = params["allow_null"]
                bad = []
                for r in rows:
                    val = r.get(col)
                    if val is None:
                        if not allow_null:
                            bad.append(None)
                        continue
                    num = float(val)
                    if (min_v is not None and num < min_v) or (max_v is not None and num > max_v):
                        bad.append(num)
                report.results.append(
                    ExpectationResult(
                        expectation_type=exp_type,
                        column=col,
                        success=(len(bad) == 0),
                        observed_value=len(bad),
                        details=f"out-of-range sample={bad[:5]} expected=[{min_v}, {max_v}]",
                    )
                )

        return report
