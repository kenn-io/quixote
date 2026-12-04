"""Quixote's answers to the validation suite's per-driver questions."""
import functools
from pathlib import Path

from adbc_drivers_validation import model, quirks


class QuixoteQuirks(model.DriverQuirks):
    name = "quixote"
    driver = "quixote"
    driver_name = "ADBC Quixote Driver"
    vendor_name = "Quixote"
    vendor_version = "0.1.0-a1"
    short_version = "0.1"
    features = model.DriverFeatures(
        connection_get_table_schema=True,
        get_objects=True,
        get_objects_tabletypes_filter=True,
        statement_bind=True,
        # Quixote has no INSERT; bound values are checked with SELECT.
        statement_bind_test_mode="select",
        statement_bulk_ingest=True,
        statement_bulk_ingest_catalog=True,
        statement_bulk_ingest_schema=True,
        statement_bulk_ingest_temporary=True,
        statement_execute_schema=True,
        statement_get_parameter_schema=True,
        statement_prepare=True,
        statement_rows_affected=True,
        current_catalog="quixote",
        current_schema="main",
    )
    setup = model.DriverSetup(database={}, connection={}, statement={})

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries",)

    def is_table_not_found(self, table_name: str | None, error: Exception) -> bool:
        message = str(error)
        if table_name and table_name not in message:
            return False
        return "not found" in message or "unknown table" in message or "does not exist" in message

    def qualify_temp_table(self, cursor, name: str) -> list[str]:
        return ["temp", name]

    def split_statement(self, statement: str) -> list[str]:
        return quirks.split_statement(statement)


@functools.cache
def get_quirks() -> model.DriverQuirks:
    return QuixoteQuirks()
