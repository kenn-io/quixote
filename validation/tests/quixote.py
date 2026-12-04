"""Quixote's answers to the validation suite's per-driver questions."""
import functools
import re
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
        statement_bulk_ingest=True,
        statement_bulk_ingest_catalog=False,  # one catalog
        statement_bulk_ingest_schema=True,
        statement_bulk_ingest_temporary=True,
        statement_execute_schema=True,
        statement_get_parameter_schema=True,
        statement_prepare=True,
        statement_rows_affected=True,
        statement_rows_affected_ddl=True,
        current_catalog="quixote",
        current_schema="main",
        # A connection's temporary schema is the second schema it can name.
        secondary_schema="temp",
    )
    setup = model.DriverSetup(database={}, connection={}, statement={})

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries",)

    def query_override(self, context: str, default: str) -> str:
        # temp is the secondary schema, and SQL resolves an unqualified name to a temporary
        # table first; name main explicitly where a test means the default schema.
        if context.endswith(".select_default"):
            return re.sub(r'FROM ("(?:[^"]|"")+")(?!\.)', r'FROM "main".\1', default, count=1)
        return default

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
