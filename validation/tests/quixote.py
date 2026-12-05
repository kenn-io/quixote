"""Quixote's answers to the validation suite's per-driver questions."""
import dataclasses
import functools
import os
import re
import tomllib

import adbc_driver_manager
from pathlib import Path

from adbc_drivers_validation import model, quirks


# The driver reports the package version in the semantic form ADBC tools expect,
# as CMakeLists.txt derives it: 0.1.0a1 becomes 0.1.0-a1.
_PACKAGE_VERSION = tomllib.loads(
    (Path(__file__).resolve().parents[2] / "pyproject.toml").read_text(encoding="utf-8")
)["project"]["version"]
_VENDOR_VERSION = re.sub(r"^(\d+\.\d+\.\d+)([a-z].*)$", r"\1-\2", _PACKAGE_VERSION)


class QuixoteQuirks(model.DriverQuirks):
    name = "quixote"
    driver = "quixote"
    driver_name = "ADBC Quixote Driver"
    vendor_name = "Quixote"
    vendor_version = _VENDOR_VERSION
    short_version = ".".join(_PACKAGE_VERSION.split(".")[:2])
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
        # GetObjects fills these column fields from the table schema.
        supported_xdbc_fields=["xdbc_nullable", "xdbc_is_nullable", "xdbc_type_name"],
        current_catalog="quixote",
        current_schema="main",
        # A connection's temporary schema is the second schema it can name.
        secondary_schema="temp",
    )
    setup = model.DriverSetup(database={}, connection={}, statement={})

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries",)

    @property
    def query_set(self) -> model.QuerySet:
        # Upstream names queries with str(Path), which uses backslashes on Windows, but
        # its test generators select queries by "/"-separated names.
        queries = super().query_set
        if os.sep == "/":
            return queries
        return model.QuerySet({
            name.replace(os.sep, "/"): dataclasses.replace(query, name=query.name.replace(os.sep, "/"))
            for name, query in queries.queries.items()
        })

    def query_override(self, context: str, default: str) -> str:
        # temp is the secondary schema, and SQL resolves an unqualified name to a temporary
        # table first. This test reads the default schema's table after replacing the
        # secondary one, so it names main explicitly.
        if context == "TestIngest.test_replace_schema.select_default":
            return re.sub(r'FROM ("(?:[^"]|"")+")(?!\.)', r'FROM "main".\1', default, count=1)
        return default

    def is_table_not_found(self, table_name: str | None, error: Exception) -> bool:
        message = str(error)
        if getattr(error, "status_code", None) == adbc_driver_manager.AdbcStatusCode.NOT_FOUND:
            return table_name is None or table_name in message
        prefixes = ("table does not exist: ", "unknown table or view: ", "table not found: ")
        if table_name is None:
            return any(prefix in message for prefix in prefixes)
        return any(prefix + table_name in message for prefix in prefixes)

    def qualify_temp_table(self, cursor, name: str) -> list[str]:
        return ["temp", name]

    def split_statement(self, statement: str) -> list[str]:
        return quirks.split_statement(statement)


@functools.cache
def get_quirks() -> model.DriverQuirks:
    return QuixoteQuirks()
