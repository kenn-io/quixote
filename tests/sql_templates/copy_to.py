"""The options of COPY ... TO: what counts as one, and that a wrong one leaves the file and the tables alone."""
FILE = "${folder}/out.parquet"
REPLACE = ["", "()", "(FORMAT PARQUET)", "(OVERWRITE)", "(OVERWRITE, FORMAT PARQUET)", "(OVERWRITE true)", "(overwrite TRUE)", "(OVERWRITE 'yes')", "(OVERWRITE 't')", "(OVERWRITE 1)", "(OVERWRITE '1')",
           "(FORMAT 'parquet', COMPRESSION 'snappy', OVERWRITE \"true\")", "(COMPRESSION zstd, COMPRESSION_LEVEL 3)"]
KEEP = ["false", "FALSE", "'no'", "'f'", "0", "'0'"]
WRONG = {
    "OVERWRITE maybe": "OVERWRITE is true or false, not 'maybe'", "OVERWRITE off": "OVERWRITE is true or false, not 'off'", "OVERWRITE ''": "OVERWRITE is true or false, not ''",
    "OVERWRITE NULL": "OVERWRITE is true or false, not 'NULL'", "OVERWRITE false, OVERWRITE true": "COPY has the option overwrite twice",
    "OVERWRITE true, Overwrite true": "COPY has the option overwrite twice", "OVERWRITE, OVERWRITE": "COPY has the option overwrite twice",
    "FORMAT parquet, FORMAT parquet": "COPY has the option format twice", "COMPRESSION zstd, COMPRESSION snappy": "COPY has the option compression twice",
    "COMPRESSION_LEVEL 3, COMPRESSION_LEVEL 4": "COPY has the option compression_level twice", "COMPRESSION ''": "expected a name for COMPRESSION, got ''",
    "COMPRESSION": "expected a name for COMPRESSION, got ')'", "COMPRESSION strong": "unknown Parquet compression: strong", "COMPRESSION_LEVEL high": "expected an integer for COMPRESSION_LEVEL",
    "FORMAT ''": "expected a name for FORMAT, got ''", "COMPRESSION_LEVEL 23": "the compression level must be from 1 to 22", "COMPRESSION_LEVEL 0, COMPRESSION zstd": "the compression level must be from 1 to 22",
    "COMPRESSION_LEVEL 3, COMPRESSION snappy": "only zstd has a compression level", "COMPRESSION none, COMPRESSION_LEVEL 3": "only zstd has a compression level",
    "COMPRESSION zstd, FORMAT vortex": "Vortex files do not take a COPY compression option", "FORMAT vortex, COMPRESSION_LEVEL 3": "Vortex files do not take a COPY compression option"}
UNKNOWN = {"FORMAT csv": "COPY only supports FORMAT PARQUET or FORMAT VORTEX", "OVERWRITTEN true": "unsupported COPY option: overwritten", "FILENAME 5": "unsupported COPY option: filename"}


def options(file):
    # All files of the folder, so that one with another name would show, too.
    def see(*values):
        file.query("SELECT a FROM read_parquet('${folder}/*.parquet')", ["a int64"], [(value,) for value in values])

    number = 0
    for number, option in enumerate(REPLACE):
        file.statement(f"COPY (SELECT {number} AS a) TO '{FILE}' {option}", duckdb=False)
        see(number)
    for value in KEEP:
        # Each system has its own words for a file that exists.
        file.refused("IO", "out.parquet", f"COPY (SELECT 99 AS a) TO '{FILE}' (OVERWRITE {value})")
        see(number)
    wrong = [("Invalid", *one) for one in WRONG.items()] + [("NotImplemented", *one) for one in UNKNOWN.items()]
    for kind, option, message in wrong:
        # The first query would fail as well, but nobody computes it.
        for name, query in (("out", "SELECT 1 % 0 AS a"), ("out", "SELECT 99 AS a"), ("new", "SELECT 99 AS a")):
            file.refused(kind, message, f"COPY ({query}) TO '${{folder}}/{name}.parquet' ({option})")
        see(number)
    # A script with a wrong option runs nothing.
    file.statement("CREATE TABLE t AS SELECT 7 AS a")
    for kind, option, message in wrong:
        copy = f"COPY t TO '{FILE}' ({option})"
        file.refused(kind, message, f"DROP TABLE t; {copy}", f"CREATE OR REPLACE TABLE t AS SELECT 8 AS a; {copy}", f"CREATE TABLE u AS FROM t; {copy}; DROP TABLE t")
        file.query("SELECT a FROM t", ["a int64"], [(7,)])
        file.refused("Invalid", "unknown table or view: u", "SELECT * FROM u")
        see(number)
    for value in KEEP:
        name = f"new{KEEP.index(value)}"
        file.statement(f"COPY (SELECT 1 AS a) TO '${{folder}}/{name}.parquet' (OVERWRITE {value})", duckdb=False)
        file.query(f"SELECT a FROM '${{folder}}/{name}.parquet'", ["a int64"], [(1,)])
    # An error says where the option stands.
    statement = "COPY (SELECT 1 AS a) TO 'x.parquet' ("
    file.refused("Invalid", f"line 1, column {len(statement) + 18}: COPY has the option overwrite twice", statement + "OVERWRITE false, OVERWRITE maybe)")
    file.refused("Invalid", f"line 1, column {len(statement) + 11}: OVERWRITE is true or false", statement + "OVERWRITE maybe)")


FILES = {"options": options}
