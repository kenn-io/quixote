"""The checker: gives every name a meaning and every expression a type, and writes the program out into the core.

It needs no data. What it accepts has a type for every column, says which columns can be
missing, and uses nothing that is not known when a row is (sections 3 to 7).
"""
from __future__ import annotations

import datetime
import os
import re
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from decimal import Decimal

from . import functions
from .core import (BOOL, DATE, DURATION, FLOAT, INSTANT, INT, MISSING, OWN, PERIOD, TEXT, TIME, Aggregate, AtRow, Call, Checked,
                   Column, ColumnInfo, Definition, Expr, Grid, IsThere, Line, Literal, Members, Own, Parameter, Pick, Picked, Row, Rows,
                   Shift, TableInfo, Type, rewrite, walk)
from .known import Known, settle
from .syntax import VALUES, Input, Node, SanchoError, Table, parse
from .zones import day_of, exists

SIMPLE = {t.name: t for t in (BOOL, INT, FLOAT, TEXT, INSTANT, DURATION, TIME, DATE)}
OTHER_FUNCTIONS = {  # What functions of SQL and Python are called here
    **dict.fromkeys(("avg", "average"), "mean(x)"), **dict.fromkeys(("stddev", "stddev_samp", "stdev"), "std(x)"), "nunique": "count(distinct x)",
    **dict.fromkeys(("countif", "count_if"), "count(where x > 1)"), "percentile_cont": "quantile(x, 0.5)", "first_value": "first(x)", "last_value": "last(x)",
    **dict.fromkeys(("lag", "shift"), "prior(x)"), "lead": "next(x)", "row_number": "count(history of 1)", "cumcount": "count(history of 1) - 1",
    "cumsum": "sum(history of x)", "ewm_mean": "decayed_mean(history of x, span: 12)",
    **dict.fromkeys(("coalesce", "ifnull", "nvl"), "x otherwise 0"), **dict.fromkeys(("case", "iff"), "1 if x > 1 else 0"),
    **dict.fromkeys(("date_trunc", "time_bucket"), "floor(ts, 5 min)` or `floor(ts, 1 month, ZONE)"), "cast": "int(x)`, `float(x)`, `decimal(x, 9, 2)` or `text(x)",
    **dict.fromkeys(("pow", "power"), "x ^ 2"), "ceiling": "ceil(x)", "log": "ln(x)` or `log10(x)",
    **dict.fromkeys(("len", "char_length"), "length(name)"), "substr": "substring(name, 1, 3)", **dict.fromkeys(("str", "string"), "text(x)"),
}
TURNED = {"<": ">", "<=": ">=", ">": "<", ">=": "<=", "==": "==", "!=": "!="}


@dataclass
class Name:
    """A name that stands above in the same table."""
    name: str
    kind: str  # column, role, value, row, rows
    expr: Expr | None = None
    ref: RowRef | None = None
    line: Line | None = None
    names: dict[str, Name] = field(default_factory=dict)  # Those above a `let` for rows of this table.


@dataclass
class RowRef:
    """A row that an expression names, and how its columns are read."""
    table: TableInfo | None  # None for a walked row of the table that is being made.
    read: Callable[[str, Node], Expr]
    picks: list[Picked] = field(default_factory=list)  # The rows that must be found to come to it.
    there: bool = True
    label: str = ""


@dataclass
class Scope:
    """Where an expression stands: which names it sees, and what is known not to be missing."""
    place: str  # source, line, group, member, split, constant, definition, measure
    names: dict[str, Name]
    facts: frozenset[str]
    member: Row | None = None
    bound: dict[str, Row] = field(default_factory=dict)  # Rows named with `as`.
    walked: dict[str, tuple[Row, dict[str, Name] | None]] = field(default_factory=dict)  # Many rows that an aggregate walks.
    ref: RowRef | None = None  # In a definition: the row that its names belong to.
    measure: Measured | None = None


@dataclass
class Measured:
    """The rows that a measure is computed for."""
    table: TableInfo
    line: Callable[[], Line]
    read: Callable[[Row], Callable[[str, Node], Expr]]
    guard: Callable[[Row], Expr] | None = None  # The condition of `revenue(where …)`.


def check(text: str, file: str | None = None, load: Callable[[str], str] | None = None) -> Checked:
    """Checks a program. `load` reads the files that it uses, by default from the disk, next to `file`."""
    shared = Shared(load or read_file)
    shared.main = Checker(text, file, shared)
    return shared.main.run()


def read_file(path: str) -> str:
    with open(path, encoding="utf-8") as file:
        return file.read()


@dataclass
class Shared:
    """What the files of one program have in common."""
    load: Callable[[str], str]
    files: dict[str, Checker | None] = field(default_factory=dict)  # None while a file is being read.
    tables: dict[str, TableInfo] = field(default_factory=dict)
    parameters: dict[str, tuple[Type, Expr | None]] = field(default_factory=dict)
    applied: dict[str, TableInfo] = field(default_factory=dict)
    main: Checker | None = None


@dataclass
class Template:
    """A table with parameters."""
    table: Table
    checker: Checker


class Checker:
    """Checks one file."""

    def __init__(self, text: str, file: str | None, shared: Shared):
        self.text, self.file, self.shared = text, file, shared
        self.constants: dict[str, Expr] = {}
        self.functions: dict[str, Node] = {}
        self.templates: dict[str, Template] = {}
        self.tables: dict[str, TableInfo] = {}
        self.own: dict[str, TableInfo] = {}
        self.taken: set[str] = set()  # The names that come from other files.

    def run(self) -> Checked:
        try:
            self.read()
        except SanchoError as error:
            error.file = error.file or self.file
            raise
        return Checked(self.own, self.shared.parameters, self.shared.tables)

    def read(self) -> None:
        for item in parse(self.text, self.use).order:
            where = item.where if isinstance(item, (Input, Table)) else item
            if item.name in self.taken:
                raise SanchoError(f"{item.name!r} comes from another file", where, "choose another name, or take only what you need with `use … from`")
            if isinstance(item, Input):
                self.add(item.name, self.input(item))
            elif isinstance(item, Table) and item.parameters is not None:
                self.template(item)
            elif isinstance(item, Table) and item.header.kind == "apply":
                self.add(item.name, self.apply(item.header, item.name))
            elif isinstance(item, Table):
                self.add(item.name, TableMaker(self, item).make())
            elif item.kind == "constant":
                self.constants[item.name] = self.constant(item.value)
            elif item.kind == "parameter":
                stated = self.type(item.type)
                default = functions.convert(self.constant(item.value), stated, item.value) if item.value else None
                if default is not None and default.type.optional and not stated.optional:
                    raise SanchoError(f"{item.name} is {stated}, and its value can be missing", item.value, f"write `{stated}?`, or give it a value")
                # The main file has no path here. A private name of another file is no other file's, and nobody can set it from outside.
                name = f"{item.name} of {self.file}" if item.name.startswith("_") and self.shared.main is not self else item.name
                if name in self.shared.parameters:
                    raise SanchoError(f"two files have a parameter {name!r}", item, "a value that is given for it would mean both; rename one")
                self.shared.parameters[name] = (stated, default)
                self.constants[item.name] = Parameter(name, stated)
            elif item.kind == "function":
                self.function(item)

    def add(self, name: str, table: TableInfo) -> None:
        self.tables[name] = self.own[name] = table
        if name in self.shared.tables:  # Another file has a table of this name.
            table.name = f"{name} of {self.file}"
        self.shared.tables[table.name] = table

    # Files

    def use(self, node: Node) -> set[str]:
        """Takes the names of another file, and gives those of its tables."""
        path = os.path.normpath(os.path.join(os.path.dirname(self.file or ""), node.file))
        if path not in self.shared.files:
            try:
                text = self.shared.load(path)
            except OSError as error:
                raise SanchoError(f"cannot read {path}: {error.strerror}", node, "the path starts from this file") from None
            self.shared.files[path] = None
            other = Checker(text, path, self.shared)
            other.run()
            self.shared.files[path] = other
        other = self.shared.files[path]
        if other is None:
            raise SanchoError(f"{path} uses this file, so this is a circle", node, "move what both need into a third file")
        groups = [(self.constants, other.constants), (self.functions, other.functions), (self.templates, other.templates), (self.tables, other.own)]
        public = {name for _, theirs in groups for name in theirs if not name.startswith("_") and name not in other.taken}
        for name in node.names or ():
            if name not in public:
                hint = "a name that begins with _ stays in its file" if name.startswith("_") else TableMaker.similar(name, public)
                raise SanchoError(f"{path} has no {name!r}", node, hint)
        for mine, theirs in groups:
            for name in (public if node.names is None else set(node.names)) & set(theirs):
                if any(name in group and group[name] is not theirs[name] for group, _ in groups):
                    raise SanchoError(f"{name!r} comes from two files", node, "name what you need: `use bars from \"…\"`")
                mine[name] = theirs[name]
                self.taken.add(name)
        return {name for name in self.taken if name in self.tables or name in self.templates}

    # Tables with parameters

    def template(self, table: Table) -> None:
        names = [name for name, _ in table.parameters]
        if len(set(names)) < len(names):
            raise SanchoError("two parameters have the same name", table.where)
        for name in names:
            if name in self.constants or name in self.tables or name in functions.ALL:
                raise SanchoError(f"the parameter {name!r} already means something", table.where, "choose another name")
        table.parameters = [(name, self.bind(default) if default is not None else None) for name, default in table.parameters]
        self.templates[table.name] = Template(table, self)

    def bind(self, node: Node) -> Node:
        """An argument with the constants and tables of this file, for use in another place."""
        return self.with_names(self.expand(node))

    def with_names(self, part):
        if isinstance(part, Node):
            node = Node(part.kind, part, **{k: self.with_names(v) for k, v in part.__dict__.items() if k not in ("kind", "line", "column")})
            if node.kind == "name" and "fallback" not in part.__dict__:  # The first file that binds a name decides what it means.
                node.fallback = self.constants.get(node.name)
                node.info = self.tables.get(node.name)
            if node.kind == "call" and node.function in self.templates:
                return Node("apply", part, name=part.function, arguments=part.arguments, named=part.options, text=f"{part.function}(…)")
            if node.kind in ("rows", "lookup") and isinstance(node.table, str):
                node.table = self.tables[node.table]
            return node
        if isinstance(part, (list, tuple)):
            return type(part)(self.with_names(value) for value in part)
        if isinstance(part, dict):
            return {key: self.with_names(value) for key, value in part.items()}
        return part

    def apply(self, node: Node, name: str | None = None) -> TableInfo:
        """The table that a table with parameters makes of these arguments."""
        if node.name not in self.templates:
            raise SanchoError(f"{node.name} takes no parameters", node, f"write just {node.name}")
        template = self.templates[node.name]
        parameters = template.table.parameters
        if len(node.arguments) > len(parameters):
            raise SanchoError(f"{node.name} takes {len(parameters)} argument{'s' if len(parameters) != 1 else ''}, not {len(node.arguments)}", node)
        given = dict(zip((parameter for parameter, _ in parameters), node.arguments))
        for option, value in node.named.items():
            if option in given or option not in dict(parameters):
                raise SanchoError(f"{option!r} is given twice" if option in given else f"{node.name} has no parameter {option!r}", node,
                                  f"its parameters are {', '.join(p for p, _ in parameters)}")
            given[option] = value
        values: dict[str, Node] = {}
        for parameter, default in parameters:
            if parameter not in given and default is None:
                raise SanchoError(f"{node.name} needs {parameter!r}", node, f"write {node.name}({', '.join(p for p, _ in parameters)})")
            # A default means what its names mean in the file of the table, and an argument what they mean here.
            value, home = (self.bind(given[parameter]), self) if parameter in given else (default, template.checker)
            if value.kind == "apply":
                value = Node("name", node, name=node.name, info=home.apply(value), fallback=None)
            values[parameter] = value if value.kind in ("literal", "argument") else Node("argument", value, value=value)
        key = f"{id(template)}({values!r})"
        if name is None and key in self.shared.applied:
            return self.shared.applied[key]
        definition = template.table
        try:
            for line in definition.lines:
                if getattr(line, "name", None) in values:
                    raise SanchoError(f"{line.name!r} is a parameter of {definition.name}", line, "choose another name")
            body = Table(name or node.text, definition.where, definition.hindsight, self.put(definition.header, values), None,
                         self.put(definition.lines, values), self.put(definition.definitions, values))
            table = TableMaker(template.checker, body).make()
        except SanchoError as error:
            error.file = error.file or template.checker.file
            error.uses.append((definition.name, self.file, node.line))
            raise
        if name is None:
            self.shared.applied[key] = table
            self.shared.tables[table.name if table.name not in self.shared.tables else f"{table.name} #{len(self.shared.tables)}"] = table
        return table

    def constant(self, node: Node) -> Expr:
        value = TableMaker(self, None).value(self.expand(node), Scope("constant", {}, frozenset()))
        if not all(isinstance(part, (Literal, Parameter, Call)) for part in walk(value)):
            raise SanchoError("a constant reads no table, only constants and parameters above it", node,
                              "write this in the lines of a table, where every row can look into other tables")
        return value

    def type(self, node: Node) -> Type:
        if node.name == "decimal":
            if not node.size:
                raise SanchoError("a decimal says how many digits it has", node, "for example decimal(12, 2)")
            precision, scale = node.size
            if not 1 <= precision <= 38 or scale > precision:
                raise SanchoError("a decimal has 1 to 38 digits, and at most as many after the point", node)
            return Type("decimal", precision, scale, optional=node.optional)
        if node.name not in SIMPLE or node.size:
            known = ", ".join([*SIMPLE, "decimal(p, s)"])
            hints = {"timestamp": "write instant", "datetime": "write instant", "string": "write text", "integer": "write int",
                     "double": "write float", "boolean": "write bool", "interval": "write duration"}
            raise SanchoError(f"there is no type {node.name!r}", node, hints.get(node.name, f"the types are {known}"))
        zone = None
        if node.zone is not None:
            if node.name != "date":
                raise SanchoError("only a date is in a time zone", node, "an instant is the same everywhere")
            zone = self.zone(node.zone)
        return replace(SIMPLE[node.name], zone=zone, optional=node.optional)

    def zone(self, node: Node) -> str:
        value = self.constant(node)
        if not isinstance(value, Literal) or value.type.base != TEXT:
            raise SanchoError("a time zone is a constant text", node, 'for example "America/New_York"')
        if not exists(value.value):
            raise SanchoError(f"there is no time zone {value.value!r}", node, 'zones have names such as "Europe/Berlin"')
        return value.value

    def function(self, node: Node) -> None:
        if node.name in functions.ALL:
            raise SanchoError(f"{node.name} is already a function of the language", node, "choose another name")

        def names(part):
            if isinstance(part, Node):
                if part.kind == "name" and part.name not in node.parameters and part.name not in self.constants:
                    raise SanchoError(f"{part.name!r} is no parameter of {node.name}", part, "a function sees only its parameters and constants")
                for value in part.__dict__.values():
                    names(value)
            elif isinstance(part, (list, tuple)):
                for value in part:
                    names(value)
            elif isinstance(part, dict):
                names(list(part.values()))

        def constants(part):
            """The body with its constants in place, so that no name at a use can change them."""
            if isinstance(part, Node):
                if part.kind == "name" and part.name not in node.parameters:
                    return Node("bound", part, value=self.constants[part.name])
                return Node(part.kind, part, **{k: constants(v) for k, v in part.__dict__.items() if k not in ("kind", "line", "column")})
            if isinstance(part, (list, tuple)):
                return type(part)(constants(value) for value in part)
            return {key: constants(value) for key, value in part.items()} if isinstance(part, dict) else part

        names(node.body)
        self.functions[node.name] = Node("function", node, parameters=node.parameters, body=self.with_names(constants(self.expand(node.body))))

    def expand(self, part):
        """The tree with every use of a function of the program written out."""
        if isinstance(part, Node):
            fields = {k: self.expand(v) for k, v in part.__dict__.items() if k not in ("kind", "line", "column")}
            node = Node(part.kind, part, **fields)
            definition = self.functions.get(part.function) if part.kind == "call" else None
            if definition is None:
                return node
            if part.options or part.window or part.within is not None or part.condition or part.distinct or part.down:
                raise SanchoError(f"{part.function} is a function of this program and takes only values", part)
            if len(part.arguments) != len(definition.parameters):
                count = len(definition.parameters)
                raise SanchoError(f"{part.function} takes {count} value{'s' if count != 1 else ''}, not {len(part.arguments)}", part)
            return self.put(definition.body, dict(zip(definition.parameters, node.arguments)))
        if isinstance(part, list):
            return [self.expand(value) for value in part]
        if isinstance(part, tuple):
            return tuple(self.expand(value) for value in part)
        if isinstance(part, dict):
            return {key: self.expand(value) for key, value in part.items()}
        return part

    def put(self, part, values: dict[str, Node]):
        if isinstance(part, Node):
            if part.kind == "name":
                return values.get(part.name, part)
            fields = {k: self.put(v, values) for k, v in part.__dict__.items() if k not in ("kind", "line", "column", "sources", "table")}
            if "table" in part.__dict__:
                fields["table"] = self.put_table(part.table, values, part)
            if "sources" in part.__dict__:
                fields["sources"] = [self.put_table(source, values, part) for source in part.sources]
            return Node(part.kind, part, **fields)
        if isinstance(part, (list, tuple)):
            return type(part)(self.put(value, values) for value in part)
        if isinstance(part, dict):
            return {key: self.put(value, values) for key, value in part.items()}
        return part

    def put_table(self, table, values: dict[str, Node], node: Node):
        """The table that stands for a parameter."""
        if isinstance(table, Node):
            return self.put(table, values)
        if not isinstance(table, str) or table not in values:
            return table
        value = values[table]
        value = value.value if value.kind == "argument" else value
        if value.kind != "name" or getattr(value, "info", None) is None:
            raise SanchoError(f"{table} stands for a table here", value, "give the name of a table")
        return value.info

    def input(self, node: Input) -> TableInfo:
        table = TableInfo(node.name, "input", node.where.line)
        key = []
        for column in node.columns:
            stated = self.type(column.type)
            table.columns[column.name] = ColumnInfo(column.name, stated)
            if column.down and column.role not in ("order",):
                raise SanchoError("`down` is for an order column", column.type)
            if column.role in ("key", "time") and stated.optional:
                raise SanchoError(f"a {column.role} column cannot be missing", column.type, "remove the `?`")
            if column.role == "key":
                key.append(column.name)
            elif column.role == "series":
                table.series.append(column.name)
            elif column.role == "order":
                table.order.append((column.name, column.down))
            elif column.role == "time":
                if table.clock:
                    raise SanchoError("an input has one time", column.type)
                self.check_clock(stated, column.type)
                table.clock = stated
                table.order.insert(0, (column.name, False))
        table.key = key or None
        table.result = list(table.columns)
        if table.clock:
            table.status = "timed"
            table.delay = self.delay(node.known, table.time) if node.known else 0
        elif node.known:
            raise SanchoError("`known` is for a table with a time", node.known)
        TableMaker(self, None).define(table, node.definitions)
        return table

    @staticmethod
    def check_clock(stated: Type, where: Node) -> None:
        if stated.name == "date" and not stated.zone:
            raise SanchoError("a time that is a date needs its time zone", where,
                              'for example `date in "America/New_York"`, because a day is over at another moment in every zone')
        if stated.name not in ("instant", "date"):
            raise SanchoError(f"a time is an instant or a date, not {stated}", where, "write `order` for another type")

    def delay(self, node: Node, time: str) -> int:
        """The duration in `known TIME + DURATION`."""
        node = self.expand(node)
        if node.kind == "name" and node.name == time:
            return 0
        if node.kind == "arithmetic" and node.op == "+" and node.left.kind == "name" and node.left.name == time:
            length = self.constant(node.right)
            if isinstance(length, Literal) and length.type == DURATION and length.value >= 0:
                return length.value
        raise SanchoError(f"`known` says how long after {time} a row is known", node, f"for example `known {time} + 2 h`")


class TableMaker:
    """Checks one table."""

    def __init__(self, checker: Checker, node: Table | None):
        self.checker, self.node, self.tables = checker, node, checker.tables
        self.table = TableInfo(node.name, "row", node.where.line, hindsight=node.hindsight) if node else TableInfo("", "row")
        self.names: dict[str, Name] = {}
        self.facts: frozenset[str] = frozenset()  # Asked in a `where`, so true for every row.
        self.known = Known(self.table)
        self.lines: dict = {}
        self.looks_along: list[tuple[Node, Own | Shift]] = []
        self.used: list[TableInfo] = []
        self.expanding: set[tuple[int, str]] = set()  # The measures that are being written out.
        self.leaned: dict[str, Node] = {}  # The first use of each column that the table has only from its source.
        self.by_time: list[tuple[Node, Line]] = []  # What decays by the time of its rows.

    # The table

    def make(self) -> TableInfo:
        node, table, header = self.node, self.table, self.node.header
        sources = [self.table_of(source) for source in header.sources]
        if header.kind == "pair":
            table.kind, table.sources, table.aliases = "pair", sources, header.aliases
        else:
            table.kind = header.kind
            table.sources = [sources[0] if len(sources) == 1 else self.union(sources, header)]
        table.source_rows = [Row("source", source, i) for i, source in enumerate(table.sources)]
        for source in table.sources:
            self.used.append(source)
        lines = list(node.lines)
        if header.condition is not None:
            lines.insert(0, Node("where", header.condition, value=header.condition))
        lines = [self.checker.expand(line) for line in lines]
        if header.kind == "row" and header.grid:
            table.kind = "grid"
            self.grid(self.checker.expand(header.grid))
        if header.kind == "group":
            self.group_keys(self.checker.expand(header.keys), self.checker.expand(header.split))
        self.keeps_all = False
        self.body(lines)
        self.finish()
        self.inherit_definitions()
        self.define(table, node.definitions)
        return table

    def table_of(self, source: str | Node | TableInfo) -> TableInfo:
        if isinstance(source, TableInfo):
            return source
        if isinstance(source, Node):
            return self.checker.apply(source)
        if source not in self.tables:
            raise SanchoError(f"{source} needs its parameters", self.node.header, f"write {source}(…)")
        return self.tables[source]

    def fail(self, message: str, node, hint: str | None = None):
        raise SanchoError(message, node, hint)

    @property
    def source(self) -> TableInfo:
        return self.table.sources[0]

    def scope(self, place: str) -> Scope:
        return Scope(place, dict(self.names), self.facts)

    def union(self, sources: list[TableInfo], node: Node) -> TableInfo:
        union = TableInfo(" or ".join(source.name for source in sources), "union", node.line, sources=sources)
        for name in sources[0].result:
            infos = [source.columns[name] for source in sources if name in source.columns]
            if len(infos) < len(sources):
                continue
            types = [info.type for info in infos]
            if any(t.name == "float" for t in types) and any(t.name in ("int", "decimal") for t in types):
                self.fail(f"{name} is a float in one table and not in another", node, "convert it to one type first")
            common = functions.common_type(types, node, name)
            union.columns[name] = ColumnInfo(name, common, any(info.marked for info in infos))
        union.result = list(union.columns)
        first = sources[0]
        if all((s.series, s.order, s.clock) == (first.series, first.order, first.clock) for s in sources):
            names = [*first.series, *(name for name, _ in first.order)]
            if all(name in union.columns for name in names):
                union.series, union.order, union.clock = list(first.series), list(first.order), first.clock
        union.status = ("open" if any(s.status == "open" for s in sources) else "constant" if all(s.status == "constant" for s in sources)
                        else "timed" if union.clock else "open")
        union.delay = max(s.delay for s in sources)
        return union

    def grid(self, node: Node) -> None:
        scope = self.scope("source")
        begin, stop = self.value(node.begin, scope), self.value(node.stop, scope)
        for bound, where in ((begin, node.begin), (stop, node.stop)):
            self.settled(bound, where, "the points")
            if bound.type.optional:
                self.fail("the points need a start and an end in every row, and this can be missing", where, "ask `where … is present` or write `otherwise`")
        step = self.size(node.step, "duration", "period")
        if begin.type != stop.type:
            self.fail(f"the points go from {begin.type} to {stop.type}", node, "both ends need the same type")
        if begin.type.name != ("instant" if isinstance(step, int) else "date"):
            self.fail(f"points of type {begin.type} cannot stand at this distance", node.step,
                      "between instants stands a duration such as 1 min, between dates a period such as 1 day")
        if step in (0, (0, 0)):
            self.fail("the points need a distance", node.step)
        self.table.grid = Grid(node.name, begin, stop, node.closed, step)
        self.lines[id(begin)] = self.lines[id(stop)] = node.line
        self.known.roles.add(node.name)
        self.names[node.name] = Name(node.name, "role", Column(OWN, node.name, begin.type))
        self.table.columns[node.name] = ColumnInfo(node.name, begin.type)

    def group_keys(self, keys: list[Node], split: Node | None) -> None:
        for key in keys:
            if key.name in self.names:
                self.fail(f"the group key {key.name!r} stands here twice", key)
            scope = self.scope("source")
            value = self.value(key.value or Node("name", key, name=key.name), scope)
            self.no_missing_type(value, key)
            self.settled(value, key, "a group key")
            self.table.keys.append((key.name, value))
            self.lines[id(value)] = key.line
            self.names[key.name] = Name(key.name, "role", value)
            self.known.roles.add(key.name)
            self.known.equations[key.name] = value
        self.stated_times = [key.name for key in keys if key.time]
        if split is not None:
            if not self.source.order:
                self.fail(f"`split when` walks the rows in their order, and {self.source.name} has none", split, "give it a `time` or an `order`")
            scope = self.scope("source")
            scope.place = "split"
            self.table.split = self.condition(split, scope)
            self.lines[id(self.table.split)] = split.line

    # The lines of a table

    def body(self, lines: list[Node]) -> None:
        table = self.table
        last_where = max((i for i, line in enumerate(lines) if line.kind == "where"), default=-1)
        for i, line in enumerate(lines):
            local = i <= last_where
            if table.is_group and local and line.kind != "where":
                self.fail("in a group table every `where` stands above the other lines", lines[last_where], "a condition on groups is `having`")
            before = len(self.looks_along)
            getattr(self, "line_" + line.kind)(line, local)
            if (local or line.kind == "role") and len(self.looks_along) > before:
                what = "above a `where`" if local and line.kind != "where" else "in `where`" if line.kind == "where" else f"for the {line.role}"
                self.fail(f"this looks at other rows of the table, and {what} it is not settled yet which rows there are", self.looks_along[before][0],
                          "pick rows of the result with `having`, or make a table of its own first" if line.kind == "where"
                          else "write this line below the last `where`, or make a table of its own first")

    def place(self, local: bool) -> str:
        if self.table.is_group:
            return "source" if local else "group"
        return "source" if local else "line"

    def line_where(self, line: Node, local: bool) -> None:
        scope = self.scope("source")
        value = self.condition(line.value, scope)
        self.table.where.append(value)
        self.lines[id(value)] = line.line
        self.facts |= self.asked(line.value, scope, True)

    def new_name(self, name: str, node: Node) -> None:
        if name in self.names:
            other = self.names[name]
            if name in self.known.roles and self.table.is_group:
                self.fail(f"{name!r} is already a group key", node, "choose another name")
            self.fail(f"{name!r} is defined twice in this table", node, "choose another name")

    def line_let(self, line: Node, local: bool) -> None:
        self.new_name(line.name, line)
        scope = self.scope(self.place(local))
        node = line.value
        if node.kind == "own":
            window = self.own_line(node, scope)
            self.names[line.name] = Name(line.name, "rows", line=window, names=dict(self.names))
        elif node.kind == "rows":
            self.names[line.name] = Name(line.name, "rows", line=self.rows(node, scope))
        elif ref := self.row_ref(node, scope):
            self.names[line.name] = Name(line.name, "row", ref=replace(ref, label=line.name))
        else:
            self.names[line.name] = Name(line.name, "value", self.value(node, scope))

    def line_equation(self, line: Node, local: bool) -> None:
        self.new_name(line.name, line)
        if any(line.name == name for name in self.inherited()):
            self.fail(f"{line.name} is the {self.role_of(line.name)} of this table", line, f"write `{self.role_of(line.name)} {line.name} = …` to replace it")
        value = self.value(line.value, self.scope(self.place(local)))
        self.add_column(line, line.name, value, line.type, line.hindsight)

    def add_column(self, line: Node, name: str, value: Expr, stated: Node | None, marked: bool) -> None:
        if stated is not None:
            wanted = self.checker.type(stated)
            if value.type.optional and not wanted.optional:
                self.fail(f"{name} can be missing, but its type is {wanted}", line, f"write `{wanted}?`, or `… otherwise` a value")
            value = functions.convert(value, wanted, line)
        self.no_missing_type(value, line)
        self.table.equations.append((name, value))
        self.lines[id(value)] = line.line
        self.known.equations[name] = value
        if marked:
            self.known.marked.add(name)
        self.names[name] = Name(name, "column", value)

    def no_missing_type(self, value: Expr, node: Node) -> None:
        if value.type.name == "missing":
            self.fail("this is always missing, so its type must be written", node, "for example `x : int? = missing`")
        self.no_period(value, node)

    def line_keep(self, line: Node, local: bool) -> None:
        table = self.table
        if table.is_group:
            for name in line.names or ():
                if name in self.names:
                    continue  # A group key is always in the result.
                if self.definition(self.source, name, "measure") is None:
                    self.fail(f"{name} has a value for each row of the group", line, f"write for example `{name} = last({name})`; `keep` takes measures here")
                self.add_column(line, name, self.members_measure(name, line, self.scope("group"), None), None, line.hindsight)
            if line.names is None:
                self.fail("`keep all` takes the columns of one row, and this row stands for a group", line)
            return
        if table.kind == "pair":
            self.fail("`keep` is for a table with one source", line, f"write for example `price = {table.aliases[0]}.price`")
        scope = self.scope("source" if local else "line")
        names = line.names
        if names is None:
            self.keeps_all = True
            for name in line.left_out:
                if name not in self.source.columns:
                    self.fail(f"{self.source.name} has no column {name!r}", line)
                if name in self.inherited():
                    self.fail(f"{name} is the {self.role_of(name)} of this table and always in it", line, "to leave it out write `keep only` with the other columns, at the end of the table")
            taken = {*self.names, *self.inherited(), *line.left_out}
            names = [name for name in self.source.result if name not in taken]
        for name in names:
            if name not in self.source.columns:
                self.fail(f"{self.source.name} has no column {name!r}", line, self.similar(name, self.source.columns))
            if name in self.inherited():
                continue  # Always in the result.
            self.new_name(name, line)
            if line.names is None and line.hindsight:
                table.keep_all.add(name)
            self.add_column(line, name, self.source_column(name, scope), None, line.hindsight)

    def line_role(self, line: Node, local: bool) -> None:
        self.new_name(line.name, line)
        if line.hindsight:
            self.fail(f"a {line.role} cannot be marked `hindsight`", line, "write `hindsight table` if the rows depend on later data")
        place = "group" if self.table.is_group else "source"
        value = rewrite(self.value(line.value or Node("name", line, name=line.name), self.scope(place)), self.column_above)
        if line.type is not None:
            value = functions.convert(value, self.checker.type(line.type), line)
        self.no_missing_type(value, line)
        self.settled(value, line, f"the {line.role}")
        if line.role == "time":
            self.checker.check_clock(value.type, line)
            if value.type.optional:
                self.fail("a time cannot be missing", line, "ask `where … is present`, or write `otherwise`")
            if any(role == "time" for role, *_ in self.table.roles):
                self.fail("a table has one time", line)
            self.known.replaced = value
            self.time_line = line.line
        if line.down and line.role != "order":
            self.fail("`down` is for an order", line)
        self.table.roles.append((line.role, line.name, value, line.down))
        self.lines[id(value)] = line.line
        self.known.roles.add(line.name)
        self.known.equations[line.name] = value
        self.names[line.name] = Name(line.name, "role", value)

    def settled(self, value: Expr, node: Node, what: str) -> None:
        if self.looks_at_rows(value):
            self.fail(f"this looks at other rows of the table, and for {what} it is not settled yet which rows there are", node, "make a table of its own first")

    def looks_at_rows(self, value: Expr) -> bool:
        """Whether a value depends on other rows of this table, also by way of the equations above."""
        return any(isinstance(part, Shift) or isinstance(getattr(getattr(part, "picked", part), "line", None), Own)
                   or isinstance(part, Column) and part.row is OWN and part.name in self.known.equations and self.looks_at_rows(self.known.equations[part.name])
                   for part in walk(value))

    stated = None
    stated_line = time_line = 0

    def line_known(self, line: Node, local: bool) -> None:
        if self.stated is not None:
            self.fail("a table has one `known`", line)
        self.stated, self.stated_line = line.value, line.line

    def line_expect(self, line: Node, local: bool) -> None:
        self.table.expects.append((self.condition(line.value, self.scope(self.place(local))), line.line))

    def line_having(self, line: Node, local: bool) -> None:
        scope = self.scope(self.place(False))
        value = self.condition(line.value, scope)
        self.table.having.append(value)
        self.lines[id(value)] = line.line

    def line_sort(self, line: Node, local: bool) -> None:
        for node, down in line.keys:
            value = self.value(node, self.scope(self.place(False)))
            self.no_period(value, node)
            self.table.sort.append((value, down))
            self.lines[id(value)] = line.line

    def line_first(self, line: Node, local: bool) -> None:
        self.table.first = (self.size(line.rows, "int"), line.names)
        self.lines["first"] = line.line
        self.first_node = line

    def line_only(self, line: Node, local: bool) -> None:
        self.only = line

    only = first_node = None

    # Roles (step 4)

    def inherited(self) -> list[str]:
        """Role columns that the source gives to this table, if no line replaces them."""
        table, stated = self.table, {role for role, *_ in self.table.roles}
        if table.kind == "grid":
            return [] if "series" in stated else (self.source.series or self.source.key or [])
        if table.kind != "row":
            return []
        names = [] if "key" in stated else list(self.source.key or [])
        names += [] if "series" in stated else self.source.series
        if "time" not in stated and self.source.clock:
            names.append(self.source.time)
        if "order" not in stated and "time" not in stated or self.source.clock and "order" not in stated:
            names += [name for name, _ in self.source.order[1 if self.source.clock else 0:]]
        return list(dict.fromkeys(names))

    def role_of(self, name: str) -> str:
        source = self.source
        return ("time" if name == source.time else "key" if name in (source.key or []) else "series" if name in source.series else "order")

    def settle_roles(self) -> None:
        table, source = self.table, self.source
        stated: dict[str, list] = {"key": [], "series": [], "time": [], "order": []}
        for role, name, value, down in table.roles:
            stated[role].append((name, value, down))
        table.stated_key = bool(stated["key"])
        inherited = self.inherited()
        for name, node in self.leaned.items():
            if name not in inherited and name not in self.names:
                self.fail(f"{name} is no column of this table, because a line below gives it another {self.role_of(name)}", node,
                          "put that line above this one; then the name means the column of the source")
        for name in inherited:  # They are columns of this table like the stated ones.
            if name in self.names:
                value = self.names[name].expr
                if name in self.known.roles and isinstance(value, Column) and value.row.kind == "source" and value.name == name:
                    continue  # The same column has another role as well.
                self.fail(f"{name} is the {self.role_of(name)} of this table", self.node.header, f"choose another name for the column {name}")
            value = Column(table.source_rows[0], name, self.typed(source.columns[name].type, f"source0.{name}"))
            table.roles.append(("inherited", name, value, False))
            self.known.roles.add(name)
            self.known.equations[name] = value
        if table.kind == "row":
            table.key = list(source.key) if source.key is not None else None
            table.series, table.order, table.clock = list(source.series), list(source.order), source.clock
            table.exactly_one = source.exactly_one and not table.where
        elif table.kind == "grid":
            grid = self.table.columns[table.grid.name]
            table.series = list(source.series or source.key or [])
            if not table.series and not stated["series"]:
                self.fail(f"the points need a series, and {source.name} has neither series nor key", self.node.header, "write a line `series …`")
            table.order = [(table.grid.name, False)]
            table.clock = grid.type if grid.type.name == "instant" or grid.type.zone else None
        elif table.kind == "group":
            self.group_roles()
        elif table.kind == "one":
            table.key, table.exactly_one = [], True
        elif table.kind == "pair":
            table.key = None
        if stated["key"]:
            table.key = [name for name, _, _ in stated["key"]]
        if stated["series"]:
            table.series = [name for name, _, _ in stated["series"]]
        further = [(name, down) for name, _, down in stated["order"]]
        if stated["time"]:
            name, value, _ = stated["time"][0]
            rest = further or (table.order[1:] if table.clock else [])
            table.order, table.clock = [(name, False), *rest], value.type.base
        elif further:
            table.order = [*table.order[:1], *further] if table.clock else further

    def group_roles(self) -> None:
        from .known import key_delay
        table, source = self.table, self.source
        names = [name for name, _ in table.keys]
        if table.split is not None:
            table.key, table.series = None, names
            return
        table.key = names
        first = source.order[0][0] if source.order else None

        def reads_order(value: Expr) -> bool:
            if isinstance(value, Call) and value.name in ("floor_instant", "floor_date", "date_in", "floor_zoned", "floor"):
                return reads_order(value.args[0])
            return isinstance(value, Column) and value.row.kind == "source" and value.name == first

        if source.clock:
            times = [name for name, value in table.keys if key_delay(value, source) is not None]
        else:
            times = [name for name, value in table.keys if first and reads_order(value)]
            times = times or [name for name, value in table.keys if value.type.name in ("instant", "date")]
        chosen = self.stated_times or times
        if len(chosen) > 1:
            self.fail(f"{' and '.join(chosen)} could both be the time of this table", self.node.header, f"write `time {chosen[0]}` in front of one of them")
        if not chosen:
            return
        time = chosen[0]
        value = dict(table.keys)[time]
        if self.stated_times and value.type.optional:
            self.fail("a time cannot be missing", self.node.header, "ask `where … is present`, or write `otherwise`")
        table.series = [name for name in names if name != time]
        table.order = [(time, False)]
        if source.clock and time in times:
            table.clock, table.time_key = value.type.base, time
        elif self.stated_times:
            self.checker.check_clock(value.type, self.node.header)
            table.clock, self.known.replaced, self.time_line = value.type.base, value, self.node.where.line

    def finish(self) -> None:
        table, known = self.table, self.known
        self.settle_roles()
        for node, line in self.by_time:
            walked = line.table if isinstance(line, Rows) else table if isinstance(line, Own) else self.source
            if not walked.clock:
                self.fail(f"a half-life in time needs the time of the rows, and {walked.name} has none", node, "write a line `time …`, or a half-life as a number of rows")
        for node, looked in self.looks_along:
            if isinstance(looked, Own) and looked.way == "within":
                continue
            if not table.order:
                self.fail(f"this goes along the rows of {table.name} in their order, and they have none", node, "write a line `time …` or `order …`")
            if isinstance(looked, Own) and looked.span is not None:
                fits = table.clock and (table.clock.name == "instant") == isinstance(looked.span, int)
                if not fits:
                    self.fail(f"this length does not fit {table.order[0][0]}", node,
                              "a duration such as 5 min goes with an instant, a period such as 5 days with a date, `20 rows` with every order")
        for name, value in [*table.keys, *((name, value) for _, name, value, _ in table.roles)]:
            table.columns[name] = ColumnInfo(name, self.typed(value.type, f"name.{name}"))
        for name, value in table.equations:
            table.columns[name] = ColumnInfo(name, self.typed(value.type, f"name.{name}"), name in known.marked)
        first = [*(table.key or []), *table.series, *(name for name, _ in table.order)]
        table.result = list(dict.fromkeys([*first, *(name for name, _ in table.keys), *(name for role, name, _, _ in table.roles if role != "inherited"),
                                           *(name for name, _ in table.equations)]))
        if not table.result:
            self.fail(f"{table.name} has no columns", self.node.header, "write a line for each column, such as " + (
                "`n = count()`" if table.is_group else f"`x = {table.aliases[0]}.…`" if table.kind == "pair" else "`paid = price * size`, or `keep all` for those of " + table.sources[0].name))
        if table.having or table.first:
            table.exactly_one = False
        if table.first:
            for name in table.first[1]:
                if name not in table.columns:
                    self.fail(f"there is no column {name!r} in this table", self.first_node, self.similar(name, table.columns))
        for value in [*table.where, *(e for _, e in table.keys), table.split, *(e for _, _, e, _ in table.roles), *(e for _, e in table.equations),
                      *table.having, *(e for e, _ in table.sort), *(e for e, _ in table.expects),
                      *((table.grid.begin, table.grid.stop) if table.grid else ())]:
            for part in walk(value) if value is not None else ():
                line = part.line if isinstance(part, Aggregate) else part.picked.line if isinstance(part, (Pick, IsThere)) else None
                if isinstance(line, Rows):
                    self.used.append(line.table)
        table.uses = list(dict.fromkeys(self.used))
        if table.clock and not table.hindsight:
            stated = self.checker.delay(self.stated, table.time) if self.stated is not None else None
            settle(known, table, stated, self.lines, self.time_line, self.stated_line)
        else:
            if known.marked:
                name = next(name for name, _ in table.equations if name in known.marked)
                why = "the whole table is marked" if table.hindsight else "this table has no time, so it has no moment at which it could know too much"
                self.fail(f"{name} needs no `hindsight`: {why}", self.at_line(self.lines[id(known.equations[name])]), "remove the mark")
            if self.stated is not None:
                self.fail("`known` is for a table with a time that is not marked `hindsight`", self.stated)
            table.status = "open" if table.hindsight or any(t.status != "constant" for t in self.used) else "constant"
        if self.only is not None:
            self.keep_only()

    @staticmethod
    def at_line(line: int) -> Node:
        node = Node.__new__(Node)
        node.kind, node.line, node.column = "", line, 3
        return node

    def keep_only(self) -> None:
        table, names = self.table, self.only.names
        for name in names:
            if name not in table.columns:
                self.fail(f"there is no column {name!r} in this table", self.only, self.similar(name, table.columns))
        if len(set(names)) < len(names):
            self.fail("a column stands here twice", self.only)
        table.result = names
        if table.key and not set(table.key) <= set(names):
            table.key, table.hidden_key = None, table.key
        if not {*table.series, *(name for name, _ in table.order)} <= set(names):
            table.walked = table.series, table.order, table.clock
            if table.status == "timed":
                table.status = "open"
            table.series, table.order, table.clock = [], [], None
        table.columns = {name: table.columns[name] for name in names}

    # Names

    @staticmethod
    def similar(name: str, names) -> str | None:
        import difflib
        close = difflib.get_close_matches(name, list(names), 1)
        return f"did you mean {close[0]!r}?" if close else None

    def typed(self, kind: Type, fact: str, facts: frozenset[str] | None = None) -> Type:
        return kind.base if fact in (self.facts if facts is None else facts) else kind

    def source_column(self, name: str, scope: Scope, index: int = 0) -> Column:
        kind = self.typed(self.table.sources[index].columns[name].type, f"source{index}.{name}", scope.facts)
        if scope.place == "member":
            return Column(scope.member, name, kind)
        return Column(self.table.source_rows[index], name, kind)

    def find(self, node: Node, scope: Scope) -> Name | Expr:
        """What a bare name stands for."""
        name, above = node.name, scope.names.get(node.name)
        table = self.table
        constant = node.fallback if "fallback" in node.__dict__ else self.checker.constants.get(name)
        if scope.place == "constant":
            return constant or self.fail(f"there is no constant {name!r} above", node)
        if scope.place in ("definition", "measure"):
            return self.find_in_definition(node, scope, constant)
        of_source = len(table.sources) == 1 and name in self.source.columns
        if scope.place == "member":
            if of_source:
                if above is not None and not self.is_source_key(name):
                    self.fail(f"{name} is a column of {self.source.name} and also a name above", node, f"write `{self.source.name}.{name}` for the column, or rename the other")
                return self.source_column(name, scope)
        if above is not None:
            return self.above(above, scope)
        if len(table.sources) == 1 and name in self.source.definitions and not of_source:
            if scope.place == "group":
                if self.source.definitions[name].kind == "measure":
                    return self.members_measure(name, node, scope, None)
                self.fail(f"{name} has a value for each row of the group", node, f"say which one, for example `last({name})`")
            value = self.defined(self.source_ref(scope), name, node)
            return self.present(value) if value.type.optional and f"source0.{name}" in scope.facts else value
        if scope.place in ("source", "line", "split") and of_source:
            if scope.place == "line" and name in self.inherited():
                self.leaned.setdefault(name, node)
                return Column(OWN, name, self.typed(self.source.columns[name].type, f"source0.{name}", scope.facts))
            return self.source_column(name, scope)
        if constant is not None:
            return constant
        if scope.place == "group" and of_source:
            self.fail(f"{name} has a value for each row of the group", node, f"say which one, for example `last({name})` or `max({name})`")
        if table.kind == "pair":
            for i, source in enumerate(table.sources):
                if name in source.columns:
                    self.fail(f"{name!r} could be of either row", node, f"write `{table.aliases[i]}.{name}`")
        if name in self.tables:
            self.fail(f"{name} is a table", node, f"write `{name}[…]` for one row, `{name} of …` or `{name} as r where …` for many")
        known = {**scope.names, **self.checker.constants}
        if len(table.sources) == 1:
            known |= {**self.source.columns, **self.source.definitions}
        self.fail(f"there is no {name!r} here", node, VALUES.get(name.lower()) or self.similar(name, known))

    def is_source_key(self, name: str) -> bool:
        """Whether a group key is just the column of the source with this name."""
        value = dict(self.table.keys).get(name)
        return isinstance(value, Column) and value.row.kind == "source" and value.name == name

    def above(self, name: Name, scope: Scope) -> Name | Expr:
        if name.kind in ("row", "rows"):
            return name
        kind = self.typed(name.expr.type, f"name.{name.name}", scope.facts)
        if name.kind == "value":
            return name.expr if kind == name.expr.type else self.present(name.expr)
        if scope.place in ("source", "split") and not (self.table.kind == "grid" and name.name == self.table.grid.name):
            return name.expr if kind == name.expr.type else self.present(name.expr)
        return Column(OWN, name.name, kind)

    def column_above(self, e: Expr) -> Expr | None:
        """What a column is made of. A role cannot read the column itself, as all roles are computed before all columns."""
        if isinstance(e, Column) and e.row is OWN and e.name in self.known.equations and e.name not in self.known.roles:
            return rewrite(self.known.equations[e.name], self.column_above)
        return None

    @staticmethod
    def present(expr: Expr) -> Expr:
        """The same value where it is known to be there."""
        return Call("present_value", [expr], expr.type.base)

    # Facts: what is not missing

    def fact(self, node: Node, scope: Scope) -> set[str]:
        """The names of the facts that `node is present` gives."""
        if node.kind == "argument":
            return self.fact(node.value, self.caller(scope))
        if node.kind == "name":
            if node.name in scope.names and not (scope.place == "member" and node.name in self.source.columns):
                kind = scope.names[node.name].kind
                return {f"there.{node.name}"} if kind == "row" else {f"name.{node.name}"} | self.source_fact(node.name, scope)
            return {f"source0.{node.name}"}
        if node.kind == "column" and node.of.kind == "name":
            owner = node.of.name
            if owner in scope.bound:
                return {f"bound{scope.bound[owner].number}.{node.name}"}
            if owner in self.table.aliases:
                return {f"source{self.table.aliases.index(owner)}.{node.name}"}
            if owner in scope.names:
                return {f"there.{owner}", f"row.{owner}.{node.name}"}
            if len(self.table.sources) == 1 and owner == self.source.name:
                return {f"source0.{node.name}"}
        return set()

    @staticmethod
    def source_fact(name: str, scope: Scope) -> set[str]:
        """A role or a kept column that is just the column of the source."""
        expr = scope.names[name].expr
        return {f"source0.{expr.name}"} if isinstance(expr, Column) and expr.row.kind == "source" and expr.row.index == 0 else set()

    def asked(self, node: Node, scope: Scope, positive: bool) -> frozenset[str]:
        """The facts that hold where the condition is true, or not true if `positive` is false."""
        if node.kind == "not":
            return self.asked(node.value, scope, not positive)
        if node.kind == "argument":
            return self.asked(node.value, self.caller(scope), positive)
        if node.kind in ("and", "or"):
            left, right = self.asked(node.left, scope, positive), self.asked(node.right, scope, positive)
            return left | right if (node.kind == "and") == positive else left & right
        if node.kind == ("present" if positive else "missing"):
            return frozenset(self.fact(node.value, scope))
        return frozenset()

    # Rows

    def look_up(self, node: Node) -> TableInfo:
        return self.table_of(node.table)

    def lookup(self, node: Node, scope: Scope) -> Picked:
        table = self.look_up(node)
        if table.key is None:
            self.fail(f"{table.name} has no visible key", node, f"name its rows and say which: `{table.name} as r where …`" if not table.series else f"for its rows in time write `{table.name} of {', '.join(table.series)} …`")
        if len(node.keys) != len(table.key):
            names = ", ".join(table.key) or "none"
            self.fail(f"the key of {table.name} is ({names})", node, f"write {table.name}[{names}]")
        line = Rows(Row("bound", table), table)
        line.keys = [(name, self.key_value(e, table.columns[name].type, table, scope)) for name, e in zip(table.key, node.keys)]
        self.cut(node.cut, line, scope)
        return Picked("key", line)

    def key_value(self, node: Node, wanted: Type, table: TableInfo, scope: Scope) -> Expr:
        value = self.value(node, scope)
        if value.type.name == "missing":
            return Literal(None, wanted.may_miss())
        if value.type.base == wanted.base:
            return value
        if functions.holds(wanted, value.type):
            # A number is compared as it is. One that the column has no room for finds nothing.
            return value if value.type.is_number else functions.convert(value, wanted.may_miss(value.type.optional), node)
        self.fail(f"{table.name} is found by {wanted.base}, and this is {value.type.base}", node)

    def cut(self, parts: list[tuple[str, Node]], line: Rows, scope: Scope) -> None:
        table = line.table
        for op, node in parts:
            value = self.value(node, scope)
            if op == "known":
                if not table.clock or table.status != "timed":
                    self.fail(f"nothing says when a row of {table.name} is known", node)
                if value.type.base != INSTANT:
                    self.fail(f"`known by` compares with an instant, and this is {value.type}", node)
            else:
                if not table.order:
                    self.fail(f"{table.name} has no order that could be cut", node, "name its rows and write a condition: `as r where …`")
                name, down = table.order[0]
                wanted = table.columns[name].type
                if table.clock and value.type.base != wanted.base or not table.clock and not functions.comparable(value.type, wanted):
                    hint = f"write date(…, \"{wanted.zone}\")" if wanted.zone and value.type.base == INSTANT else None
                    self.fail(f"the rows of {table.name} are cut by {name} : {wanted.base}, and this is {value.type.base}", node, hint)
            line.cut.append((op, value))

    def rows(self, node: Node, scope: Scope) -> Rows:
        table = self.look_up(node)
        line = Rows(Row("bound", table), table)
        if node.keys is not None:
            if not table.series:
                self.fail(f"{table.name} has no series", node, f"write `{table.name} as r where …`")
            if len(node.keys) != len(table.series):
                self.fail(f"the series of {table.name} is ({', '.join(table.series)})", node)
            line.keys = [(name, self.key_value(e, table.columns[name].type, table, scope)) for name, e in zip(table.series, node.keys)]
        self.cut(node.cut, line, scope)
        if node.alias:
            if node.alias in scope.names or node.alias in scope.bound or node.alias in self.table.aliases:
                self.fail(f"{node.alias!r} already means something here", node, "choose another name for the row")
        if node.condition is not None:
            inner = replace(scope, bound={**scope.bound, node.alias: line.row})
            line.condition = self.condition(node.condition, inner)
        if node.last:
            if not table.order:
                self.fail(f"{table.name} has no order, so it has no last rows", node)
            line.last = (self.size(node.last[0], "int"), node.last[1])
        return line

    def size(self, node: Node, *kinds: str):
        """The value of a number or a length that stands in the text, or behind the name of a constant."""
        value = self.value(node, Scope("constant", {}, frozenset()))
        if any(isinstance(part, Parameter) for part in walk(value)):
            self.fail("the value of a program's parameter is known only when it runs, and this is needed to check it", node,
                      "write a constant, or make this a table or a function with a parameter")
        if not isinstance(value, Literal) or value.type.name not in kinds:
            wanted = "a whole number" if kinds == ("int",) else "a length of time"
            self.fail(f"expected {wanted} that is known when the program is checked", node, "write it out, or name it with a `let` in the first column")
        if value.type.name == "int" and value.value < 1:
            self.fail("a number of rows is at least 1", node)
        if value.type.name == "duration" and value.value < 0:
            self.fail("this length of time is less than nothing", node)
        return value.value

    def own_line(self, node: Node, scope: Scope) -> Own:
        """A window over the table that is being made, from a call or from `… of this`."""
        if scope.place not in ("line", "group"):
            where = {"member": "inside an aggregate over the members of a group", "constant": "in a constant"}.get(scope.place)
            if where:
                self.fail(f"a window cannot stand {where}", node)
        row = Row("bound")
        if node.within is not None:
            line = Own(row, "within", within=[self.value(e, scope) for e in node.within])
        else:
            window = node.window
            span = self.size(window.span, "duration", "period") if window.span is not None else None
            if span in (0, (0, 0)):
                self.fail("a window needs a length", window.span)
            rows = self.size(window.rows, "int") if window.rows is not None else None
            line = Own(row, window.way, rows=rows, span=span, full=window.full)
        self.looks_along.append((node, line))
        return line

    def row_ref(self, node: Node, scope: Scope) -> RowRef | None:
        """The one row that an expression stands for, if it stands for a row."""
        if node.kind == "argument":
            return self.row_ref(node.value, self.caller(scope))
        if node.kind == "lookup":
            return self.picked_ref(self.lookup(node, scope))
        if node.kind == "name":
            return self.named_row(node, scope)
        if node.kind == "column":
            owner = self.row_ref(node.of, scope)
            if owner is None or owner.table is None or self.definition(owner.table, node.name, "row") is None:
                return None
            return self.defined_row(owner, node.name)
        if node.kind == "call" and node.function in ("first", "last", "single") and len(node.arguments) == 1:
            line, names = self.many(node.arguments[0], scope)
            if line is None:
                return None
            if node.window or node.within is not None or node.distinct or node.options or node.down:
                self.fail(f"{node.function} of rows takes only `where`", node)
            condition = None
            if node.condition is not None:
                condition = self.condition(node.condition, self.walking(node.arguments[0], line, names, scope))
            if node.function in ("first", "last") and isinstance(line, Rows) and not line.table.order:
                self.fail(f"{line.table.name} has no order, so it has no {node.function} row", node,
                          "`single` takes the only one, `arg_max` the one with the largest value")
            return self.picked_ref(Picked(node.function, line, condition), names)
        return None

    def picked_ref(self, picked: Picked, names: dict[str, Name] | None = None, there: bool = False) -> RowRef:
        row = picked.line.row
        if isinstance(picked.line, Own):
            return RowRef(None, lambda name, node: self.at_row(row, name, names, node), [picked], there)
        return RowRef(picked.line.table, self.reader(row), [picked], there)

    def reader(self, row: Row, facts: frozenset[str] = frozenset()) -> Callable[[str, Node], Expr]:
        return lambda name, node: Column(row, name, self.typed(row.table.columns[name].type, f"bound{row.number}.{name}", facts))

    def named_row(self, node: Node, scope: Scope) -> RowRef | None:
        name, table = node.name, self.table
        if name in scope.bound:
            row = scope.bound[name]
            return RowRef(row.table, self.reader(row, scope.facts))
        if scope.place in ("definition", "measure"):
            if scope.ref is not None and self.definition(scope.ref.table, name, "row") is not None:
                return self.defined_row(replace(scope.ref, picks=[]), name)
        elif name in table.aliases:
            return self.source_ref(scope, table.aliases.index(name))
        elif (above := scope.names.get(name)) and above.kind == "row":
            return above.ref
        elif len(table.sources) == 1 and self.is_source(name) and scope.place != "constant" and not (above and above.kind == "rows"):
            return self.source_ref(scope)  # Also below a column of this name: a value has no columns.
        elif above:
            return None
        elif len(table.sources) == 1 and scope.place != "constant":
            if self.definition(self.source, name, "row") is not None:
                if scope.place == "group":
                    self.fail(f"{name} is another row for each row of the group", node, f"use it inside an aggregate, for example last({name}.…)")
                return self.defined_row(self.source_ref(scope), name)
        other = getattr(node, "info", None) or self.tables.get(name)
        if other is not None and other.key == []:
            return self.picked_ref(Picked("key", Rows(Row("bound", other), other), never_misses=other.exactly_one), there=other.exactly_one)
        return None

    def is_source(self, name: str) -> bool:
        """Whether a name means the source of this table. In a message the source can have another name, if two files use the same."""
        return self.tables[name] is self.source if name in self.tables else name == self.source.name

    def source_ref(self, scope: Scope, index: int = 0) -> RowRef:
        def read(name: str, node: Node) -> Expr:
            if scope.place == "group":
                self.fail(f"{name} has a value for each row of the group", node, f"say which one, for example `last({name})`")
            return self.source_column(name, scope, index)
        return RowRef(self.table.sources[index], read)

    # Definitions

    @staticmethod
    def definition(table: TableInfo | None, name: str, kind: str) -> Definition | None:
        found = table.definitions.get(name) if table is not None else None
        return found if found is not None and found.kind == kind else None

    def inside(self, ref: RowRef) -> Scope:
        return Scope("definition", {}, frozenset(), ref=replace(ref, picks=[]))

    def defined(self, ref: RowRef, name: str, node: Node) -> Expr:
        """The value of a `define` for a row, not counting whether the row is there."""
        definition = ref.table.definitions[name]
        if definition.kind == "measure":
            self.fail(f"{name} already aggregates many rows of {ref.table.name}, and here is only one", node,
                      f"use it for a group, in `each group of {ref.table.name} by …`, or for rows named with `let`")
        if definition.kind == "row":
            self.fail(f"{name} is a row", node, f"name one of its columns: `{name}.…`")
        return self.value(definition.node.value, self.inside(ref))

    def defined_row(self, ref: RowRef, name: str) -> RowRef:
        inner = self.row_ref(ref.table.definitions[name].node.value, self.inside(ref))
        return replace(inner, picks=[*ref.picks, *inner.picks], there=ref.there and inner.there, label="")

    def find_in_definition(self, node: Node, scope: Scope, constant: Expr | None) -> Expr:
        name = node.name
        table = scope.ref.table if scope.ref is not None else scope.measure.table
        found = table.definitions.get(name)
        if scope.place == "definition":
            if name in table.columns:
                return scope.ref.read(name, node)
            if found is not None and found.kind == "measure" and scope.measure is not None:
                self.fail(f"{name} already aggregates the rows of {table.name}", node,
                          f"use it by itself; an aggregate of {name} would count its total once for each row")
            if found is not None:
                return self.defined(scope.ref, name, node)
        else:
            if found is not None and found.kind == "measure":
                return self.written_out(table, name, node, scope)
            if name in table.columns or found is not None:
                self.fail(f"{name} has a value for each row, and a measure is for many rows", node, f"use an aggregate, for example `sum({name})` or `last({name})`")
        if constant is not None:
            return constant
        self.fail(f"there is no {name!r} in {table.name}", node, self.similar(name, {**table.columns, **table.definitions}))

    def measured(self, measured: Measured, name: str, node: Node) -> Expr:
        return self.written_out(measured.table, name, node, Scope("measure", {}, frozenset(), measure=measured))

    def written_out(self, table: TableInfo, name: str, node: Node, scope: Scope) -> Expr:
        if (id(table), name) in self.expanding:
            self.fail(f"{name} is made from itself", node, "a measure can use the measures above it")
        self.expanding.add((id(table), name))
        try:
            return self.value(table.definitions[name].node.value, scope)
        finally:
            self.expanding.discard((id(table), name))

    def members_measure(self, name: str, node: Node, scope: Scope, condition: Node | None) -> Expr:
        """A measure of the members of a group."""
        def member(row: Row) -> Scope:
            return replace(scope, place="member", member=row, facts=self.facts)
        guard = (lambda row: self.condition(condition, member(row))) if condition is not None else None
        return self.measured(Measured(self.source, lambda: Members(Row("bound", self.source)),
                                      lambda row: lambda column, at: self.source_column(column, member(row)), guard), name, node)

    def rows_measure(self, owner: Node, name: str, node: Node, scope: Scope, condition: Node | None) -> Expr | None:
        """A measure of many rows that have a name, such as `runup.vwap`."""
        line, names = self.many(owner, scope)
        if line is None:
            return None
        table = line.table if isinstance(line, Rows) else self.source if len(self.table.sources) == 1 and not self.table.is_group else None
        if self.definition(table, name, "measure") is None:
            return None
        guard = None
        if condition is not None:
            guard = lambda row: self.condition(condition, self.walking(owner, replace_row(line, row) if isinstance(line, Own) else line, names, scope))
        if isinstance(line, Rows):
            return self.measured(Measured(table, lambda: line, lambda row: self.reader(row), guard), name, node)
        return self.measured(Measured(table, lambda: replace_row(line), lambda row: lambda column, at: self.at_row(row, column, names, at), guard), name, node)

    def define(self, table: TableInfo, nodes: list[Node]) -> None:
        """Checks the definitions at the end of a table."""
        for node in nodes:
            name = node.name
            if name in table.columns or name in table.definitions:
                self.fail(f"{table.name} already has {name!r}", node, "choose another name")
            body = self.checker.bind(node.value)
            row = Row("bound", table)
            self.looks_along = []
            reads: set[str] = set()

            def read(column: str, at: Node) -> Expr:
                reads.add(column)
                return Column(row, column, table.columns[column].type)

            definition = Definition(name, "measure" if node.kind == "measure" else "value", Node(node.kind, node, name=name, value=body), reads)
            if node.kind == "measure":
                table.definitions[name] = definition
                try:
                    self.measured(Measured(table, lambda: Members(row), lambda _: read), name, node)
                except SanchoError:
                    del table.definitions[name]
                    raise
            else:
                ref = RowRef(table, read)
                if self.row_ref(body, self.inside(ref)) is not None:
                    definition.kind = "row"
                else:
                    value = self.value(body, self.inside(ref))
                    self.no_missing_type(value, node)
                table.definitions[name] = definition

    def inherit_definitions(self) -> None:
        """`keep all` passes on the definitions whose columns are all still there and the same."""
        if self.table.kind != "row" or not self.keeps_all or self.only is not None:
            return
        table = self.table
        same = {name for name, value in [*((name, value) for _, name, value, _ in table.roles), *table.equations]
                if isinstance(value, Column) and value.row.kind == "source" and value.name == name}
        for name, definition in self.source.definitions.items():
            if definition.reads <= same and name not in table.columns:
                table.definitions[name] = definition

    def caller(self, scope: Scope) -> Scope:
        """Where an argument of a table with parameters stands: it sees the columns of the source and no name of the body."""
        return replace(scope, names={}, bound={}, walked={})

    def value_argument(self, node: Node, scope: Scope) -> Expr:
        return self.value(node.value, scope if scope.place in ("constant", "definition", "measure") else self.caller(scope))

    def many(self, node: Node, scope: Scope) -> tuple[Line | None, dict[str, Name] | None]:
        """The rows that an expression stands for, if it stands for many."""
        if node.kind == "rows":
            return self.rows(node, scope), None
        if node.kind == "name" and node.name in scope.names and scope.names[node.name].kind == "rows":
            name = scope.names[node.name]
            return replace_row(name.line) if isinstance(name.line, Own) else name.line, name.names if isinstance(name.line, Own) else None
        return None, None

    def walking(self, node: Node, line: Line, names: dict[str, Name] | None, scope: Scope) -> Scope:
        key = node.name if node.kind == "name" else f"@{node.line}.{node.column}"
        return replace(scope, walked={**scope.walked, key: (line.row, names)})

    # Expressions

    def condition(self, node: Node, scope: Scope) -> Expr:
        value = self.value(node, scope)
        if value.type.base != BOOL:
            self.fail(f"a condition is true or false, and this is {value.type}", node)
        return value

    def value(self, node: Node, scope: Scope) -> Expr:
        value = getattr(self, "value_" + node.kind)(node, scope)
        for part in value.parts():
            self.no_period(part, node)
        return self.computed(value)

    def no_period(self, value: Expr, node: Node) -> None:
        if value.type.name == "period":
            self.fail("a period is no value", node, "add it to a date")

    @staticmethod
    def computed(value: Expr) -> Expr:
        """What is made of constants alone, such as 2 * 5 min, is a constant too. An error stays one for the rows that ask for it."""
        if not isinstance(value, Call) or not value.args or not all(isinstance(arg, Literal) for arg in value.args):
            return value
        from .data import RunError
        from .reference import Current, Reference
        try:
            result = Reference(Checked({}, {}, {}), {}).value(value, Current([]), {})
        except RunError:
            return value
        return value if result is None else Literal(result, value.type.may_miss(False))

    def value_literal(self, node: Node, scope: Scope) -> Expr:
        kind, text = node.type, node.text.replace("_", "") if node.type in ("int", "decimal", "float") else node.text
        if kind == "int":
            if int(text) >= 2**63:
                self.fail("this number does not fit an int", node, f"write {text}.0 for a decimal")
            return Literal(int(text), INT)
        if kind == "decimal":
            value = Decimal(text)
            scale = len(text.partition(".")[2])
            digits = max(len(text.replace(".", "").lstrip("0")), scale, 1)
            if digits > 38:
                self.fail("a decimal has at most 38 digits", node)
            return Literal(value, Type("decimal", digits, scale))
        if kind == "float":
            return Literal(float(text), FLOAT)
        if kind == "text":
            return Literal(re.sub(r'\\(.)', lambda m: "\n" if m[1] == "n" else m[1], text[1:-1]), TEXT)
        if kind == "bool":
            return Literal(text == "true", BOOL)
        if kind == "missing":
            return Literal(None, MISSING)
        if kind == "duration":
            if node.value >= 2**63:
                self.fail("this length of time does not fit a duration", node, "the longest one has about 292 years")
            return Literal(node.value, DURATION)
        if kind == "period":
            return Literal(node.value, PERIOD)
        try:
            return self.time_literal(kind, text)
        except ValueError:
            self.fail(f"there is no {kind} {text}", node)

    @staticmethod
    def time_literal(kind: str, text: str) -> Expr:
        def clock(value: str) -> int:
            parts = value.split(":")
            whole, _, digits = (parts[2] if len(parts) > 2 else "0").partition(".")
            hours, minutes, seconds = int(parts[0]), int(parts[1]), int(whole)
            if hours > 23 or minutes > 59 or seconds > 59 or len(digits) > 9:
                raise ValueError
            return (hours * 3600 + minutes * 60 + seconds) * 10**9 + int(digits.ljust(9, "0"))

        if kind == "clock":
            return Literal(clock(text), TIME)
        if kind == "date":
            return Literal(day_of(datetime.date.fromisoformat(text)), DATE)
        match = re.fullmatch(r"(.*)T([^Z+-]*)(Z|([+-])(..):(..))", text)
        shift = 0 if match[3] == "Z" else (int(match[5]) * 60 + int(match[6])) * (1 if match[4] == "+" else -1)
        value = (day_of(datetime.date.fromisoformat(match[1])) * 86_400 - shift * 60) * 10**9 + clock(match[2])
        if not -2**63 <= value < 2**63:
            raise ValueError
        return Literal(value, INSTANT)

    def value_name(self, node: Node, scope: Scope) -> Expr:
        found = self.find(node, scope)
        if isinstance(found, Name):
            if found.kind == "row":
                self.fail(f"{node.name} is a row", node, f"name one of its columns: `{node.name}.…`")
            self.fail(f"{node.name} stands for many rows", node, f"use an aggregate, for example `mean({node.name}.…)` or `count({node.name})`")
        return found

    def value_bound(self, node: Node, scope: Scope) -> Expr:
        return node.value

    def value_constant(self, node: Node, scope: Scope) -> Expr:
        return self.find(node, scope)

    def value_lookup(self, node: Node, scope: Scope) -> Expr:
        self.fail(f"{node.table}[…] is a row", node, f"name one of its columns: `{node.table}[…].…`, or ask `is present`")

    def value_rows(self, node: Node, scope: Scope) -> Expr:
        self.fail(f"this stands for many rows of {node.table}", node, "use an aggregate, or `first`, `last`, `single`, `exists`")

    def value_own(self, node: Node, scope: Scope) -> Expr:
        self.fail("this stands for many rows", node, "give it a name with `let`")

    def value_column(self, node: Node, scope: Scope) -> Expr:
        owner, name = node.of, node.name
        key = owner.name if owner.kind == "name" else f"@{owner.line}.{owner.column}"
        if key in scope.walked:
            if node.condition is None and not (owner.kind == "name" and self.is_measure_of(scope.names.get(owner.name), name)):
                return self.walked_column(node, *scope.walked[key], scope)
        measure = self.rows_measure(owner, name, node, scope, node.condition) if owner.kind in ("name", "rows") else None
        if measure is not None:
            if key in scope.walked:
                self.fail(f"{name} already aggregates these rows", node, f"use it by itself: `{owner.name if owner.kind == 'name' else '…'}.{name}`")
            return measure
        if node.condition is not None:
            self.fail(f"{name} is no measure, so it takes no `where`", node)
        if owner.kind == "rows":
            self.fail("this stands for many rows", node, "use an aggregate around it")
        ref = self.row_ref(owner, scope)
        if ref is not None:
            return self.read(ref, name, node, scope)
        if owner.kind == "name":
            above = scope.names.get(owner.name)
            if above is not None and above.kind == "rows":
                self.fail(f"{owner.name}.{name} has many values", node, f"use an aggregate, for example `mean({owner.name}.{name})`")
            if above is None and owner.name in self.tables:
                self.fail(f"{owner.name} has many rows", node, f"write `{owner.name}[…].{name}` for one of them")
            self.find(owner, scope)
        self.fail("only a row has columns", node)

    def is_measure_of(self, rows: Name | None, name: str) -> bool:
        if rows is None or rows.kind != "rows":
            return False
        table = rows.line.table if isinstance(rows.line, Rows) else self.source
        return self.definition(table, name, "measure") is not None

    def read(self, ref: RowRef, name: str, node: Node, scope: Scope) -> Expr:
        """A column or definition of a row, missing if one of the rows on the way to it is."""
        if ref.table is None or name in ref.table.columns:
            value = ref.read(name, node)
        elif name in ref.table.definitions:
            value = self.defined(ref, name, node)
        else:
            self.fail(f"{ref.table.name} has no column {name!r}", node, self.similar(name, {**ref.table.columns, **ref.table.definitions}))
        there = ref.there or f"there.{ref.label}" in scope.facts and bool(ref.label)
        optional = value.type.optional or bool(ref.picks) and not there
        if ref.label and f"row.{ref.label}.{name}" in scope.facts:
            optional = False
        for picked in reversed(ref.picks):
            value = Pick(picked, value, value.type.may_miss(optional))
        return value

    def walked_column(self, node: Node, row: Row, names: dict[str, Name] | None, scope: Scope) -> Expr:
        if names is None:
            return self.read(RowRef(row.table, self.reader(row, scope.facts)), node.name, node, scope)
        return self.at_row(row, node.name, names, node)

    def at_row(self, row: Row, name: str, names: dict[str, Name], node: Node) -> Expr:
        """A name as it is in a walked row of this table."""
        place = "group" if self.table.is_group else "line"
        inner = Scope(place, names, self.facts)
        value = self.value_name(Node("name", node, name=name), inner)
        return AtRow(row, value, value.type)

    def value_compare(self, node: Node, scope: Scope) -> Expr:
        return self.compare(node.op, self.value(node.left, scope), self.value(node.right, scope), node)

    def compare(self, op: str, left: Expr, right: Expr, node: Node) -> Expr:
        if "missing" in (left.type.name, right.type.name):
            self.fail("nothing equals missing", node, "ask `is missing` or `is present`")
        functions.need_comparable(left.type, right.type, node)
        return Call(op, [left, right], BOOL.may_miss(left.type.optional or right.type.optional))

    def value_same(self, node: Node, scope: Scope) -> Expr:
        left, right = self.value(node.left, scope), self.value(node.right, scope)
        if "missing" not in (left.type.name, right.type.name):
            functions.need_comparable(left.type, right.type, node)
        return Call("same", [left, right], BOOL)

    def value_between(self, node: Node, scope: Scope) -> Expr:
        value = self.value(node.value, scope)
        parts = []
        if node.lower:
            parts.append(self.compare(">=" if node.lower[0] == "from" else ">", value, self.value(node.lower[1], scope), node))
        if node.upper:
            parts.append(self.compare("<=" if node.upper[0] == "through" else "<", value, self.value(node.upper[1], scope), node))
        return parts[0] if len(parts) == 1 else Call("and", parts, BOOL.may_miss(any(p.type.optional for p in parts)))

    def value_and(self, node: Node, scope: Scope) -> Expr:
        left = self.condition(node.left, scope)
        right = self.condition(node.right, replace(scope, facts=scope.facts | self.asked(node.left, scope, node.kind == "and")))
        return Call(node.kind, [left, right], BOOL.may_miss(left.type.optional or right.type.optional))

    value_or = value_and

    def value_not(self, node: Node, scope: Scope) -> Expr:
        value = self.condition(node.value, scope)
        return Call("not", [value], value.type)

    def value_missing(self, node: Node, scope: Scope) -> Expr:
        ref = self.row_ref(node.value, scope)
        if ref is not None:
            if not ref.picks:
                self.fail("this row is always there", node, "ask for one of its columns")
            there: Expr = IsThere(ref.picks[-1])
            for picked in reversed(ref.picks[:-1]):
                there = Call("otherwise", [Pick(picked, there, BOOL.may_miss()), Literal(False, BOOL)], BOOL)
            return Call("not", [there], BOOL) if node.kind == "missing" else there
        line, _ = self.many(node.value, scope)
        if line is not None:
            self.fail("this stands for many rows", node, "write `exists(…)`")
        value = self.value(node.value, scope)
        self.no_period(value, node)
        missing = Call("is_missing", [value], BOOL)
        return missing if node.kind == "missing" else Call("not", [missing], BOOL)

    value_present = value_missing

    def value_in(self, node: Node, scope: Scope) -> Expr:
        value = self.value(node.value, scope)
        members = [self.value(member, scope) for member in node.members]
        for member, where in zip(members, node.members):
            if member.type.name != "missing":
                functions.need_comparable(value.type, member.type, where)
        optional = value.type.optional or any(member.type.optional for member in members)
        return Call("in", [value, *members], BOOL.may_miss(optional))

    def value_like(self, node: Node, scope: Scope) -> Expr:
        value, pattern = self.value(node.value, scope), self.value(node.pattern, scope)
        for part, where in ((value, node.value), (pattern, node.pattern)):
            if part.type.base != TEXT:
                self.fail(f"`like` compares texts, and this is {part.type}", where)
        return Call("like", [value, pattern], BOOL.may_miss(value.type.optional or pattern.type.optional))

    def value_if(self, node: Node, scope: Scope) -> Expr:
        condition = self.condition(node.condition, scope)
        if condition.type.optional:
            self.fail("this condition can be missing, and then neither side is right", node.condition,
                      "write `(…) otherwise false`, or ask `is missing` first")
        yes = self.value(node.yes, replace(scope, facts=scope.facts | self.asked(node.condition, scope, True)))
        no = self.value(node.no, replace(scope, facts=scope.facts | self.asked(node.condition, scope, False)))
        yes, no = functions.to_common([yes, no], node)
        return Call("if", [condition, yes, no], yes.type.may_miss(yes.type.optional or no.type.optional))

    def value_otherwise(self, node: Node, scope: Scope) -> Expr:
        left, right = functions.to_common([self.value(node.left, scope), self.value(node.right, scope)], node)
        if not left.type.optional:
            self.fail("this is never missing, so `otherwise` has nothing to do", node, "remove it")
        return Call("otherwise", [left, right], left.type.may_miss(right.type.optional))

    def value_minus(self, node: Node, scope: Scope) -> Expr:
        if node.value.kind == "literal" and node.value.type == "int" and int(node.value.text.replace("_", "")) == 2**63:
            return Literal(-2**63, INT)  # The least int, whose counterpart is none.
        if node.value.kind == "literal" and node.value.type == "duration" and node.value.value == 2**63:
            return Literal(-2**63, DURATION)
        value = self.value(node.value, scope)
        if value.type.name == "period":
            self.fail("a period cannot be negative", node, "subtract it from a date")
        if not value.type.is_number and value.type.name != "duration":
            self.fail(f"{value.type} has no negative", node)
        if isinstance(value, Literal) and value.value != -2**63:  # The least int has no counterpart, and that is an error where it is asked for.
            # A Decimal of Python rounds a minus to 28 digits.
            return Literal(value.value.copy_negate() if isinstance(value.value, Decimal) else -value.value, value.type)
        return Call("negate", [value], value.type)

    def value_arithmetic(self, node: Node, scope: Scope) -> Expr:
        return functions.arithmetic(node.op, self.value(node.left, scope), self.value(node.right, scope), node)

    # Calls

    def value_call(self, node: Node, scope: Scope) -> Expr:
        name = node.function
        if name in ("prior", "next"):
            return self.shift(node, scope)
        if name in functions.AGGREGATES:
            return self.aggregate(node, scope)
        if len(self.table.sources) == 1 and self.definition(self.source, name, "measure") is not None and scope.place == "group":
            if node.arguments or node.window or node.within is not None:
                self.fail(f"{name} is a measure and takes only `where`", node, f"for example {name}(where …)")
            return self.members_measure(name, node, scope, node.condition)
        if name not in functions.FUNCTIONS:
            word = name.lower()
            hint = OTHER_FUNCTIONS.get(word) or (word if word in functions.ALL or word == "not" else None)
            self.fail(f"there is no function {name!r}", node, f"write `{hint}`" if hint else self.similar(word, functions.ALL))
        if node.window or node.within is not None or node.condition or node.distinct or node.down:
            self.fail(f"{name} takes values, not many rows", node)
        if node.options:
            self.fail(f"{name} has no option {next(iter(node.options))!r}", node)
        return functions.FUNCTIONS[name](self, name, node, [self.value(argument, scope) for argument in node.arguments])

    def shift(self, node: Node, scope: Scope) -> Expr:
        name = node.function
        if scope.place == "split" and name == "next":
            self.fail("`split when` looks only at the row before", node, "write prior(…)")
        if scope.place in ("definition", "measure"):
            self.fail("a definition does not look at the rows next to its own", node, "make a column of it, or a function")
        if scope.place not in ("line", "group", "split"):
            if scope.place != "source":
                self.fail(f"{name} looks along the rows of this table and cannot stand here", node)
        if node.window or node.within is not None or node.condition or node.distinct or node.options or not 1 <= len(node.arguments) <= 2:
            self.fail(f"{name} takes a value and a number of rows", node, f"for example {name}(close) or {name}(close, 5)")
        count = 1
        if len(node.arguments) == 2:
            number = node.arguments[1]
            count = self.size(number, "int")
        facts = self.facts if scope.place != "split" else self.facts
        value = self.value(node.arguments[0], replace(scope, facts=facts))
        shifted = Shift(value, count if name == "prior" else -count, value.type.may_miss())
        if scope.place != "split":
            self.looks_along.append((node, shifted))
        return shifted

    def walked_rows(self, node: Node, scope: Scope) -> dict[str, Node]:
        """The many rows whose columns the arguments of an aggregate name."""
        found: dict[str, Node] = {}

        def visit(part):
            if isinstance(part, Node):
                if part.kind == "argument":
                    return
                if part.kind == "column" and part.of.kind == "rows":
                    found[f"@{part.of.line}.{part.of.column}"] = part.of
                    return
                if part.kind == "column" and part.of.kind == "name":
                    name = scope.names.get(part.of.name)
                    if name is not None and name.kind == "rows":
                        found[part.of.name] = part.of
                    return
                if part.kind == "call" and part.function in functions.AGGREGATES:
                    return
                for value in part.__dict__.values():
                    visit(value)
            elif isinstance(part, (list, tuple)):
                for value in part:
                    visit(value)

        visit(node.arguments)
        visit(list(node.options.values()))
        visit(node.condition)
        return found

    def aggregate(self, node: Node, scope: Scope) -> Expr:
        name, arguments = node.function, node.arguments
        if scope.place == "constant":
            self.fail(f"{name} needs rows", node)
        if len(arguments) == 1 and not node.options and node.window is None and node.within is None:
            line, names = self.many(arguments[0], scope)
            if line is not None:
                return self.of_rows(node, line, names, scope)
        if name in ("exists", "single"):
            self.fail(f"{name} takes rows of a table", node, f"for example {name}(orders as o where o.custkey == custkey)")
        if scope.place in ("definition", "measure") and (node.window or node.within is not None):
            self.fail("a definition does not look at the rows next to its own", node, "make a column of it, or a function")
        if node.window or node.within is not None:
            line = self.own_line(node, scope)
            inner, walks = replace(scope, facts=self.facts, walked={}), True
        elif walked := self.walked_rows(node, scope):
            if len(walked) > 1:
                self.fail(f"{' and '.join(k for k in walked if k[0] != '@') or 'these'} are different rows, and {name} walks one of them", node,
                          "aggregate each by itself")
            rows = next(iter(walked.values()))
            line, names = self.many(rows, scope)
            inner, walks = self.walking(rows, line, names, scope), False
        elif scope.place == "measure":
            line = scope.measure.line()
            ref = RowRef(scope.measure.table, scope.measure.read(line.row))
            inner, walks = Scope("definition", {}, frozenset(), ref=ref, measure=scope.measure), False
        elif self.table.is_group and scope.place in ("group", "member"):
            line = Members(Row("bound", self.source))
            inner, walks = replace(scope, place="member", member=line.row, facts=self.facts), False
        else:
            if scope.place == "definition":
                self.fail(f"{name} needs many rows, and a `define` is for one", node, "write `measure` instead of `define`" if scope.measure is None else None)
            hint = {"source": f"compare with rows of another table, or make a table of its own with {name}",
                    }.get(scope.place, f"for example {name}(last 20 rows of …), {name}(history of …), {name}(… within …) or {name}(trades of sym …)")
            if name in ("min", "max") and len(arguments) > 1:
                hint = f"for values of one row write `{'least' if name == 'min' else 'greatest'}(a, b)`"
            if len(arguments) == 1 and arguments[0].kind == "name" and arguments[0].name in self.tables:
                hint = f"write `{arguments[0].name} of …` for a series, or `{arguments[0].name} as r where …`"
            self.fail(f"{name} needs many rows", node, hint)
        condition = None
        if node.condition is not None:
            condition = self.condition(node.condition, inner)
            inner = replace(inner, facts=inner.facts | self.asked(node.condition, inner, True))
        if scope.place == "measure" and scope.measure.guard is not None and inner.place == "definition":
            guard = scope.measure.guard(line.row)
            condition = guard if condition is None else Call("and", [guard, condition], BOOL.may_miss(guard.type.optional or condition.type.optional))
        args = [self.value(argument, inner) for argument in arguments]
        options = {key: self.value(value, inner) for key, value in node.options.items()}
        if isinstance(line, Members):
            self.differs(node, line, args, options, condition)
        return self.make_aggregate(node, line, args, options, condition, walks)

    def differs(self, node: Node, line: Members, args: list[Expr], options: dict[str, Expr], condition: Expr | None) -> None:
        """Refuses an aggregate of a value that is the same for all members of the group: `n / sum(n)` would be 1 / n. [D16]"""
        def one_value(e: Expr) -> bool:
            read = [part for part in walk(e) if not isinstance(part, (Literal, Parameter, Call))]
            return bool(read) and not any(isinstance(part, Column) and part.row is line.row for part in read)

        for given, e in [*zip(node.arguments, args), *((node.options[key], e) for key, e in options.items())]:
            if one_value(e):
                named = given.kind == "name"
                here, all_groups = f"write {f'`{given.name}`' if named else 'the value itself'}", f"`{node.function}({given.name if named else '…'} within all)`"
                self.fail(f"{given.name if named else 'this'} has one value for the whole group, and {node.function} takes a value of each of its rows", given,
                          f"{here}: there is only one group" if self.table.kind == "one" else f"for this group {here}, and for all groups together {all_groups}")
        if condition is not None and not args and one_value(condition):
            self.fail("this is the same for all rows of the group, so either all of them count or none", node.condition,
                      "to count groups, make a second table: `table c: one group of …` with `count(where …)`")

    def of_rows(self, node: Node, line: Line, names: dict[str, Name] | None, scope: Scope) -> Expr:
        """count, exists, first, last and single of rows, and not of values."""
        name = node.function
        condition = None
        if node.condition is not None:
            condition = self.condition(node.condition, self.walking(node.arguments[0], line, names, scope))
        if name == "exists":
            return IsThere(Picked("first", line, condition))
        if name == "count":
            full = isinstance(line, (Own, Rows)) and self.is_full(line)
            return self.simplify(Aggregate("count", line, [], INT.may_miss(full), condition))
        if name in ("first", "last", "single"):
            self.fail(f"{name}(…) is a row", node, f"name one of its columns: `{name}(…).…`")
        self.fail(f"{name} takes values", node, "name a column of the rows")

    @staticmethod
    def is_full(line: Line) -> bool:
        return isinstance(line, Own) and line.full or isinstance(line, Rows) and line.last is not None and line.last[1]

    def make_aggregate(self, node: Node, line: Line, args: list[Expr], options: dict[str, Expr], condition: Expr | None, walks: bool) -> Expr:
        name = node.function
        kind, options, never = functions.aggregate(self, name, node, args, options)
        optional = not never
        if never is None:  # Missing only if no value takes part.
            all_members = isinstance(line, Members) and self.table.kind == "group" and condition is None
            optional = not all_members or any(arg.type.optional for arg in args)
        if self.is_full(line):
            optional = True
        if name in ("rank", "place"):
            optional = args[0].type.optional or condition is not None or self.is_full(line)
        result = Aggregate(name, line, args, kind.may_miss(optional), condition, walks, node.distinct, node.down, options)
        result = self.simplify(result)
        if name in ("rank", "place"):
            holds = isinstance(result.line, Own) and result.walks and result.line.way != "next"
            if not holds:
                self.fail(f"{name} says where this row stands among rows of this table", node, f"for example {name}(gain within date)")
        if name == "decayed_mean" and options["by_time"]:
            self.by_time.append((node, line))
        if node.distinct and (len(args) != 1 or name in ("rank", "place", "first", "last", "decayed_mean")):
            self.fail(f"`distinct` does not go with {name}" if len(args) == 1 else "`distinct` is for one argument", node,
                      "it is for results that do not depend on an order, such as count and sum" if len(args) == 1 else None)
        return result

    @staticmethod
    def simplify(aggregate: Aggregate) -> Aggregate:
        """An aggregate over named rows of this table that reads nothing else walks them."""
        if aggregate.walks or not isinstance(aggregate.line, Own):
            return aggregate
        row = aggregate.line.row

        def inside(expr: Expr) -> Expr | None:
            if isinstance(expr, AtRow):
                return expr.value if expr.row is row else None
            if isinstance(expr, (Literal, Parameter)):
                return expr
            if isinstance(expr, Call):
                args = [inside(arg) for arg in expr.args]
                return None if any(arg is None for arg in args) else Call(expr.name, args, expr.type, expr.detail)
            return None

        args = [inside(arg) for arg in aggregate.args]
        condition = inside(aggregate.condition) if aggregate.condition else None
        if any(arg is None for arg in args) or aggregate.condition is not None and condition is None:
            return aggregate
        return replace(aggregate, args=args, condition=condition, walks=True)


def replace_row(line: Own, row: Row | None = None) -> Own:
    """The same window, walked by another aggregate."""
    return Own(row or Row("bound"), line.way, line.rows, line.span, line.full, line.within)
