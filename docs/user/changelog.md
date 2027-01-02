---
title: Changelog
description: Release history for Quixote
---

# Changelog

All notable changes to Quixote, grouped by release. 0.2.0 is the first release
published to PyPI.

## 0.10.1

<small>2027-01-02</small>

The new program `quixote` runs SQL and Sancho from a terminal, without Python. The Python package is half as large. SQL can join each row with the nearest
one in time. With little memory, queries use all their threads in most cases where only one of them worked. Joins of tables in memory take less time, and
`count(DISTINCT)` of numbers takes about half the time and memory. Almost all that 0.9.0 made slower is repaired: [the table below](#repaired-0101) has it.

0.10.1 is the first release of 0.10. 0.10.0 was never published, because some counts of different texts were slower in it than in 0.9.0, and we found that only
after its tag.

**When you upgrade**

- **If you have run `python -m quixote.adbc install`, run it again after the upgrade,** on Linux, macOS and Windows. The package has the engine only once
  now, so the file that other programs look for as the driver has another name. Until you do, they say that they cannot load it, and [the
  guide](adbc.md#other-adbc-tools) shows that error. Python programs need nothing, and `quixote.adbc.driver_path()` gives the new file (#1597, #1685).
- **A query with far too little memory ends with its error.** Since 0.6.0, some could go on for ever instead, with one thread at 100 % and also after a
  cancel. That needed a part that several readers share, such as `WITH … AS MATERIALIZED`, and a limit that ran out at one certain moment (#1703).
- **Fewer errors.** A query that failed because a number or a time did not fit can have an answer now, if a join does not need that row and no longer reads
  it (#1605, #1617, #1709). No answer changes by that.
- **Programs with several open results:** if they hold so much memory that a new query has no room, it fails after 30 seconds without any read, and the
  error says what to do. And reading on in an open result can wait for queries that run. In rare cases it then gets less memory than it had at first, and a
  later read fails with an error that says so. For a program with a thread for each result, nothing changes (#1742).
- **Some things hold more memory than before:** a copy of a Parquet file, sorts of tables in very many tiny pieces, and tables made from Parquet files. A
  session also keeps up to 64 MiB for the files that it has read. [The last section](#disappoint-0101) has the numbers.

### The program `quixote` { #command-0101 }

- **`quixote "SELECT count(*) FROM 'trips/*.parquet'"`** runs a query in a terminal or a script. The program is one file for Linux, macOS or Windows, and
  needs no Python. [Each release](https://github.com/kenn-io/quixote/releases/latest) has it from now on. It runs statements and files with SQL or Sancho,
  one after the other in one session, and writes the rows as a table, as CSV or as one JSON object for each row. On a machine with 128 threads, `SELECT 1`
  takes 19 ms from start to end, and 45 ms through Python (#1693, #1723).
- **The Python package has the same program as a command.** Try it without an installation: `uvx quixote-engine "SELECT 42 AS answer"` (#1723).
- **`--time`** tells how many seconds each statement took (#1723).

[Command line](command.md) says how to get it and what it can do.

### New in SQL { #sql-0101 }

- **`ASOF JOIN`** gives each row the last one of another table at or before its time, or the next one, such as the quote that was valid at each trade:
  `FROM trades t ASOF LEFT JOIN quotes q ON t.sym = q.sym AND t.ts >= q.ts`. `USING (sym, ts)` is the short form, and a further condition `q.ts >= t.ts -
  INTERVAL 5 MINUTE` says how old the row may be. The common forms of DuckDB work, and it takes as long as `asof_join` in Python. A time that is a
  floating-point number, such as seconds since 1970, is an error that says what to write. [The guide](sql.md#the-nearest-row-in-time) has more examples,
  and lists what else differs from DuckDB (#1683).
- **`COPY … (BLOOM_FILTER_COLUMNS (id))`** writes Bloom filters for columns of whole numbers, texts or binary data. A later search with `=` or `IN` then
  skips the parts of the file that cannot have the value. Python and C++ can do it, too. Without the option, files are as before (#1608).

### New in Python { #python-0101 }

- **Methods that other libraries have, too:** `q.head()`, `q.with_columns(total=col("fare") + col("tip"))`, `q.drop("tip")` and `col("fare").between(10,
  20)`. `select()` and `agg()` also take the name of an output as a keyword, as in `q.select(total=…)`, and `sort()` takes a `SortKey` for each column,
  such as `qe.SortKey("fare", descending=True)` (#1735).
- **Errors say what to write instead** for `select("*")`, `sort("-fare")`, `qe.count()` and `col("shop.name")`, and a join of columns with different types
  names the column and both types (#1735).

### New in C++ { #cpp-0101 }

- **`Database`** lets several sessions share tables and views in memory. `Database::Make(runtime)` makes one, and `db->Connect()` a session of it (#1718).
- **A table that your program provides** can hear which times a query needs (#1691) and which floating-point numbers (#1697), and not only which whole
  numbers and dates. So it can leave out what lies outside. It also hears the keys of a `LEFT JOIN` of a few rows with it (#1605).
- **The libraries compile for 32-bit targets** such as WebAssembly. Nothing tests them there yet (#1677, #1726).

### Faster { #faster-0101 }

Each change was measured against the code right before it, mostly on workstations that others used too.

- **With little memory,** less than about 64 MiB for each thread, mostly one thread worked and the others waited for it. Now all of them work. To compute a
  text from a Parquet file with a million rows takes 13 and not 101 ms with 16 threads and 256 MiB (#1672). The same holds below joins and `UNION ALL`
  (#1696), and for the side of a join that stays in memory, where it takes a third to a half of the time (#1722). A stream of 370 MB with 64 threads and
  128 MiB takes 0.4 and not 1.5 seconds, and a fourteenth of the processor time (#1684). `ORDER BY … LIMIT 10000` over a file with large pages takes 0.03
  and not 0.6 seconds with 128 MiB (#1610). With only a few MiB, texts from Parquet files take about a quarter of the time with 16 threads: 29 and not 135
  ms in an example with 8 MiB (#1727).
- **A copy of a Parquet file,** `COPY (SELECT * FROM 'a.parquet') TO 'b.parquet'`, took two to ten times as long with some limits than with others. Now it
  is fast with all from 64 MiB for each thread on: 8 million rows with 32 threads and 2 GiB take 61 and not 599 ms (#1667).
- **Joins of tables in memory.** `few JOIN many` with a range of times takes 0.05 and not 0.6 seconds, whichever table comes first (#1595). A join no
  longer gets up to five times as slow because its hash table is nearly full, and all of TPC-H with 10 GB takes 15 % less processor time with one thread
  and 14 % with four (#1704). Tables in many small pieces, as PyArrow often has them, are sorted and joined up to 17 times as fast (#1598). A join that
  needs only the key of a table whose keys are in order, such as the numbers of customers, no longer copies them: with 16 million customers it takes 5 and
  not 125 MiB (#1740).
- **The order of joins** is chosen better. Joins with a subquery that has `DISTINCT`, `GROUP BY` or `UNION ALL` could begin with the worst one. An example
  with three tables of 12,000 rows takes 4 ms and not 2.4 seconds (#1641). A small table now mostly comes before a middling one (#1601), and a subquery
  over one year of many is no longer taken for nearly empty (#1676).
- **Joins with Parquet files.** A `LEFT JOIN` of a few rows reads only the parts of the large file that can match: 1.9 and not 70 ms for a thousand rows
  and 20 million (#1605). Keys of two integer types, such as `INTEGER` in the file and `BIGINT` from pandas, filter the file as equal types do. A year of
  taxi trips joined with one zone takes 38 % less time, and a month that is sorted by the zone 74 % less (#1695).
- **`count(DISTINCT x)` of large columns of numbers** takes about half the processor time or less (#1678). In ClickBench, queries 4 and 8 take about half of
  it, and queries 5 and 9, which count texts or have other aggregates beside, about a fifth less.
- **`count(DISTINCT x)` of texts** takes less time in most cases, with few different ones as with many. 10 million rows with 200,000 different texts of 60
  letters take 0.28 and not 0.48 seconds with four threads (#1814). It writes to the directory for temporary files only if the texts of a column do not fit
  into memory. With 2 million different ones, four threads and a limit of 256 MiB, that takes 0.4 and not 9.8 seconds (#1806).
  [A few cases](#disappoint-0101) take longer.
- **Large groupings by text that do not fit into memory** are written to disk by all threads, from 32 MiB for each on. Below 128 MiB one thread did it
  alone. With 8 threads and a limit of 1,000 MiB, 12 million texts take 1.2 and not 3.0 seconds. This is the work of
  [@deepyaman](https://github.com/deepyaman), thank you (#1662).
- **Tables made from Parquet files,** as with `CREATE TABLE … AS SELECT`, remember which texts are equal if the file says so. With 16 threads and 5 million
  rows, a `GROUP BY` of two long texts takes 3.3 and not 26 ms, and `count(DISTINCT)` of one 1.5 and not 11 (#1633).
- **A few rows against a long time series.** `window_join`, `asof_join` and `ASOF JOIN` read only the times and keys that the few rows need: 3,600 rows of
  one hour against 20 million of eight months take 19 and not 112 ms in memory, and 10 and not 157 ms from a Parquet file with statistics. From the file,
  that takes 6 and not 968 MB of memory (#1617). SQL joins with a range of times do so as well: 6 and not 166 ms from such a file, and 7 and not 87 in
  memory (#1709). `WHERE t.sym = 'A'` filters both tables of an as-of join or a window join that match by `sym`. With ten of 50 symbols, that takes half of
  the processor time (#1710). A distance such as `abs(q.ts - t.ts) <= 5000000000` between times from `generate_series()` and those of a long table is as
  fast as `BETWEEN`: 35 ms and not 1.4 seconds for 1,000 times and 4 million rows (#1731). With left rows in no order against a long history, a window join
  takes 0.8 and not 1.5 seconds in our example, and medians gain most (#1604).
- **The next query over the same Parquet files** in a session starts sooner, also if a view or `read_parquet(…)` names them: planning takes 2.0 and not 7.5
  ms over 58 files of taxi trips, and 2.5 and not 6.2 over the 100 files of ClickBench. The session still checks each file for changes.
  [@chicagobuss](https://github.com/chicagobuss) found and measured this, thank you (#1673). If the files of a folder have different columns, the first
  query is planned in 23 to 63 % less time (#1711).
- **Files that are sorted by the column of the filter** take up to 40 % less time with many threads (#1675).
- **`LIKE 'abc%z'`** skips the parts of a file that cannot have a match, as `LIKE 'abc%'` does: an example takes 2.7 and not 13.9 ms (#1730). So do `LIKE …
  ESCAPE` and regular expressions that begin with `^`, as in `regexp_matches(key, '^evt_049_')` (#1736). The report is by
  [@chicagobuss](https://github.com/chicagobuss), too.
- **`LEFT JOIN r … WHERE r.k IS NULL`** is as fast as `NOT EXISTS`, which means the same. With 20 rows for each key and 8 threads, an example takes 16 and
  not 53 ms from files, and 19 and not 37 ms in memory. The idea is from [@chicagobuss](https://github.com/chicagobuss) (#1757).
- **On a Mac,** files that pandas wrote take up to 13 % less time if they are in memory, and a query over 1,000 small files 20 to 27 % less (#1732).
- **The first start after a boot,** or in a new container, takes 11 to 16 % less time with the packages for Linux. They read half as much of the library
  from the disk (#1699). For the new program on Linux, the same order of its code saves 22 to 27 %: a query over four small files takes 165 and not 226 ms
  (#1743). On a machine with 64 cores, each start is a millisecond faster (#1663).
- **Small registered tables with categories** take only as many threads as they have work for. A `GROUP BY` over 100,000 rows takes 0.5 and not 0.8 ms with
  32 threads (#1688).

### Repaired { #repaired-0101 }

**What the notes of 0.9.0 name as slower than 0.8.0,** and what was found later:

| | 0.8.0 | Before | Now | |
|---|---:|---:|---:|---|
| `SELECT upper(d)` over a table with categories, 16 threads, 256 MiB | 6 ms | 62 ms | 6 ms | #1672 |
| `SELECT *` over the same | 0.2 ms | 9 to 23 ms | 2.5 ms | #1672 |
| `LEFT JOIN u ON upper(t.d) = u.k`, the same | 24 ms | 76 ms | 15 ms | #1696 |
| `UNION ALL` of `d` and `upper(d)`, grouped, the same | 20 ms | 94 ms | 23 ms | #1696 |
| A sort above `EXISTS` on a category, 32 threads, 6 MiB | 27 ms | 2,780 ms | 85 ms | #1682 |
| `SELECT i, d, e … ORDER BY v, i LIMIT 40` with categories, 16 threads, 64 MiB | 1.6 ms | 5.6 ms | 2.0 ms | #1614, #1670 |
| `LIMIT 45000 OFFSET 300000` over pieces of 100 rows, 60 MiB | 0.10 s | 3.80 s | 0.12 s | #1665 |
| To write three rows into a Parquet file, 128 threads | 0.7 ms | 2.6 ms | 0.6 ms | #1713 |
| Memory of ClickBench query 8 over a tenth of the files | 77 MiB | 176 MiB | 54 MiB | #1678 |

Each row is from one pull request. "Before" is the code right before it, which had some of the other repairs already.

- **With more than 32 cores,** a query over files with thousands of row groups started 10 to 50 ms late in 0.9.0, because Quixote went through the
  statistics of all of them first. Now it looks at 256 at most. All of TPC-H at 100 GB, written with Python's methods, takes 5.0 and not 5.35 seconds with
  64 threads on a quiet dual 64-core EPYC 7763 host (#1791).
- **Queries over Parquet files that were refused with many threads,** although the limit was enough. A sort of 2 million rows from a file of PyArrow, with
  16 threads, worked with 16 MiB and failed with 48 to 128. Now it works with all of them (#1801).
- **A program can keep many results or ADBC cursors open** and read them in any order, also with one thread. Before, three or four of them made the next
  query wait for ever, even `SELECT 1` (#1742).
- **Queries that failed by chance with little memory:** a join above a sort that goes to disk (#1694), and writing a Parquet file with a few KiB for each
  thread (#1721).
- **Parquet files of Impala 1.2** with columns of few different values could not be read ("truncated Parquet packed run"). Thanks to
  [@andrewwowens](https://github.com/andrewwowens) for the report and the bytes in it (#1733).
- **Four errors name their real reason.** `write_parquet(path, row_group_rows=1000)`, for example, now says that `page_rows` has to be smaller, too
  (#1744).
- **In Sancho, a row whose range is empty** no longer ends the program with the error of a row from before that range (#1689).
- **In ADBC, a `DROP TABLE` that was cancelled** could drop the table all the same (#1718).

### Less memory and smaller packages { #memory-0101 }

- **The Python package is half as large,** to download and on the disk: 9.2 and not 17.5 MB on Linux with x86-64, 8.3 and not 15.8 on Linux with ARM, 6.6
  and not 12.5 on macOS, and 7.6 and not 14.3 on Windows (#1597, #1685).
- **`count(DISTINCT x)`** needs about half the memory for numbers. 100 million user numbers of ClickBench take 200 and not 532 MiB with 16 threads (#1678).
- **`ORDER BY … LIMIT` with something computed from a category** keeps only its rows, and not the texts of all rows around them. The first 1,000 of 2
  million rows take 13 MiB with one thread and 161 with 16, and took more than 600. Such a query needed a limit of 1 GiB, and now works from 2 MiB on
  (#1719).
- **Queries that read Parquet files and then sort, join or group** have more of their memory for that, because a scan gives its memory back once it has
  read everything. An as-of join of 40 columns with four threads, tried 1,000 times with limits from 400 to 1,350 KiB, was refused 55 times before, and now
  not once (#1738, #1751).
- **Columns with lists in Parquet files** can be read with little memory also by many threads. An example with 800,000 rows works with 24 MiB, as with one
  thread. With 8 threads and more it needed 192 (#1702).
- **`kept_memory_limit=0`** gives the memory back after each query. It left it to the C library before, which kept it: after a join of 5 million rows, a
  process holds 11 and not 254 MB (#1611).

### What can disappoint { #disappoint-0101 }

- **`count(DISTINCT x)` of values that come round in the same order,** such as readings of devices that report in turn, takes longer than in 0.9.0 in a few
  cases. With 4 million rows, 40,000 different texts and 8 threads take up to 86 and not 52 ms, 200,000 long texts and two threads up to 0.34 and not 0.19
  seconds, and a million different numbers and one thread 0.14 and not 0.10. Most other counts of such values take less time than in 0.9.0, and so do values
  in no order (#1814).
- **`count(DISTINCT x)` of long texts with a limit of a few MiB for each thread** takes up to 1.4 times as long as in 0.9.0 if they do not fit and go to disk,
  and up to 2.5 times if they come round in the same order. With four threads, a limit of 16 MiB and 4 million rows of 60 letters, 2 million different
  texts in no order take 4.3 and not 3.1 seconds, and 200,000 in turn 5.9 and not 2.4. With 64 MiB they are not slower. A later release will repair this
  (#1772).
- **Without a directory for temporary files, `count(DISTINCT x)` of many long texts can be refused in some runs** with a limit of about 10 to 20 MiB for each
  thread, where 0.9.0 always answered: 200,000 different texts of 60 letters with four threads and 64 MiB, for example. With less memory it works more often
  than in 0.9.0, and with more than 20 MiB for each thread it was never refused in our tests. Run it again, or give it more memory. A later release will
  repair this (#1823).
- **Many `count(DISTINCT …)` side by side that go to disk need many open files.** 40 of them in one query can need more than the 256 that macOS lets a process
  open by default, and then the query fails with "Too many open files". `ulimit -n 2048` in the shell before the start of the program helps (#1818).
- **Many `count(DISTINCT …)` side by side over columns with large dictionaries** can take about three times as long as in 0.9.0 with little memory, in rare
  cases more, or be refused. 50 of them over 60,000 rows and columns with 250,000 different values, with four threads, 64 MiB and a directory for temporary
  files, take 4.0 and not 1.3 seconds. 70 of them with two threads and 32 MiB are refused. With 256 MiB, both are as fast as in 0.9.0. A later release will
  repair this.
- **With a small memory limit, fewer threads read a Parquet file at once,** so that the query is not refused. Most sorts get faster by that. A `GROUP BY` with
  16 threads and 16 MiB takes 130 and not 71 ms, and a sum with 64 MiB 9 and not 6 (#1801).
- **`count(DISTINCT x)` of numbers that do not fit into memory** can take longer than in 0.9.0 if half of the rows share a few values and the others have one
  of their own: 3 million rows with 4 threads and a limit of 6 MiB take 0.48 and not 0.33 seconds (#1774).
- **A copy of a Parquet file holds more memory** where it is faster now: with 32 threads and a limit of 2 to 4 GiB, 234 and not 27 MiB for three short
  columns, and up to about 1 GiB for 1 GiB of texts (#1667).
- **A sort or join of a table in very many small pieces** copies them into larger ones, and can hold up to twice the memory for it. It does so only if the
  copies fit into a quarter of what the query may take (#1598).
- **Tables made from Parquet files or from categories take up to a tenth more memory,** because they keep the numbers of their texts: 247 and not 227 MiB
  in an example (#1633).
- **A caller who takes the rows of a stream slowly** leaves more of them waiting: up to 60 of 256 MiB with 16 threads, and not 29 (#1672).
- **Large groupings by text on disk** take more processor time, 7.5 and not 6.3 seconds in the example above. And one very long text among millions of
  short ones needs a little more memory: with 2 threads and 128 MiB, it may take 37 % of the limit and not 44 % (#1662).
- **On a Mac, a search for one value** can take longer: ClickBench query 19 over ten files 4.3 and not 3.6 ms with 8 threads (#1732).
- **Short queries with `kept_memory_limit=0`** take up to twice as long, because each gets its memory from the system again (#1611).
- **Lists in Parquet files** with just enough memory for all threads are read by fewer of them now. With 8 threads and 64 MiB, two examples take 1.8 and
  not 1.0 ms, and 8.9 and not 5.0 (#1702).
- **A few joins get a worse order than before.** Of 5,760 random ones, 32 take more than one and a half times the work, and the worst 8.8 times. All
  together take at most a fifth of the work (#1641).
- **A filter on a sorted file without a page index,** as PyArrow writes it if nobody asks for one, takes 7 to 20 % more processor time. With 8 threads it
  gets 13 to 26 % faster for that. With 4, one of two examples takes 5.7 and not 5.2 ms (#1675).
- **`count(DISTINCT x)` by a key with one group for 64 rows** takes longer with 64 threads if all pairs are different: 182 and not 111 ms for 20 million
  rows (#1678).
- **Groupings by text with several threads and little memory** can write to the directory for temporary files although all would fit, as in 0.9.0. With
  1,000 texts, 3 million rows, 16 threads and a limit of 24 MiB, that takes 0.56 seconds, and 0.06 in 0.8.0. More memory avoids it (#1659).
- **A sort that also computes a text from a category,** as in `SELECT upper(d), i FROM t ORDER BY i` over a registered table, takes about 1.5 times as long
  as in 0.8.0: 45 and not 30 ms for a million rows with 8 threads. In 0.9.0 it was twice as long as in 0.8.0.
- **Two points from the [notes of 0.9.0](#disappoint-090) are left.** `SELECT *` of a registered table with categories writes the texts out for each query:
  a million rows with 16 threads take 2.5 ms, and 0.2 in 0.8.0. And a `GROUP BY` of a text computed from a category takes up to a third longer than in
  0.8.0 with one to four threads (#1256).
- **With 8 to 32 threads, a few groupings and joins that compute from a category** need a limit of 4 to 9 MiB, where 0.8.0 managed with 2 to 3.

## 0.9.0

<small>2027-01-01</small>

Python reads the rows of a result without another package. Joins over times, joins on columns with few different values, and lists of different values take
a small part of the time. Sorts, joins and groupings need less memory, and a sort that does not quite fit goes to disk only in part. Arrow tables with
repeated texts, such as the categories of pandas and Polars, are registered at once and keep their short form. Programs in Sancho know a month as soon as
it has ended. **Two kinds of programs in Sancho have to change: look at the list below first.**

**When you upgrade**

- **In Sancho, a table by week, month, quarter or year is known when its period has ended** in its time zone, and not some hours or days later. So the same
  program can find a newer month than before. In return, a program that looks further than the shortest length of its period, such as
  `through month + 30 days`, is refused, and the message says what to write (#1554).
- **In Sancho, comparing a value with itself is an error,** as in `count(last 30 s of size where size > size)`. Until now that gave 0 or all rows without a
  word. The message says how to ask the question. To ask whether a value is there, write `x is present` and not `x == x` (#1413).
- **On a machine with more than 32 cores,** a query takes at most one thread for each core, and a small one fewer. In sum that is faster: ClickBench takes
  10 % less time on 128 cores, and TPC-H with 100 GB 21 % less. Four of 97 queries there take more than 3 % longer, TPC-H 19 the most with 13 %. The first
  query of a process can take 1 to 3 ms longer on such a machine, because Quixote counts the cores (#1589). `max_contexts` still sets an exact number
  (#1371).
- **Fewer errors.** A filter outside of a subquery drops its rows before the subquery computes a value for them, also above a `UNION`, a `GROUP BY` or a
  `DISTINCT`. So a cast that fails only in rows that you do not want no longer ends the query. [What you can rely on](semantics.md) has the details
  (#1574). And `a JOIN b ON a.id + 1 = b.id` gave an error if one `a.id` was the largest `BIGINT`. Now such a row has no partner (#1524).
- **A single text that is larger than the memory limit of a query** is an error now also where only something computed from it is wanted, as in
  `SELECT i, octet_length(d) FROM t ORDER BY i LIMIT 1`. To return or to change such a text has always needed the memory (#1590).
- **A registered table keeps the short form of repeated texts,** such as the categories of pandas and Polars. So a query that returns all of them, such as
  `SELECT * FROM t`, now writes them out itself. That takes time, 5 ms for a million rows and 17 with a limit of 256 MiB, and it needs the memory for the
  texts. With a small `query_memory_limit` it can be refused where it worked. Use `stream()` or a higher limit (#1484). With little memory,
  [some other queries](#disappoint-090) take longer, too.
- **On Linux, the dump of a crashed program leaves out the memory that Quixote reserves,** and with it most rows of its queries. Small blocks and the data
  of your own program can still be in it, so treat a dump as before. In return the program ends at once. Until now that took minutes on some systems
  (#1536).

### New in Python { #python-090 }

- **`result.rows()`** gives the rows as a list of tuples of Python values, and `stream.rows()` gives them one after the other. Neither needs PyArrow,
  Polars or another package. A short script that prints ten rows ends about 30 ms sooner than with PyArrow (#1572).
- **Tables without any value can be read,** such as `pandas.DataFrame(columns=["a", "b"])` on a day without rows. `SELECT count(*)` and joins work. A query
  that asks for such a column gets an error that names it (#1580).

### New in Sancho { #sancho-090 }

- **`any(…)`, `every(…)` and `count(distinct …)`** work wherever `count` does (#1568).
- **An optional column may be empty.** A column without any value fits every input type with a `?`, whatever pandas, Polars or PyArrow made of it (#1560).
- **One odd row of other data does not stop a program.** In `sum(near.size * near.size)` a product of whole numbers that does not fit is an error only in a
  row that is picked, as in SQL (#1585).
- **`==` between floating-point numbers** of two tables, as in "how many quotes had exactly this price", takes milliseconds and not seconds (#1446).
- **Moments at the very beginning of the calendar,** in the year 1677, no longer end a program with an error (#1549).

### Faster { #faster-090 }

Each change was measured against the code right before it, mostly on workstations that others used too.

- **Joins with a range of times, numbers or dates.** They use the order of the values in more forms, such as `a.i - b.i BETWEEN 0 AND 5` and
  `abs(a.price - b.price) < 0.5` (#1501, #1520). A condition that needs only one of the two tables is tested once for each row and not for each pair
  (#1504).
- **Joins on columns with few different values,** such as a country or a flag, could take a hundred times as long because of one more condition (#1548,
  #1566). Correlated subqueries such as `(SELECT price FROM ref WHERE ref.id = t.id)` take a third to two thirds of the time (#1468). Joins with small
  tables are faster where some rows have no partner (#1443, #1451, #1466, #1532), and groupings by a name from a small table are 1.4 to 5.7 times as fast
  (#1509, #1528). The smaller table goes into memory also if the key has a `coalesce`, `greatest` or `nullif`: 12 rows joined with 100 million take 13 MB
  and not 2.8 GB (#1512).
- **Groupings.** `list(DISTINCT x)` and `string_agg(DISTINCT x, ',')` take milliseconds and not seconds with few different values in large groups (#1571).
  Top lists of very many groups, groupings by three and four keys, and groupings by short texts take less time, some of them two thirds less (#1474, #1493,
  #1508, #1544, #1559). Grouped `min` and `max` of numbers are up to 5 times as fast if most rows have the same key (#1438).
- **Arrow tables with a dictionary,** such as categorical columns, keep it in `session.register()`. To register 5 million rows takes 3 ms and not 291
  (#1484). Filters, lengths, joins, groupings and sorts read the numbers of the dictionary, and write the texts out only for the rows that stay (#1419,
  #1444, #1523, #1576, #1587, #1590, #1599).
- **Totals without a `GROUP BY`** take up to half the time with many threads (#1550). A filter below a join is 1.7 to 3.9 times as fast over a table of
  many small pieces, such as `CREATE TABLE … AS SELECT` makes (#1534). `WHERE t.ts >= (SELECT max(ts) - INTERVAL 7 DAY FROM trips)` skips what it can also
  in the smaller table of a join (#1476).
- **Parquet files.** They are written with all threads, which takes a third of the time with 16 threads (#1420). On Linux, a scan asks the disk only for
  the bytes that it needs: the first runs of ClickBench read 28.6 and not 34.2 GB (#1439, #1471). It stops as soon as a `LIMIT` has enough rows (#1447,
  #1496). All threads work also on a file with a few large row groups (#1429, #1459, #1479), and below a `UNION ALL` (#1455). `min` and `max` of a `DOUBLE`
  come from the metadata if the file says that there is no NaN (#1442, #1456, #1481). Conditions on converted columns in a view, such as seconds as a
  `BIGINT`, skip what they can (#1432, #1452). So does `ORDER BY` such a column with a `LIMIT` (#1592). A search with `=` or `IN` uses the Bloom filters of
  a file, if it has any, and skips what cannot have the value (#1586).
- **What the `WHERE` has computed is not computed again for the result,** as in `SELECT lower(name) … WHERE lower(name) LIKE 'a%'` over tables in memory
  (#1588).
- **Filters such as `name >= 'M'` or `BETWEEN 'A' AND 'Z'`** on texts in memory need an eighth to a quarter of the work (#1583).
  `ORDER BY … LIMIT 10 OFFSET 10000` costs what `LIMIT 10010` does (#1526). Recursive queries with many small rounds mostly take about a third of the time
  with 16 threads (#1425, #1437). With a directory for temporary files, `SELECT * … ORDER BY … LIMIT 10` reads the other columns only for the ten rows, as
  it does without one (#1542).

### Less memory and smaller packages { #memory-090 }

- **A sort that just misses its memory writes only the rows that come last** to the directory for temporary files, and not all of them (#1533). A large
  `LIMIT` with a little too little memory and no directory for temporary files took up to a minute. Now it takes as long as with enough memory, and works
  with half as much (#1519). `ORDER BY … LIMIT` over a Parquet file whose pages fill most of the memory takes less than a second and not 23 (#1564). Runs
  on disk are sorted by all threads (#1464).
- **Joins with a range go to disk** like other joins, and mostly take two to four times as long there and not a thousand times (#1482, #1499, #1517).
- **Medians, quantiles and lists of numbers by group** stay in memory as long as there is room (#1538, #1557). Counts of different values of many small
  groups need a quarter to two thirds of the memory if there is no directory for temporary files (#1547). Without one, a `WITH` whose rows do not fit is
  computed once for each reader, and no longer refused (#1473).
- **Quixote keeps no more freed memory than the system has left,** so that several programs on one machine do not push each other out (#1433).
- **Smaller packages.** The download is 8 % smaller on Linux, 4 % on a Mac and 2 % on Windows (#1584).

### Repaired { #repaired-090 }

- **Queries that failed at random with little memory,** although the limit was enough: reading and writing Parquet files (#1478, #1491, #1507), a join of
  two `count(DISTINCT)` over one stream (#1522), sums of decimals with `HAVING` and a directory for temporary files (#1552), as-of joins on disk (#1531).
- **A recursive query could stand still** until the caller took the next rows, although threads were free. No rows were lost (#1530).
- **A long text that very many rows of an Arrow table repeat** ended with "byte offsets overflow" (#1495).

### What can disappoint { #disappoint-090 }

**Registered tables with categories take longer where a query needs the text of every row,** to return it or to compute from it. They behave like a Parquet
file there now. In 0.8.0 the texts were written out at registration, which took about 80 ms for a million rows. Now that takes less than 1 ms, and each
such query writes them out. With less than about 64 MiB of memory for each thread, the threads also wait for their turn, as they always have over a Parquet
file. A million rows with 16 threads, in milliseconds:

| Query | 0.8.0 | 0.9.0, limit of 256 MiB | 0.9.0, no limit |
|---|---:|---:|---:|
| `SELECT *` | 0.3 | 17 | 5 |
| `SELECT upper(d)` | 10 | 67 | 10 |
| `LEFT JOIN u ON upper(t.d) = u.k` | 17 | 82 | 14 |
| `UNION ALL` of `d` and `upper(d)`, grouped | 16 | 97 | 19 |

A higher `query_memory_limit` or fewer threads help: with 1 GiB, 16 threads take as long as without a limit. Or register the table with plain texts, and
all is as in 0.8.0: `table.set_column(0, "d", table["d"].cast("string"))`. A `GROUP BY` of a computed text takes up to a third longer with one to four
threads (#1484, #1657, to be repaired with #1256).

- **A sort above `EXISTS` on a category** takes a hundred times as long with many threads and very little memory: 300,000 rows take 3 to 6 seconds and not
  0.03, with 32 threads and 6 MiB. With 16 threads it takes 0.15 seconds. With 8 threads, or with enough memory, it takes about as long as before (#1256).
- **`ORDER BY` something computed from a category, with a `LIMIT`,** can need a few MiB more than before if there is no directory for temporary files. That
  matters only with limits of up to about 16 MiB (#1657).
- **A filter on the key of a grouping whose values can fail** is tested for each row and not for each group. Mostly that is faster. In the worst case that
  we found it costs 2.3 times the work (#1574).
- **Counts of different values beside the `min` or `max` of a text** take 1.2 to 1.4 times as long in a few cases, mostly with 64 threads and more (#1547).
- **`ORDER BY … LIMIT n OFFSET m` with large numbers** over a table in very many tiny pieces is slower if there is little memory and no directory for
  temporary files, and can be refused where it worked. With 900,000 rows in pieces of 100 and a limit of 60 MiB, `LIMIT 45000 OFFSET 300000` takes about 3
  seconds and not 0.1 to 0.2. Pieces of 1,000 rows, more memory or a directory for temporary files avoid it (#1526).
- **The matches of a row can come in another order** after a join with a range that goes to disk, if the query does not ask for one (#1482).
- **Writing a small Parquet file** wakes all threads. With 128 threads, three rows take 1.8 and not 0.6 ms, and 10,000 rows 3.5 and not 1.4. With 32
  threads, three rows take up to 0.2 ms longer, and with 16 as long as before. From about a million rows on, writing is 2 to 5 times as fast (#1420).
- **Some groupings with very many groups hold more memory,** mostly 15 to 45 %, and most of them take less work for it. The most that we found is
  ClickBench query 8 over 12 files, with 163 and not 66 MiB (#1474, #1493).
- **A few things need a little more:** some medians 10 % more memory (#1538). With 512 MiB, writing a Parquet file with 50 columns takes about 0.5 and not
  0.42 seconds (#1507).

## 0.8.0

<small>2026-12-31</small>

SQL can subtract two times, work with the elements of a list, and read files of one table whose columns differ. Queries with a spill directory stay in
memory in most cases where they fit, and what does not fit is sorted by all threads. Distinct counts beside other aggregates, views over many Parquet files
and fields of nested columns take a small part of the time. Programs in Sancho can define functions and share them between files. **A few programs have to
change: look at the list below first.**

**When you upgrade**

- **Columns with a `timedelta` in Parquet files** of PyArrow, pandas or Polars are an `INTERVAL` now. Until now they were whole numbers. You get a
  `duration` in Arrow and a `timedelta` in Python, also from a plain `SELECT took`. `took > 600000000` is an error, so write `took > INTERVAL 10 MINUTE`,
  or in Python `qe.col("took") > timedelta(minutes=10)`. **`took / 1000000` gives no error, but no longer the seconds:** write `epoch(took)`.
- **`COPY t TO 'result.csv'`** is an error, and so are other names that promise another format. It wrote a Parquet file under this name. If you want that,
  add `(FORMAT PARQUET)` (#1347).
- **In Sancho,** `count(quotes of sym through ts where size > 100)` is an error if both tables have a `size`. Until now it took the one of the current row
  without a word, and counted all rows or none. The message says what to write (#1362).
- **Quoted times and pandas `Timedelta` keep all their digits,** so some conditions find other rows than before.
- **A query that runs alone can use more memory:** on a machine with 32 GB up to about 13 instead of 6.4 GB. See [all changes](#changes-080).

### What changes for your code { #changes-080 }

- **A stored `timedelta`:** `took::BIGINT` is an error, too. `epoch(took)` gives seconds, and `took / INTERVAL 1 MINUTE` minutes. In C++,
  `ParquetScanOptions::columns` has to name the type `Duration` with the unit of the file (#1348).
- **A time in quotes** beside a column with a coarser unit was cut to that unit. `ts = '2024-01-01 00:00:01.0005'` found a row with `00:00:01` in a column
  with milliseconds, and now does not. Where the text can be the result, the type gets finer: `coalesce(ts, '2024-01-01 00:00:01.5')` over seconds gives
  milliseconds. The same goes for `greatest`, `least`, `CASE`, `IF` and `VALUES` (#1382).
- **A pandas `Timedelta` with nanoseconds** was cut to microseconds. `asof_join(..., within=pd.Timedelta(1500, "ns"))` now finds rows that it missed. This
  concerns `asof_join`, `window_join`, `range_between`, `fill_gaps` and `ewm_mean`. `time_bucket` needs whole microseconds, and 1500 ns is an error there
  (#1369).
- **`DISTINCT` in a function that is no aggregate,** as in `abs(DISTINCT x)`, is an error. It was ignored (#1379).
- **Memory:** a query gets up to half of the runtime's limit instead of a quarter. That happens only with the default limits, if no other one waits and the
  machine has the memory. Set `query_memory_limit` to keep it lower. `profile.memory_limit` says what it had (#1385).
- **Fewer errors.** Above a `UNION ALL`, a cast that fails is no error any more in rows that your condition drops (#1340, #1364, #1398).
  `ts < '9999-12-31'` works beside nanoseconds, and `TIMESTAMP + NULL` is NULL (#1394). A condition on `ts::DATE` or `date_trunc` that comes from a view or
  a subquery works for times at the very end of what their type can hold. Only a comparison of `date_trunc` with exactly the first nanosecond of the type
  is an error now, if there is a row so early (#1407).

### New in SQL { #sql-080 }

- **`dropoff - pickup` gives a length of time,** an `INTERVAL` in SQL and a `duration` in Arrow. It can be compared, sorted, grouped, added up and
  averaged: `avg(dropoff - pickup)`, `WHERE dropoff - pickup > INTERVAL 5 HOUR`. A month has no fixed length, so `INTERVAL 1 MONTH` still works only beside
  a date or a time (#1348).
- **Something for each element of a list:** `[t.name FOR t IN tags IF t.n > 3]`, or `list_transform` and `list_filter` with a `lambda` (#1361). **One value
  of a list:** `list_max`, `list_sum`, `list_avg`, `array_to_string` and others (#1366). **Lists from lists:** `list_sort`, `list_distinct`,
  `list_intersect`, `list_has_any`, `list_zip`, `flatten` and others (#1383). Most take a fifth to a tenth of the time of a subquery with `unnest`.
  `map_contains(m, k)` says whether a map has a key (#1399).
- **Files of one table whose columns differ in type or name** can be read together (#1355). With `union_by_name => true`, as in
  `read_parquet('trips/*.parquet', union_by_name => true)`, or `union_by_name=True` in `scan_parquet`, such a column gets a common type, and is NULL where
  a file does not have it. Without the option, it is an error in SQL only if the query reads the column. In Python, name the others with `columns=[...]`.
- **Errors about types** say where in the statement, and which types they are (#1394).

### New in Python and C++ { #python-080 }

- **Several aggregates in one expression:** `(price * size).sum() / size.sum()` works in `agg`, `select`, `window` and `window_join`, so an ordinary
  function can give it a name (#1299).
- **`window_join`** can begin and end at times of the row, as in `start=qe.col("opened")` (#1392), begin with the row that was still valid
  (`valid_at_start=True`, #1353), and compute `arg_max`, `arg_min`, `corr`, `covar_pop`, `covar_samp` and `regr_slope` (#1332). `time_mean()` counts each
  value for as long as it held (#1375). A column of the left rows inside of an aggregate gets a message that says what to write (#1415).

### New in Sancho { #sancho-080 }

- **Say it once:** `function vwap(p, s) = sum(p * s) / sum(s)` (#1302), `define` and `measure` in a table (#1326), tables with parameters (#1335), and
  `use bars from "library/bars.sancho"` for other files. You hand over their texts, and Quixote opens no file (#1401). [How to reuse
  code](https://quixote.sh/sancho/reuse/).
- **New functions:** `median`, `quantile`, `std`, `corr` (#1339) and `time_mean` (#1375). `quotes of sym valid from ts - 30 s through ts` begins with the
  row that was still valid (#1353). Columns, results and parameters can be a `duration` (#1390).
- **Windows such as "since 9:30 today"** over a million rows take 29 ms instead of 6 seconds (#1392). **Lookups that compare with the current row,** such
  as "how many quotes of the last 30 seconds were below my price", take 0.3 seconds for a million trades and a million quotes, and took more than 25
  (#1421).

### Faster { #faster-080 }

Each change was measured against the code right before it, mostly with 16 threads, on workstations that others used too.

- **With a spill directory, sorts, joins and `count(DISTINCT)` mostly stay in memory if they fit.** This was the known problem of 0.7.2, and most of it is
  repaired. The first row of each user in 100 million rows takes 2.7 instead of 46 seconds with a limit of 6,400 MiB, and a distinct count over 30 million
  rows 1.1 instead of 13 (#1303, #1313, #1331).
- **Sorts that do not fit** use all threads and compare rows faster. 25 million taxi trips with 400 MiB: from 22 to 12 seconds with 4 threads (#1342), and
  from 17 to 8 with 16 (#1357). To sort 100 million rows into a Parquet file: from 38 to 14 seconds (#1386).
- **`count(DISTINCT x)` beside other aggregates** with many groups: 1.0 instead of 15 seconds for 6 million texts with a spill directory, and 2.7 instead
  of 5.6 with half of the memory for 18 million without one (#1301, #1352). The same goes for distinct counts beside sums and averages of 64-bit integers
  (#1393), and of texts (#1404). Two or three distinct counts in one query take two thirds of the time and a quarter to half of the memory (#1422).
- **Views over many files:** a condition above a `UNION ALL` reaches each file, 2.3 instead of 82 ms (#1340). `WHERE year = 2012` opens only the files of
  that year if each branch sets a `year` (#1364). `count`, `min` and `max` come from the footers (#1398). Small files are read at the same time, 32 instead
  of 207 ms for 200 of them (#1359).
- **A condition on a day,** also in a view with `ts::DATE AS day`, uses the statistics of the file: 1.4 instead of 106 ms for one day of 40 million rows
  (#1407).
- **Fields of nested columns** are read without the rest: `sum(shop.size)` takes 2.3 instead of 49 ms, also behind joins and views (#1351, #1368), and
  `tags[1].name` reads 0.1 instead of 31 MiB (#1378).
- **"The last 7 days",** `WHERE ts >= (SELECT max(ts) - INTERVAL 7 DAY FROM trips)`, takes 4 instead of 108 ms (#1402).
- **Gzip** in Parquet is unpacked seven times as fast, and five times on Apple Silicon (#1349).
- **pandas categories and Arrow dictionaries** as keys: 131 instead of 870 ms for 20 million taxi trips with one thread, and 78 instead of 135 with 16
  (#1330). Counting 2.6 million different texts: 19 instead of 96 ms, and 36 instead of 593 MB (#1336, #1341). Arrow streams gain three to six times
  (#1235).
- **`list({'item': item, 'shop': shop})`** for each of 2 million groups takes 0.5 instead of 6.2 seconds (#1403).
- **The top few of many groups,** such as the ten users with the most page views, take about a quarter less time if few rows share a group (#1414).
- **Small gains:** counts by a whole number (#1377), joins below a range of dates that a view makes from numbers (#1306), rows that come back from disk
  (#1395), joins with a condition over both tables (#1411), a `WITH` that a recursion reads several times (#1405, #1416), and `ORDER BY ... LIMIT` behind a
  filter with many threads (#1363).

### Memory { #memory-080 }

- **A program that stays in use gives memory back.** What no query has needed for ten seconds goes to the system: 150 MB instead of 2.6 GB after one large
  query, with a small one every second. This concerns Linux (#1423).
- **Fewer failures with little memory.** Several `count(DISTINCT)` in one query failed at limits where they should have used the disk (#1303), and so did
  small joins over files with 32 threads and 1 to 3 MiB (#1331). A grouping on its way to disk failed about once in 2,000 runs (#1408).

### What can disappoint { #disappoint-080 }

- **Near its memory limit, a grouping by categories or dictionaries can fail** where it worked. With 16 threads one needed 86 instead of 60 MB. Fewer
  threads or a spill directory help (#1235, #1330).
- **With a spill directory, some queries still go to disk although they fit** (#1297): joins with a limit below about twice of what they need, and
  `count(DISTINCT)` of a text that the query computes, beside other aggregates. If your data fit into memory, leave the directory out.
- **The new way to count distinct values is sometimes slower:** 6.0 instead of 4.7 seconds where nearly every row is a group of its own (#1352). `min` and
  `max` of texts beside one take more memory, 4.9 instead of 2.8 GB (#1404).
- **Groupings by a number with three to six rows for each group** that keep only the top few can take up to 1.8 times the memory, if it is free (#1414).
- **Lookups in Sancho stay slow** with an `or`, a range of texts, or a very long range (#1421).
- **A grouping or sort above a join** can be slower at some limits, because the join now keeps its memory: 0.73 instead of 0.29 seconds in one case
  (#1331).
- **A sort that is a little too large** still writes all of its rows to disk (#1325).
- **A filter with the value of a subquery** that nearly all rows pass can take 20 % longer (#1402).
- **Files that Quixote still cannot read together:** decimals with different scales, and lists or structs with other types inside, if a query reads them
  (#1355).
## 0.7.2

<small>2026-12-31</small>

Repairs a query that could wait forever. Groupings with a spill directory stay in memory as long as they fit, and several kinds of joins take
a small part of the time. Nothing in your code has to change. **Update if you use a spill directory.**

### A query that could wait forever { #fixed-072 }

**0.6.0, 0.7.0 and 0.7.1 can stop in the middle of a query,** without an answer or an error, until you cancel it. It happens by chance, more
often with many threads. No answer was wrong (#1292). All of this has to come together:

- The runtime has a spill directory.
- The result of `IN (SELECT ...)` or `NOT IN (SELECT ...)` is used as a value: in the select list, in a `CASE` or beside an `OR`. In Python, also a
  filtered frame over files that one query joins twice.
- The subquery reads files with a `WHERE` and does nothing else.

If you cannot update, write `SELECT DISTINCT` in the subquery. The answer is the same.

### Faster { #faster-072 }

Each change was measured against the code right before it, mostly on workstations that others used too.

- **Groupings with a spill directory** went to disk from a quarter of the memory limit on. Now they stay in memory if they fit. ClickBench query 33 with
  16 threads and the default limits of a machine with 32 GB takes 1.6 instead of 4.5 seconds, and no longer writes 3.8 GiB (#1246).
- **Groupings that have to go to disk** no longer take up to twice as long because of a few MiB less. To count 4 million different numbers with
  4 threads and 28 MiB takes 0.68 instead of 1.17 seconds (#1291).
- **Joins with a range,** such as `q.sym = t.sym AND q.ts <= t.ts AND q.ts > t.ts - INTERVAL '5' SECOND`, look the range up. A million rows with
  a million others and 1,000 keys take 0.09 instead of 8.7 seconds with 4 threads (#1286). Lookups over a range of time in Sancho do not gain from
  this yet ([which ones are slow](https://quixote.sh/sancho/reference/#many-rows)).
- **`window_join` with left rows in any order.** 2,000 rows with windows over half of a million others take 12 ms instead of 2.7 seconds with one
  thread (#1288).
- **An inner join with an empty side** ends at once if nothing in it can fail: 0.6 instead of 28 ms for `u.id < m.id` over a Parquet file with 4 million
  rows and 4 threads (#1241).
- **A table behind a `LATERAL` subquery** that reads nothing outside can be joined to it first: less than 1 instead of 164 ms with two tables of 4,000
  rows, one of 100 and 4 threads (#1245).
- **`EXISTS` and other semi joins on disk** no longer take minutes or hours if a key comes in many rows. 100,000 rows against 300,000 with 31 keys take
  0.03 instead of 4.1 seconds with 8 threads and 8 MiB (#1304).
- **Grouping by a `CASE`** whose conditions share a part, such as `lower(url)`, takes 14 to 32 % less time (#1252).

### New in SQL

- **`round_even(x, n)`,** also as `roundbankers`, rounds a number exactly in the middle to the even digit: `round_even(2.5, 0)` is 2 (#1295).

### What can disappoint { #disappoint-072 }

- **Known problem: with a spill directory, sorts, joins and `count(DISTINCT)` go to disk long before the limit,** and then take 4 to 13 times as long.
  If your data fit into memory, leave the directory out (#1297).
- **Still slow: semi, anti and left joins with a further condition on one table,** such as `b ANTI JOIN a ON a.k = b.k AND b.y > 990`, if a key comes
  in very many rows. For a semi join, filter that table before the join.
  For the others that would change the answer (#1307).
- **Groupings on disk whose keys count upwards,** as `range % 1000000` does, can take up to half as long again (#1291).
- **Groupings that now stay in memory** have a higher peak, such as 4.0 instead of 3.3 GiB for ClickBench query 18. One text as large as a quarter of
  the memory limit can make them fail if it comes late. Very many groups need up to 1 % more instructions (#1246).
- **The matches of a row can come in another order** after a join, if the query does not ask for one (#1286).
- **The last digits of a `sum` or `avg` over `DOUBLE` in `window_join`** can differ from 0.7.1 if the left rows are not in the order of time (#1288).

## 0.7.1

<small>2026-12-30</small>

Queries over tables in memory and the first query of a program use many threads much better, and some groupings over whole numbers take
far less memory. Nothing in your code has to change. **The update matters most if you query PyArrow tables, Polars or pandas
frames, or run programs of a single query on a machine with many cores.**

### Faster { #faster-071 }

Whole suites over tables in memory take much less time. These are the seconds for all queries of a suite together, in later runs of one
process, first with the package of 0.7.0 and then with that of 0.7.1:

| PyArrow tables | 8 threads | 64 threads |
| --- | ---: | ---: |
| TPC-H, scale factor 10 | 6.3 → 3.5 | 4.6 → 2.1 |
| ClickBench, ten million rows | 1.8 → 1.3 | 1.3 → 0.9 |

Over Parquet files both versions take the same time. We measured this on a busy 64-core workstation, with both versions in turns.

The numbers below are those of each change by itself, in turns with the code right before it. If nothing else is said, they come from a
quiet dual 64-core EPYC 7763.

- **PyArrow tables, Polars and pandas frames,** with `from_arrow()` or `tables=`, are read by all threads. Before, the threads took
  turns, and more of them hardly helped. All 22 queries of TPC-H with scale factor 10 take 3.7 instead of 6.9 seconds with 8 threads, and
  2.5 instead of 5.1 with 16. With texts in dictionaries they take 3.0 instead of 16.1 seconds with 16 threads, and with string views,
  as Polars has them, 2.7 instead of 8.1. Others used the server at the same time (#1233).
- **The first query of a program on many cores.** It got slower with more than 64 threads, and now it does not. ClickBench with a new
  process for each query takes 7.2 instead of 14.1 seconds with 192 threads. With 64 threads, ten of its large groupings take 2.7 instead
  of 3.5 seconds. This concerns Linux. Later queries of the same process take as long as before (#1215).
- **Joins of large tables in memory** run in a better order, because Quixote now looks at a few rows of each table before it decides. The 22
  queries of TPC-H with scale factor 10 over registered tables take 4.0 instead of 4.8 seconds with 8 threads, and Q8 alone 0.14 instead
  of 0.47. Plans over Parquet files stay the same (#1216).
- **`GROUP BY` and `DISTINCT` over whole numbers that lie far apart** take far less memory. To count ten million rows by a million
  numbers in steps of 7,919 took 9.1 GB with 16 threads, and now takes 0.14 GB and 57 instead of 171 ms. A `DISTINCT` of such numbers in
  random order can still take 1 GB with 32 threads (#1226).
- **Groupings with about a million groups and without a filter** no longer change their method shortly before the end. To count ten million
  rows by user takes 24 instead of 49 ms with 16 threads. On a workstation the time stayed the same, and the memory fell from 189 to 61 MB.
  There, 5 million rows with 125,000 groups whose keys come in runs take 7.4 instead of 15.9 ms with 32 threads (#1231, #1243).
- **Groupings with some ten thousand groups** use all threads to the end. 262,144 rows with 16,384 groups by seven columns take 4.7
  instead of 7.9 ms with 8 threads, on a busy workstation (#1234).
- **Groupings by long texts with 192 threads** get back what 0.7.0 had cost them, which was 5 and 12 % for two queries of ClickBench (#1219).
- **Conditions on a `LATERAL` subquery** are tested before its rows meet those of the other tables in two more cases:
    - The subquery reads nothing of the tables before it. With 4,000 rows in both tables and 4 threads, `WHERE v.s = 'a'` takes 0.3 instead
      of 154 ms, on a workstation (#1229).
    - The column is a constant, as in `SELECT u.b, 'z' AS s`, or one of the outer row. With 8,000 rows in both tables and 3 threads, that
      takes at most 2 ms instead of 1.3 to 2.4 seconds (#1239).
- **Sancho reads times in microseconds, milliseconds or seconds** more than three times as fast. `max(ts)` over 10 million rows with
  microseconds takes 32 instead of 108 ms with one thread, on a machine that also did other work (#1237).
- **Sancho calculates with times much faster.** `count(where a - 5 min > t)` over 10 million rows takes 51 instead of 310 ms with one thread.
  A lookup of the last 5 minutes for each of 10,000 rows, in 10,000 others, takes 0.5 instead of 1.6 seconds with 4 threads, on a
  machine that also did other work (#1230).

### Other changes

- **Sancho says what to write for two tables.** `each row of trades, quotes` was answered with a message about another feature. Now it shows
  how a row looks into the other table (#1230).
- **Damaged values in a PyArrow table or a Polars or pandas frame** can stay unnoticed. Such a table is read in parts of up to 32,768 rows.
  If a condition drops a whole part, its other columns are not checked. `register()` still checks everything (#1233).
- A registered slice of a table is refused if its text offsets are damaged, also inside records and fixed-size lists (#1233).
- **"unknown table or view"** was the wrong message for some subqueries in `FROM` that read the outer query. Now it says what cannot be read (#1239).
- **If you build Quixote with oneTBB:** a child process of `os.fork()` can hang when it ends, also in earlier releases.
  [The guide says what to do](installation.md#optional-cmake-components). The packages on PyPI do not have oneTBB (#1228).

### What can disappoint { #disappoint-071 }

- **`count(DISTINCT x)` over a PyArrow table** can take a little longer. ClickBench query 4 over ten million rows takes 16.0 instead of 13.8 ms
  with 16 threads, on a workstation (#1233).
- **Some other queries over PyArrow tables** take longer, too. With 8 threads, TPC-H Q3 takes 162 instead of 147 ms and Q8 143 instead of
  125 ms. With 64 threads, ClickBench query 31 takes 30 instead of 26 ms.
- **TPC-H Q18 over tables in memory** takes 2 to 5 % longer. The gaps in its order numbers mislead the new estimate. To
  plan all 22 queries takes 27 instead of 22 ms (#1216).
- **ClickBench query 15 with 192 threads** takes 7 % longer than with 0.7.0. It is still 10 % faster than before 0.7.0 (#1219).
- **One size of a grouping whose keys come in runs, with 64 threads:** 20 million rows with 60,000 groups take 25 instead of 17 ms, on a
  workstation. With 40,000 or 90,000 groups, or with 48 threads, the time is the same. With 50 million rows it is 29 instead of 47 ms
  (#1231, #1243).
- **A condition on a column that a `LATERAL` subquery takes from the outer row** can cost time if no outer row meets it: 11.7 instead of
  4.6 ms with 4 million rows (#1239).
- **Some large groupings need more memory at their peak:**
    - ClickBench query 15 with 64 threads takes 1,346 instead of 1,216 MB, because its threads wait less for each other (#1215).
    - A count for each of 200,000 numbers that come in runs, over ten million rows, takes 75 instead of 32 MB with 32 threads, and half of
      the time (#1231).
    - A count for each of 125,000 such numbers, over 50 million rows with a filter that 95 % of them pass, took about 240 instead of 100 MB
      with 64 threads in 6 of 11 runs. The time is the same.
    - A `GROUP BY` over a stream of unknown length took 919 instead of 378 MB in the one such case that we found, and less time (#1226).

## 0.7.0

<small>2026-12-29</small>

Adds [Sancho](sancho/index.md), an experimental query language for agents, and packages for Linux on ARM. SQL can work with
time zones, moving medians and vectors. Fixes `regexp_replace`, which ignored some of its options without an error.
Tables in memory are read much faster with many threads, and queries with little memory fail less often. **The update matters
most if you use `regexp_replace` with options, or run Quixote in a small container.**

**When you upgrade**

- **Run queries again that use `regexp_replace` with `i`, `s` or `l` among its options,** as in
  `regexp_replace(s, 'a', '-', 'gi')`. Earlier releases ignored these letters. A pattern that begins with `(?i)` was always right.
- **Look at each `right` and `full` join with `on` in Python.** Rows that only the right table has were null in the key, and now have
  its value there. A program that finds these rows with `qe.col("k").is_null()` finds none any more, without an error. See
  [what to write](#changes-070).
- **`upper`, `lower` and `initcap` change all letters now,** and no longer only those of ASCII. `upper('café')` is `CAFÉ` and was
  `CAFé`. If you stored such texts as keys, compute them again. A `GROUP BY lower(name)` can give fewer groups, because
  `Zoë` and `ZOË` now fall into one.
- **In a container with less than 480 MiB, queries get less memory by default,** so that the system does not end the process.
  A query that needs nearly all of the old limit is refused there. Set `memory_limit` to get it back.
- **Error messages can contain a line of your statement.** If you write passwords or keys into SQL, they can now
  show up in a log. [Pass them as parameters](sql.md#pass-values-to-a-statement). See [all changes](#changes-070).

### Wrong results that are fixed { #wrong-results-070 }

0.6.0 gives these without an error, and so do all releases since 0.3.0:

- **`regexp_replace` ignored the options `i`, `s` and `l`.** `regexp_replace('aAbA', 'a', '-', 'gi')` gave `-AbA`, and now gives
  `--b-`. It also ignored letters that are no options, which are an error now. `g` was always right, and so were
  Python and C++, where the options stand in the pattern. `regexp_matches` and `regexp_extract` refused options, and
  now take the same ones without `g` (#1163).
- **`EXISTS` could be false for a subquery that always has a row.** This needs an aggregate in a subquery of its own inside of
  the `EXISTS`, as in `WHERE EXISTS (SELECT (SELECT sum(p.b)) FROM p WHERE p.a = o.id)`. Such a query has one row
  for every `o.id`, but rows without a partner in `p` were left out. `EXISTS (SELECT sum(p.b) FROM p ...)` was always
  right. A few of these queries are refused now, and the message says why (#1076).

### Crashes and needless errors that are fixed

- **Containers.** The system could end a process in a small container, because freed memory was not used again if the limit was
  below 8 GiB. Now it is, and the default limit leaves more room for Python and other libraries (#1135, #1146).
- **When the computer itself is out of memory,** a window function on several threads could end the whole process. Now this is a
  memory error (#1115).
- **Memory limits.** Some groupings by a whole number failed with a limit above one that works, if they have a spill directory and
  less than 2 MiB for each thread (#1083). `ORDER BY ... LIMIT` could give up although it had a way to go on (#1088).
- **A short statement could take gigabytes outside of the memory limit.** `DESCRIBE` of 24 `WITH` queries, each with a
  `struct_pack` of the one before, took 1 GB and 8 seconds, and twice that with each further one. Now a nested type with more
  than 65,536 fields or 16 MiB of names is an error (#1091).
- **A `WHERE` with thousands of conditions** took gigabytes to plan, also outside of the memory limit. 16,000 conditions such as
  `id <> 1 AND id <> 2` need 66 MiB now and needed 4 GiB (#1187).
- **File patterns with several `**`,** such as `**/*/**`, looked into the same folders again and again. Now each folder is read
  once for each part of the pattern, and a cancel works meanwhile (#1096).
- **A row with more than 4 GiB of text** in a `DISTINCT` could get into a wrong group. Now it is an error (#1097).
- **`GROUP BY`.** A column that stands there twice was refused if a subquery reads it (#1156). `GROUP BY ALL` refused some items
  with nested subqueries (#1077) and with windows (#1157).
- **A Parquet folder that several programs write into,** such as Polars and PyArrow, could not be read as one table. With a
  text column, 0.6.0 said "incompatible Parquet type". Lists failed even between PyArrow and DuckDB. Real differences are still
  an error (#1167).
- **An Arrow table with a column that Quixote cannot read,** such as a duration or a column of only `null`, was refused as a whole
  in SQL. Now it works if the query leaves this column out. If not, the error names the column and its type.
  `from_arrow()` still refuses such a table (#1161).
- **Arrow.** A table was refused if every record of a column is NULL and one of its fields is a dictionary (#1122). A small slice
  of a large column of lists could fail with "exceeds the memory limit", because the whole column was converted (#1126).
- **Cancelling through ADBC.** `StatementCancel` had no effect while a statement was still planned, which can take seconds. And
  cancelling a `CREATE TABLE ... AS` also ended the other results of its connection that were still being read. Now it ends
  only its own statement, at any time (#1153).
- **`pip install` on Linux with an ARM processor** compiled the source, and has failed since 0.4.0. There are
  packages now (#1154, #1160).

### What changes for your code { #changes-070 }

**In Python and C++** (#1209). SQL and Sancho do not change.

- **A key in `on` is one column of the result,** as with `USING` in SQL. It has its value in every row. The second column, such as
  `k_right`, is gone.
    - To find the rows that only the right table has, ask for another column of the left table that is never null there.
    - To keep both keys, name them twice: `left.join(right, left_on="k", right_on="k", how="full")`. That gives what `on="k"` gave.
    - If you read columns by their place, count again, because there is one less for each key.
    - `asof_join` does the same with `by`. `left_by` and `right_by` keep both keys. The two times stay.
- **Positions count as in Python,** from 0 and without the end, and with brackets.
- **`first()` needs an order.** Without one it gave any row of the group, also one with a null. `any_value()` gives any one of the values
  that are not null.

In C++, `Join` and `AsofJoin` stay as they are, with both keys. New are `left.JoinUsing(right, {"k"}, JoinType::Full)` and
`trades.AsofJoinUsing(quotes, {"sym"}, "ts", "ts")`, which give the key once.

These old forms are an error that says what to write, in C++ from the compiler:

| | 0.6.0 | 0.7.0 |
| --- | --- | --- |
| Python | `joined.select("k", "k_right")` | `joined.select("k")` |
| | `items.list_element(0)`, `items.list_element(-1)` | `items[0]`, `items[-1]` |
| | `items.slice(1, 2)` | `items[0:2]` |
| | `name.slice(2, -2)`, `name.slice(-3)` | `name[1:-1]`, `name[-3:]` |
| | `price.first()` | `price.first(order_by="time")` or `price.any_value()` |
| C++ | `Col("name").Slice(Lit(int64_t{2}), Lit(int64_t{-2}))` | `Col("name").SliceRange(1, -1)` |
| | `Col("price").First()` | `Col("price").First({{"time"}})` or `Col("price").AnyValue()` |

**Everywhere:**

- `upper`, `lower` and `initcap` know all letters of Unicode 15, in SQL, Python and C++. Each letter becomes exactly one other, so
  `upper('ß')` stays `ß` (#1128, #1171).
- **The text of an error has more lines.** The first one is the message as before, now also with the place for a value
  that failed while the query ran. After it come the line of the statement and a mark:

    ```text
    SQL error at line 3, column 8: invalid cast: a string cannot be converted to int32
    LINE 3:        CAST(quantity AS INTEGER) AS total
                   ^
    ```

    A program that compares the whole text should read only the first line. The column counts characters and no longer
    bytes (#1133, #1176).

- **An error in a row that a `LIMIT` leaves out does not count any more,** also with an `ORDER BY`, as in
  `SELECT CAST(s AS INTEGER) FROM t ORDER BY id LIMIT 10`. Only the rows that stay are computed (#1062).
- **An error in a column that nobody reads does not count any more.** If a view casts a text to a number, and a statement
  does not use that column, a text that is no number was an error behind a join or a sort. Now the column is not computed (#1144).
- `CAST(ts AS DATE)` and `date_trunc()`, compared with a constant, no longer fail for a time that is too far away
  for the type of the result (#1087).
- `contains(s, NULL)` is NULL and was an error (#1145).

### Sancho, an experimental query language for agents

[Sancho](sancho/index.md) is a small language for relational queries and time series, on the same tables as SQL. Quixote checks a program
before it reads a row: names, types, values that can be missing, and time. It refuses a program in which a row would use something that
[was not known at its time](sancho/time.md). Mistakes of that kind are easy to make in SQL and hard to see in the result.

- Filter, group, sort, look up a row by its key, and add up rows of another table. If you know SQL,
  [these pairs of queries](sancho/from-sql.md) show how.
- Find the last quote before each trade, make bars of any length, and look along the rows: the row before, the last 20 rows or the last
  5 minutes.
- Work with days, weeks and months of a time zone, and with about 50 functions.
- Unions, joins that give several rows for one, and functions of your own are missing. Use SQL for these.
- `session.sancho(program)` runs a program in Python, `Session::Sancho` in C++, and an option of a statement in ADBC. The answer is a
  query like any other. `session.check_sancho(program)` gives a mistake as data, with its place and the repair, before there are
  any rows.
- **It is experimental.** Words and rules can still change in any release (#1127, #1166, #1190, #1191, #1199, #1200, #1201).

### New in SQL { #sql-070 }

- **Time zones.** `ts AT TIME ZONE 'America/New_York'` gives the time in a place, and `timezone(zone, ts)` is the same.
  `time_bucket(INTERVAL 1 DAY, ts, 'America/New_York')` counts by the days there, which have 23 or 25 hours twice a year. The rules
  of all zones come with the package, so the answer does not depend on the computer (#1136, #1151).
- **`time_bucket` takes the place where the buckets begin,** as in `time_bucket(INTERVAL 7 DAY, d, DATE '2024-01-02')` for weeks that
  begin on a Tuesday. An interval shifts the buckets, as in `time_bucket(INTERVAL 1 WEEK, d, INTERVAL '-1 day')` (#1172).
- **More functions with `OVER`:** `median` and quantiles (#1170), and `arg_min`, `arg_max`, `corr`, `covar_pop`,
  `covar_samp`, `regr_slope` and `regr_count` (#1143). The default of `lag` and `lead` can be a column, as in
  `lag(x, 1, x)` (#1137, #1180).
- **A number of days or months from a column:** `ordered + terms * INTERVAL 1 DAY`, `INTERVAL (n) MONTH` and `to_days(n)`. Whole
  numbers only (#1177).
- **Texts from a column** in `contains`, `starts_with`, `ends_with` and `replace` (#1145). `x IS UNKNOWN` (#1155).
- **Parquet files whose texts are not marked as text,** as Hive and older versions of Spark wrote them:
  `read_parquet('hits_*.parquet', binary_as_string => true)`, and the same option for `scan_parquet` in Python and C++ (#1132).

### New in Python and C++ { #python-070 }

- **Linux on ARM,** such as AWS Graviton or a Linux container on a Mac, has packages for Python 3.11 to 3.15 and a C++ SDK (#1160).
- **Vectors,** such as embeddings, can be read from Arrow's `fixed_size_list` and Polars' `Array`. They come out as
  ordinary lists, and [the guide shows](semantics.md#fixed-size-lists) how to get the size back (#1055).
- **Distances in nanoseconds** for window frames, `asof_join`, `window_join`, `fill_gaps` and `ewm_mean`, as in
  `range_between((-500, "nanosecond"), 0)` (#1138).
- The new functions with `OVER` also work in `window()`. `window_join()` takes the median and quantiles.
- **`asof_join` goes to disk** if its right input does not fit into memory and there is a spill directory (#1140).

### Faster { #faster-070 }

Whole suites over Parquet files take only a little less time than with 0.6.0. These are the seconds for all queries of a suite together,
in later runs of one process, first with the package of 0.6.0 and then with that of 0.7.0:

| | 8 threads | 64 threads |
| --- | ---: | ---: |
| TPC-H, scale factor 100 | 48.4 → 46.4 | 8.83 → 8.50 |
| ClickBench | 20.3 → 19.9 | 5.12 → 4.97 |

With 128 threads, ClickBench takes 3 % less time and TPC-H the same. With 192, ClickBench takes the same. We measured on a quiet dual
64-core EPYC 7763, with both versions in turns. Do not compare the seconds with those of the [benchmarks page](benchmarks.md), which come
from other scripts. The peak memory is the same.

The larger gains are in particular cases. Their seconds and milliseconds come from our own builds, on the same machine if nothing else is
said. Percentages also come from other machines.

- **Tables in memory with many threads.** The threads no longer wait for each other to get the next rows. A `sum` over 100 million
  rows takes 12 instead of 54 ms with 64 threads, and `count(*)` for each of a million numbers 29 instead of 62 ms. The threads
  used to sleep meanwhile, so such queries take more CPU time now (#1090).
- **`ORDER BY ... LIMIT`** computes the other columns only for the rows that stay, and all threads take part. Two sums over 20
  million rows with 16 threads take 8 instead of 18 ms with `LIMIT 10`, and 32 instead of 144 ms with a limit of a million
  (#1062, #1152).
- **Conditions on days, months and years** are now looked up as a range of the column. `date_trunc('month', d) = DATE '2020-03-01'`
  over 4 million rows takes 2 instead of 35 ms with one thread. A Parquet file can skip what lies outside (#1087).
- **Parquet files with Zstd,** mostly on Macs: TPC-H takes 11 % less time on an M2, and 1 to 5 % less on other machines (#1118).
- **`count(DISTINCT x)` for each of millions of groups** is up to 4 times as fast and needs a third of the memory (#1142).
- **Medians and quantiles by group:** 215 → 128 ms for 1,024 groups of 8 million rows (#1106), and up to 43 % less memory
  for millions of groups (#1119).
- **Sums, averages, `min` and `max` by one whole number** with few different values take 12 to 50 % less time (#1084).
- **Answers from the footers of Parquet files:** `count(*)` and `count(1)` alone (#1123), and `min` and `max` of a
  converted column, such as `max(ts::DATE)` (#1158).
- **On disk.** Groupings that go to disk with very little memory are 2 to 3.5 times as fast (#1061). A join of 100 million rows, of
  which one half has a partner, takes 11 instead of 18 seconds with 64 threads and 1 GiB (#1063).
- **`(SELECT ... ORDER BY ts DESC LIMIT 1)` for each row,** compared with `<=` only, keeps one row and not all pairs. With 10,000
  rows in both tables it takes 0.75 instead of 5.9 seconds, and 6 MiB instead of 2.7 GiB (#1085).
- **Columns that nobody reads** are left out also if they could fail, and with them their windows. A sum over a subquery with
  an unread `rank()` over 2 million rows takes 0.6 instead of 43 ms with 4 threads, on a busy workstation (#1144).
- **Joins with `IS NOT DISTINCT FROM`,** where a NULL matches a NULL, no longer test every pair of rows. With 20,000 rows in both
  tables and one thread, they take 3 ms and not 4 seconds, on a busy workstation. The same goes for `MERGE`, `EXISTS` and `IN`
  (#1181).
- **`MERGE` over wide tables.** With 600 columns, five `UPDATE` clauses and an `INSERT`, it takes 0.15 instead of 6 seconds,
  on a busy workstation (#1188).
- **Groupings with many millions of groups** use all threads to the end. ClickBench query 15, with 18 million users, takes 226 instead
  of 271 ms with 16 threads (#1164).
- **A condition on a `LATERAL` subquery** that compares with `<` or `>` only is tested before the rows are paired. With 10,000 rows in
  both tables and one thread, such a query takes 9 ms and not 2.8 seconds (#1082).
- **Totals that several arms of a `UNION ALL` read** are computed once (#1139).
- **Queries over a PyArrow table** ask only for the columns that they read. This matters most for wide tables (#1130).
- **With a memory limit below 8 GiB** and up to 16 threads, ClickBench takes up to 9 % less time and a plain sort
  13 to 24 % less (#1135).

**What can disappoint:**

- **With more than 64 threads, the first run of a query in a new process can take longer than with 64.** ClickBench, with a new
  process for each query, takes 7.8 seconds with 64 threads, 14.3 with 128 and 15.9 with 192. 0.6.0 does the same. Later runs in a
  process do not have this. `cpu_threads=64` avoids it (#1194). [0.7.1](#faster-071) repairs it.
- **Two queries of ClickBench that group by the URL** take 5 to 10 % longer with 192 threads. With 128 or fewer they do not. [0.7.1](#faster-071) repairs
  this, too.
- **Small statements take a little longer with one thread.** Five of them take 436 instead of 417 µs together, and two thirds of the
  difference is planning. With 8 threads the times vary too much to give a difference.
- With 32 threads and a memory limit of 1 GiB or less, ClickBench takes 5 to 8 % longer (#1135).
- `count(DISTINCT x)` over a small table with many groups can take up to 15 ms longer (#1142).
- **The packages are about a tenth larger:** 15.7 instead of 14.4 MB for Linux with x86-64, 10.6 instead of 9.6 MB for macOS, and 11.7
  to 12.1 instead of 10.6 to 11.0 MB for Windows. The new one for Linux on ARM has 14.2 MB.

## 0.6.0

<small>2026-12-28</small>

Fixes wrong results of 0.5.1. Adds recursive queries, `MERGE`, `LATERAL`, `unnest`, lists, structs and maps, window
frames, as-of joins and `fill_gaps` for time series. Many queries are faster, and queries over Parquet need far less
memory. **We recommend this update to everyone**, because some results of 0.5.1 are wrong without
an error.

**When you upgrade**

- Run queries again if they use something from [the first two lists](#the-five-worst-faults). 0.5.1 gave no error for wrong results.
- If you load tables with ADBC and go on after a failed `adbc_ingest`, check these tables. They can have lost their rows.
- **`cast()` in Python and C++ rounds now.** `2.7` cast to an integer gives 3 and not 2, without an error or a warning. See
  [how to keep the old numbers](#what-changes-for-your-code).
- **An integer that does not fit is an error now,** and no longer a wrong number. A query that ran before can fail because of it.
- Some statements that 0.5.1 guessed at are errors now, such as `ORDER BY x` with two outputs called `x`.
- An alias in the `WHERE` of a subquery now comes before a column of the outer query.
- `FROM main.t(a, b)` calls a function now. See [all changes](#what-changes-for-your-code).

### The five worst faults

- **`//` on a `UBIGINT` column did not divide whole numbers.** `id // 4` gave 1.75 for 7, and now gives 1. So `GROUP BY id // 1000`
  made a group for almost every id. Results from 2^53 on also lost their last digits. Numbers computed from such a column were
  wrong as well: with a `BIGINT` b, `(u - b) // 10` gave 1.9 for 19. This affects 0.4.1, 0.5.0 and 0.5.1, in SQL, if the
  other number is signed, as a plain `4` is. The result is now a `DECIMAL(20, 0)`, as with `%` (#926, #1018).
- **`min` and `max` as a window over decimals in Parquet** could give a number that is not in the file. For a file that DuckDB
  wrote, with values between 1.000 and 999999999.999, `max(d) OVER ()` gave 1.099 and `min(d) OVER ()` gave -727383.969. This
  affects 0.4.1, 0.5.0 and 0.5.1, for windows without `PARTITION BY`, over all rows or with a frame from the first row. The
  column is a `DECIMAL(10, s)` to `DECIMAL(18, s)`, and the file has several row groups and stores decimals as integers with
  a dictionary, as DuckDB does. Files that PyArrow writes by default were right, and so were `min` and `max` without a window
  (#905).
- **A declared key of a Parquet file that was written again.** Say you registered a file with `primary_key="k"`, and later
  the file was written again with its columns in another order. Then the column that now stood in the place of `k` counted as
  the key, and a `GROUP BY` on several columns behind a join could merge groups that belong apart. This affects 0.3.0 to 0.5.1.
  Now the key goes by name, and if the file has no such column any more, queries of the table are an error (#918).
- **Several files through one ADBC query.** `SELECT * FROM read_parquet(?)` with several bound paths matched the columns by
  their place. If the second file had `b = 44, a = 55`, it came out as `a = 44, b = 55`. This affects 0.3.0 to 0.5.1. Now
  the columns go by name, and a file with other columns is an error (#918).
- **A crash with a spill directory.** If a query ended early while a join worked on disk, the process could crash, or damage
  its memory without a crash. A `LIMIT` above the join, a cancel or an error in another part of the query can end it early. This
  affects 0.3.0, 0.4.1, 0.5.0 and 0.5.1, and only queries with a spill directory and a memory limit that is too small for
  the join (#908).

### Wrong results that are fixed

0.5.1 gives these without an error:

- **Integers that did not fit went around.** With two `INTEGER` columns, 2147483647 + 1 gave -2147483648. An unsigned 3 - 5 gave
  4294967294, and `sum` of two values of 4611686018427387904 gave -9223372036854775808. Now `+`, `-`, `*`, a minus sign and `sum`
  are an error then (#940, #962). See [what to write](#what-changes-for-your-code).
- **A table could lose its rows through ADBC.** Say an `adbc_ingest` in mode `replace` failed because its data broke off. If the
  same cursor then ran `executemany()` with the same text as before the ingest, the parameters replaced the whole table of the
  ingest, and did not reach their own (#894).
- **`round` of large integers.** `round(9007199254740993)` gave 9007199254740992.0, because it went by way of a `DOUBLE`. Now it is
  9007199254740993 (#956).
- **`ASOF` and `POSITIONAL JOIN`** ran as an ordinary join, because the word was read as an alias. Now they are an error
  in SQL. Python and C++ have a real as-of join (#365, #527, #528).
- **Subqueries.** `EXISTS (SELECT *, count(*) ...)` was true for every row (#369). `HAVING EXISTS (SELECT max(o.x) ...)`,
  with an aggregate over the outer query, kept every group (#817). With `ROLLUP`, `CUBE` or `GROUPING SETS` over a
  computed key such as `g % 2`, `EXISTS` and `IN` used the key also in the rows where it is left out, so a `HAVING` kept
  too many rows (#870).
- **Whole numbers beside fractions.** For a column `l` with the list `[2, 3]`, `list_contains(l, 2.5)` was true. In a map
  with the keys 2 and 3, `m[2.5]` gave the value of 3 (#708).
- **Very large numbers in lists and maps.** From 2^53 on, `list_contains`, `x IN list` and `m[key]` could miss a `DOUBLE` that
  `=` finds, such as 9007199254740992e0 in a column with the list `[9007199254740993]`. Now they compare as `=` does, and as
  DuckDB (#913).
- **Numbers and operators.** `1_000` was read as 1, and `x ISNULL` as `x` (#365). `a IS DISTINCT FROM b = c` was
  grouped the wrong way (#465).
- **Strings.** `substr(s, -2)` gave the whole string, and now gives the last two characters (#398).
- **Decimals as `DOUBLE`.** A decimal with more than 15 digits, and some averages, missed the nearest `DOUBLE` by one
  step (#520).
- **`DOUBLE` and `REAL` as decimals with many digits** could get wrong last digits, as in DuckDB:
  `0.75::DOUBLE::DECIMAL(38, 26)` was 0.75000000000000007868514304. Now the digits are those of the stored number. With
  few digits, SQL still rounds as people expect, so `0.015::DOUBLE::DECIMAL(9, 2)` stays 0.02. `cast()` in Python and C++
  [rounds now too](#what-changes-for-your-code). Wrong in SQL since 0.4.0 and in `cast()` since 0.2.0 (#884).
- **Parquet files that change.** A query over a file that was replaced after it was planned could mix the old footer with
  new data. Now it fails with "Parquet file changed since planning" (#451, #693).
- `list_contains([true], 2)` was true, and so were `2 IN [true]` and a lookup such as `MAP {true: 'yes'}[2]` (#1036).

### Hangs and crashes that are fixed

In 0.5.1 or earlier releases:

- A query with `IN`, `EXISTS` or a join over a Parquet file could stand still for ever. Rare, since 0.2.0 (#847).
- An `INSERT` with about 10,000 rows of `VALUES` ended the process (#601). 200,000 rows with 5 columns in one statement work now.
- A statement of about a kilobyte with deeply nested `IN` lists of tuples could plan without end and take all memory. Now it is an
  error (#1089, #1098).
- `count(DISTINCT x)` in groups, and joins, could crash or never end at the memory limit (#518, #525).
- `SELECT DISTINCT` and counts over whole numbers could fail for want of memory although they have a spill directory, if a NULL
  or a far away number came late. With 8 threads and 24 to 48 MiB, 33 of 36 runs failed (#900).
- A cancel that met a `LIMIT`, a slow Arrow stream that a query reads twice, and Python at its exit with an open stream could
  hang (#446, #478, #481, #492). A `LIMIT` over a window could fail with "window cancelled" (#399).
- A short statement with many `*` over a wide table, or over views that repeat them, could use tens of gigabytes outside of the
  memory limit, until the process ended. More than about a million columns are an error now (#925).
- A query over several Parquet files waited for ever if a named pipe had taken the place of one of them since it was planned (#984).
- A query that ran out of disk space or memory while several threads wrote to disk sometimes said only
  `spill write: Bad file descriptor`. Now it always gives the reason (#1028).
- On Linux 5.9 and 5.10, such as Debian 11, reading a healthy Parquet file could fail with "Parquet file truncated during
  read" (#1056).
- An ADBC program that released a connection before its statements could crash the process (#1029).
- With a spill directory, a window over long texts could fail with "memory limit exceeded" although a smaller limit works (#1027).
- With a declared primary key, an aggregate could fail because of a row that the join drops (#1043).
- On Windows, `import quixote` failed without Microsoft's Visual C++ Redistributable. It is not needed any more (#1044).
- A child process that was forked while another thread ran the first statement of the program could wait for ever in its own first
  statement (#1046).

Also fixed, but we do not know whether a release has these: crashes with SQL that nests deeply (#394, #550) and at the memory
limit (#750), reads outside of a damaged Parquet file (#548), strings that are not valid UTF-8 (#414, #436), and
`COPY ... (OVERWRITE true)` that reported an error after it had replaced the file (#676).

### What changes for your code

- **`cast()` and `try_cast()` in Python and C++ round, as a SQL `CAST` does.** Before, they dropped the digits. `2.7` cast to
  `int64` is now 3 and not 2, and `0.29` cast to `decimal128(9, 2)` is 0.29 and not 0.28. NumPy, pandas and Polars give 2 for the
  first one. `cast(type, rounding="truncate")` gives the old numbers, in C++ `Cast(type, Rounding::Truncate)`. For whole numbers,
  `x.trunc().cast(type)` gives them in 0.5.1 as well (#938).
- **`+`, `-`, `*`, a minus sign and `sum` of integers fail if the result does not fit** (#940, #962). Cast an operand first, as in
  `CAST(a AS BIGINT) + b` or `sum(CAST(x AS DECIMAL(38, 0)))`, and in Python `a.cast(qe.Type.int64) + b`. A `TRY_CAST` around the
  sum comes too late. `a + 1` of an `INTEGER` column is a `BIGINT`, as before. Differences of unsigned columns and formulas for
  hashes are the most likely ones to fail. For `sum`, only the total counts. The check makes
  `sum(a + b)` take 1.5 to 2 times as long as in 0.5.1, with one thread. [Types and overflow](semantics.md#types-and-overflow) has the details.
- **`sum(x) OVER (...)` of integers is a `BIGINT`,** or a `UBIGINT` for unsigned ones, like `sum` without `OVER`. It was a
  `DECIMAL(38, 0)`, so Python got a `Decimal` and now gets an `int` (#940).
- **`round` of an integer returns its own type** in SQL, not `DOUBLE`. `round(x, -2)` gives hundreds, and is an error if the result does
  not fit. In Python and C++, `round()` takes integers now (#956).
- **`month`, `day`, `hour`, `minute` and `second` are a `BIGINT`,** like `year` and all other parts of a date or time, in SQL, Python and
  C++. They were an `INTEGER`. The numbers are the same, and `month(d)::INTEGER` gives the old type (#969).
- **`INT8` in SQL is an error.** It meant one byte here, and means eight in DuckDB and PostgreSQL. Write `TINYINT` or `BIGINT` (#938).
- A cast to `DATE64` gives whole days. It kept the time of day before (#938).
- **In C++,** `Lit("text")` is a text. It compiled before and meant `true`. `batches()` of a table does not compile on a temporary
  any more, as in `session.Sql(q).Collect().batches()`, which could crash. Keep the table in a variable. The same goes for
  `Type::fields()`, `Type::timezone()` and `Value::as_string()` (#938).
- **Errors where 0.5.1 guessed.** `0x10` and `1abc` (#365). `ORDER BY x` if two different outputs are called `x` (#383).
  `WHERE s.f > 1` if two joined tables have a column `s`: write `t.s.f` (#435). A name in `ON` that belongs to a table
  joined later (#420).
- **An alias in the `WHERE` of a subquery** now comes before a column of the outer query, as in DuckDB. In
  `SELECT v FROM t WHERE EXISTS (SELECT u.k AS v FROM u WHERE u.k = t.k AND v = 1)`, `v = 1` was about `t.v` and is now
  about `u.k` (#367).
- `FROM main.t(a, b)` calls a function now. Write `FROM main.t AS t(a, b)` to name columns (#504).
- In SQL, `nullif(a, b)` has the type of `a`, not a common one (#709). A `FLOAT` prints as `0.0` and `100000.0`, not `0`
  and `1e+05` (#391).
- Every column of `CREATE TABLE ... AS` can hold NULL (#534).
- **Errors about files** name the file and have the class that Python's `open` raises, such as `FileNotFoundError`. All are still
  an `OSError`. But a folder without Parquet files was a `ValueError` and is a `FileNotFoundError` now (#896).
- **A `Stream` as input of a query on the same runtime** is still an error, but now says to use `collect()`, and the stream stays
  usable (#899).
- **Wrong options of `COPY`** are an error before any statement of the script runs (#893). 0.5.1 took words that it did
  not know in `OVERWRITE`, such as `yes`, for `false`, and it ran the `DROP TABLE t` of `DROP TABLE t; COPY ... (FORMAT csv)` before it refused the format.
  `OVERWRITE 'yes'` now replaces the file. `CREATE OR REPLACE TABLE IF NOT EXISTS` is an error too (#896).
- `register(name, data, primary_key=...)` changes nothing if the key is wrong. 0.5.1 raised the error, but had replaced the
  table already (#891).
- `SELECT CAST(s AS INT) FROM t LIMIT 1` casts only the row that it returns, so a bad value in another row is no error any
  more (#604). With an `ORDER BY`, all rows are still cast. To avoid that, sort and limit in a subquery.
- A query over an Arrow stream reads only the columns that it needs. So a damaged column, such as one with wrong offsets, is an error only
  if the query uses it (#744).
- On Linux, a runtime with a memory limit of 8 GiB or more keeps up to a quarter of it, and at most 8 GiB, for its next
  queries. The process looks larger from outside. `kept_memory_limit=0` turns that off (#450).
- **The wheels are larger**, because there is much more in them: 14 instead of 8 MB for Linux, 9.6 instead of 5.3 MB for macOS,
  and 11 instead of 6 MB for Windows. `import quixote` takes as long as before. The wheel for Linux needs glibc 2.28, as the
  guide says. The one of 0.5.1 also ran with 2.27.
- **`GROUP BY ALL` groups by a subquery that reads the row.** `SELECT (SELECT city FROM shops WHERE shops.shop = visits.shop)
  FROM visits GROUP BY ALL` gives one line for each city. Before, it gave one line for each visit, and with `count(*)` beside it
  the query failed (#1037).
- **On Linux and macOS, a new Parquet file has the usual permissions of the user**, by the `umask`, so mostly `0644` and not
  `0600`. Before, only the user could read it. A file that replaces another keeps the permissions and the group of the old one.
  If the old file or the new one has an access control list, the new one is still for the user only (#1041).

### New in SQL

- `WITH RECURSIVE` (#484), `MERGE INTO` (#663), `LATERAL` (#378), and `range` and `generate_series` for numbers and dates,
  also with columns as arguments (#459, #483, #853, #869).
- **Subqueries** with any comparison, under `OR`, `NOT` and `CASE`, and inside each other, where they can also read a query
  further out (#366, #378, #804, #817, #841, #870, #1031).
- **Conditions in any order.** An error counts only for a row that no other condition beside it drops. So
  `WHERE s::INTEGER > 3 AND g = 0` works if only rows with another `g` have a bad text, and `CASE WHEN z <> 0 AND 10 // z > 2` does
  not divide by zero. The same holds for `OR` and `FILTER` (#962). A cast or a division can still fail for a dropped row if a
  subquery with `UNION`, `GROUP BY`, `DISTINCT` or `ORDER BY` stands between it and the filter, or if only a join, `IN` or `EXISTS`
  drops the row. So can an integer that does not fit after `+`, `-` or `*`, in fewer cases. The guide [has the details](semantics.md#types-and-overflow).
- **`GROUP BY` with another name of the same type:** `SELECT x::INT ... GROUP BY x::INTEGER` (#897).
- **Joins** without an equality, also `LEFT`, `RIGHT` and `FULL`, and `NATURAL JOIN` (#396). A subquery in the `ON` of an
  outer join is still an error.
- **Lists, structs and maps:** `[1, 2]`, `{'a': 1}`, `MAP {'a': 1}`, `unnest`, slices, `x IN l`, `s.*`, casts to `INTEGER[]` or
  `STRUCT(...)`, and as keys of groups and sorts (#521, #535, #583, #589, #679, #703, #776, #788, #809, #823, #828, #872).
- **Windows** with `ROWS`, `RANGE` and `GROUPS` frames, `EXCLUDE`, `FILTER`, `DISTINCT` and `IGNORE NULLS` (#372).
- **Aggregates:** `median`, quantiles, `string_agg`, `list`, `arg_max`, ordered `first` and `last`, `corr`, `regr_slope`,
  `bit_and`, `count_if` and more (#386, #390, #425, #469). Several quantiles of one column of numbers or times share their work
  if they stand side by side in the `SELECT` (#1107). If times are equal, `first` and `last` take the row that comes first or
  last in the table or file. After a join, add a second key to the order (#781). `sum` of a `BOOLEAN` counts the rows where it
  is true, as in `sum(amount > 100)` (#967).
- **Functions** for dates, text, bits and trigonometry, such as `strftime`, `time_bucket`, `string_split`, `s[2:4]`, `md5` and
  `^` (#389, #398, #465, #767, #777, #860). Whole numbers with up to 38 digits (#721) and types such as `TIMESTAMP_NS` (#471).
- **Booleans** with `<`, `<=`, `>` and `>=`, where `false` is less than `true`, also in Python and C++. The hour, minute and
  second of a `DATE`, which are 0, and `date_trunc('hour', a_date)` (#930).
- **Short forms** of DuckDB: `* EXCLUDE`, `* REPLACE`, `FROM t`, `UNION BY NAME` (#369), aliases in `WHERE`, `HAVING` and
  later outputs (#367), quoted literals beside numbers and dates (#523), more casts (#391, #512).

### New in Python and C++

**For time series.** The names in brackets are those of C++:

- `asof_join` (`AsofJoin`) finds the latest row at a time, such as the quote that was valid for each trade (#527, #528).
  `window_join` (`WindowJoin`) aggregates the rows around a time (#599).
- `fill_gaps` (`FillGaps`) adds the rows that are missing between two times, such as a bar for each minute without a trade.
  It carries the last value on, or puts in 0 (#873).
- `time_bucket` (`TimeBucket`) gives the start of the bucket, as in `time_bucket(timedelta(minutes=15))` (#875).
  `last(order_by="ts")` (`Last`) gives the last value of a group, such as a closing price (#874).
- `range_between(-timedelta(minutes=10), 0, exclude="following")` stops a window frame at the current row. Without it, a
  trade also sees later trades of the same moment (#772).
- `ewm_mean` averages with weights that fall with age (#658).

**Also new in Python:**

- Window frames, `median`, `list_agg` and most of the new functions of SQL as methods.
- `group_by()` without keys takes all rows as one group for every aggregate, and `select()` takes `count_distinct()` (#890).
  `tables=` accepts any mapping (#891). `scan_vortex()` takes folders and patterns (#893).
- **Values for a statement:** `qe.sql("SELECT * FROM orders WHERE region = ? AND amount > ?", params=("east", 50))`, also with `$1` and
  in `Session.sql()` and `execute()`. They are never read as SQL. In C++, `Session::Sql` and `Execute` take a list of `Value`. A
  parameter can also stand after `LIMIT`, `OFFSET` and `FETCH FIRST`, also with ADBC (#944).
- A query from `from_arrow()`, `from_polars()` or `tables=` over a PyArrow table or `ChunkedArray`, a Polars frame or a pandas frame can
  run any number of times. Before, the second time was an error. A stream still runs once (#938, #968).
- Wheels for Python 3.15 (#440). Programs end cleanly while a query still runs (#481).

### Parquet, Arrow and ADBC

- **Reads** Brotli (#370), timestamps in milliseconds and nanoseconds (#610) and the older `INT96` (#801), times of day
  (#779), FLOAT16 and columns of only NULL (#814), bytes of a fixed length, and UUID, JSON and ENUM as strings (#892), and the
  delta pages that DuckDB 2.0 writes for `INTEGER` (#368). A UUID only equals a string in lower case with hyphens. A
  file can have columns of a type that we do not support, if the query does not read them (#774).
- **Writes** bounds for more types of columns (#452), timestamps with all four units, where seconds become milliseconds
  (#701), times of day (#702), and Zstd levels 1 to 22 with `compression_level` (#713). Timestamps also get the old
  annotation, which some older readers need (#701).
- **Smaller files** (#705, #712, #762). A string, `DOUBLE` or `INTEGER` column that repeats up to about 16,000 different values
  now has one dictionary for each row group. A million rows with 3,000 different strings of 25 bytes take 1.8 instead of
  6.9 MB, and most queries read them faster. Two things can get slower: a query that fetches a single row with short strings,
  and writing some of the columns.
- **ADBC** can append rows whose columns differ from the table only in whether they may be NULL, or in metadata. A NULL for a
  `NOT NULL` column is still an error (#672). With a `None` among the parameters, an error names the mistake in the statement, such as a
  mistyped column. 0.5.1 called it "incompatible SQL types" (#978).
- `sink_parquet(path)` and `COPY` without `overwrite` also work on file systems without hard links, such as exFAT. The few that
  cannot do it give an error that says that `overwrite=True` works (#1041).
- **Long texts and blobs** can be written. A table with values of hundreds of kilobytes, such as images, ended with "Parquet page
  exceeds format limit". Now a page takes about 16 MiB, so writing and reading such files also needs less memory (#1053).

### Less memory

- **Parquet with many threads.** Each thread used to take a row group, whatever the limit was. Now only as many read as
  the memory allows, and long strings are taken in smaller pieces (#668, #765, #855, #865). These are the smallest memory
  limits for one query that worked in all of three runs, with 16 threads and no spill directory. We tried steps of a third
  to a half:

  | | 0.5.1 | Now |
  | --- | ---: | ---: |
  | All rows after a filter, 12 columns, 40 row groups | 48 MiB | 3 MiB |
  | `GROUP BY` a string, 4 row groups | 6 MiB | 1 MiB |
  | `count(*)` behind `upper(s) LIKE '%99%'` | 6 MiB | 0.25 MiB |

- **`GROUP BY` with long texts that many groups share.** 80,000 groups with one of four texts of 2,000 bytes needed more than
  128 MiB without a spill directory, and now need 16 MiB (#979).
- **With a spill directory**, a part of a query that is read more than once goes to disk too. A window over 3 million rows,
  read twice, failed with 32 MiB and now works with 0.5 MiB (#627). A sort behind a join goes to disk only if its own rows
  need that (#868), and it no longer fails when the join has taken the memory (#1039).
- **What needs more,** over tables in memory:
    - Grouping by tens of millions of growing whole numbers takes up to about 1.9 times the memory, and is four to five times as
      fast. A `sum` and a `count(*)` for each of 30 million ids took 2.8 to 3.1 instead of 1.7 GiB, and about 200 instead of
      835 ms with 8 threads.
    - `count(*)` or `DISTINCT` for a few million whole numbers in no order, of which a few later ones are very far away from the
      others, takes up to three times the memory and up to about 1.6 times as long.
    - With 16 threads, `count(*)` for each of a few million ids in no order can take up to twice the memory, in half the time.
    - `INTERSECT` and `EXCEPT` of millions of numbers take about a tenth more.

    With a tight limit and no spill directory, such a query can fail although it worked in 0.5.1. A spill directory or a larger
    limit helps.

### Faster

We compared the packages of 0.5.1 and 0.6.0 on a dual 64-core EPYC 7763, in warm sessions. These are the seconds for all
queries of a suite together, first with 0.5.1 and then with 0.6.0:

| | Parquet files | 1 thread | 8 threads | 128 threads |
| --- | --- | ---: | ---: | ---: |
| TPC-H, scale factor 10 | ordinary | 38.3 → 38.0 | 5.21 → 5.03 | 2.13 → 1.39 |
| | newer encodings | 39.0 → 13.4 | 5.28 → 1.90 | 2.11 → 1.43 |
| TPC-H, scale factor 100 | ordinary | 404 → 393 | 54.4 → 50.9 | 17.5 → 7.76 |
| ClickBench | ordinary | 199 → 142 | 30.2 → 20.4 | 13.0 → 5.47 |
| | newer encodings | 237 → 137 | 41.1 → 20.7 | 25.7 → 6.61 |

- **With few threads, the files decide.** Over Parquet files as most programs write them today, TPC-H takes only 1 to 6 % less
  time, because most of the work is to unpack Zstd. Over files with the newer encodings, which store the differences between
  neighboring numbers, it takes about two thirds less. A preview of DuckDB 2.1 wrote these files.
- **With 128 threads** nearly all queries are faster over both kinds of files, because more of the threads find work.
- **ClickBench** takes 29 to 58 % less time over ordinary files, and 42 to 74 % less over the others.

Each query counts with its fastest warm run in a round, and with the median of two to five rounds. With one thread, TPC-H at
scale factor 100 and ClickBench had only one round. The [benchmarks page](benchmarks.md) compares Quixote with other engines. It
shows medians over whole sessions with a build of our own, so its times for the same case are a little longer. The times for
DuckDB that came with 0.5.0 and 0.5.1 were too high, and the page has new ones (#404).

Some single queries gain much more. We ran 0.5.1 and this version in turns, with 8 threads on a busy workstation. In the weakest
of six rounds, these were:

- **at least 100 times faster:** an `INSERT` of 5,000 rows of `VALUES` (#601);
- **at least 30 times:** `min`, `max` and `count` of a Parquet column, answered from the footer (#637), an `UPDATE` of one row in
  5 million (#683), `GROUP BY ... LIMIT 10` without `ORDER BY` (#381), and `ILIKE '%text%'` (#640);
- **at least 10 times:** `ORDER BY` with a large `LIMIT` (#654) or on a column that already rises (#607), regular expressions that
  only match (#644), and `executemany()` through ADBC (#651);
- **at least 3 times:** strings with few values from Parquet (#413, #594), `count(s)` where a file has no NULL (#851), moving sums
  (#468), and `CASE` and sorts with strings (#638, #639, #477).

Joins get a better order if a filter picks a range of keys and the tables cover different ranges, such as one year of a
calendar that is much longer than the sales. This needs Parquet files, and a few queries get a worse order (#763).

Also faster:

- registering an Arrow table with strings (#898);
- groupings with many groups (#737, #749, #887), also by ids in no order to which newer ones were added: `count(*)` for each of 3
  million took about 17 instead of 67 ms with 8 threads (#1069);
- `DISTINCT` over whole numbers that lie far apart (#895), and joins that carry strings (#854);
- queries that only select columns of a table in memory, with 32 threads or more. With 8 threads, a few take a little longer (#911);
- windows in which one value of `PARTITION BY` has most of the rows (#915), and `lag` (#613), both with many threads;
- Snappy and LZ4 files (#598, #681), files with a few large row groups, as PyArrow writes them by default (#501, #503, #542,
  #786), and writing Parquet with more than about 30 threads (#955);
- several queries at once (#596, #754, #879), and queries with very many threads (#864).

**What can disappoint:**

- **Small statements take about 30 % longer to plan,** because SQL can do much more now. Five of them take 184 instead of 140 µs
  together with one thread, and run about as fast as before (235 instead of 225 µs). You can notice this if you run thousands of
  them one after another (#923, #924, #927, #928).
- **Two queries of TPC-H at scale factor 10 are slower with 128 threads:** query 16 (72 instead of 58 ms) and query 22 (62
  instead of 49 ms).
- **A `GROUP BY` of integers that spread widely, with one thread and a limit of 40 GiB or more for the query,** can take far more
  memory. ClickBench query 35, counted from 0, takes 9.1 instead of 0.7 GiB, and 3.8 instead of 2.4 s. With a limit of 20 GiB or
  less, or with more threads, it is as before.
- **A `LEFT JOIN` whose `WHERE` drops the rows without a partner** is now planned as a `JOIN`, and a few of these queries get a
  worse plan than in 0.5.1.
- **A join that goes to disk** gains much with up to 64 threads, but hardly anything with 128, so give it fewer (#1050).
- **On a Mac,** files that are compressed with Zstd are read more slowly than they could be, as in 0.5.1, because of the compiler
  that builds the package. With a newer one, TPC-H at scale factor 100 takes about 9 % less time on an M5 Max. We changed
  that in [0.7.0](#faster-070).

**On a machine with two sockets, set [`cpu_threads`](python.md#runtimes-sessions-and-limits) yourself.** The default takes all
hardware threads. In our measurements with TPC-H on a dual 64-core EPYC 7763, that was the slowest choice. Try one thread for
each core, and fewer if your queries are small.

### For C++ applications (experimental)

- Supply tables, catalogs, scalar functions, table functions and aggregates of your own (#377, #419, #464, #546, #674),
  and learn which columns, values and keys a query needs (#387, #514, #530). A scalar function can take an aggregate in the
  same `SELECT`, as in `estimate(sketch(users))` (#883).
- A catalog of yours can give all tables of a statement from one moment, and older versions of a table with
  `FROM lake.s.t AT (VERSION => 3)` or `AT (TIMESTAMP => ...)` (#671).
- SQL can change such a catalog, each statement as a whole or not at all: `INSERT INTO lake.s.t SELECT ...` (#710), `CREATE TABLE`,
  also with `AS SELECT`, and `DROP TABLE` (#929), and `UPDATE` and `DELETE` (#941). For the last two, your catalog says what
  identifies a row, such as a key, or the file and the place in it. A Parquet scan can give you both numbers. `MERGE` does not
  work there yet.
- Read Parquet files from your own storage and write them there (#697, #669), and scan the files of a table format, with
  field IDs, hidden rows and older types (#662, #670).
- If your storage takes 1 ms or longer for each request, a query waits for up to 32 row groups at once and not only for one
  with each thread. That is faster and needs more memory. `max_contexts` sets the number yourself (#706).
- A `Session` gives each query 128 MiB if you name no limit. With 32 threads or more, that lets only some of the threads read a
  Parquet file at a time, so that the memory is enough (#855). This can make a scan slower. A larger `query_memory_limit` avoids it (#1057).
- Reads of your sources and files, and calls of your scalar functions, run on threads of their own. So they can wait for a
  server without taking a CPU thread from other queries, but the query keeps its memory meanwhile (#697). Aggregates and the
  callbacks of a cancel must not wait. [Extend Quixote from C++](cpp.md) says it for each call.

## 0.5.1

<small>2026-12-16</small>

Adds the SQL `version()` built-in, documents installing the standalone ADBC
driver with `dbc`, publishes the `0.5.0` multi-host benchmark charts, and adds
the Quixote logo and favicon across 5 merged pull requests since 0.5.0.

- **SQL `version()` function.** Added a zero-argument, case-insensitive
  `version()` scalar function returning the Quixote release string as `VARCHAR`,
  matching `quixote.__version__` (#346).
- **ADBC `dbc` installation guide.** Documented installing the standalone ADBC
  driver with `dbc install quixote` and using it across languages via ADBC
  Quickstarts, alongside a runnable `examples/adbc_dbc.py` example (#349).
- **Published `0.5.0` benchmark charts and branding.** Refreshed the published
  TPC-H SF 100 and ClickBench charts and documentation across AMD EPYC 7763,
  Apple M5 Max, and AMD Ryzen AI 9 HX 370 for `0.5.0` (#347), and added the
  slatted-windmill logo and favicon to the documentation site (#350, #351).

!!! warning "Correction, 2026-12-26"

    On 2026-12-22 we withdrew the DuckDB times and every chart that showed one
    (#404). Our script made DuckDB plan each query twice, and we did not mention its
    option to keep footers in memory. [What went wrong](benchmarks.md#corrections)

## 0.5.0

<small>2026-12-14</small>

32–64 core Parquet and execution scaling improvements, Vortex scan and
aggregation optimizations across 8–64 cores, and public-repository PR benchmark
hardening across 17 merged pull requests since 0.4.1.

- **32–64 core Parquet & engine scaling.** Split large Parquet row groups across
  workers when row-group pruning leaves cores idle (#343), reduced 64-core
  contention in radix grouping, memory claims, and ordered pipelines (#339),
  coalesced shared join inputs to shorten multi-way join replay (#340), cut peak
  working memory for dense group counts across many worker contexts (#342), and
  kept narrow integer `AVG` totals inline in group accumulators (#344).
- **Vortex scan, filter & grouping performance.** Pushed selective filters
  before row export (#332), deferred payload reads until selective filters pass
  (#333), filtered Vortex string views before copying selected rows (#334),
  reduced copying on high-pass scans (#335), switched non-wrapped budget balance
  reads to lock-free checks (#336), sped up Vortex decimal scans, fixed-width
  aggregates, grouping, and distinct counts (#331, #337, #338), reduced Vortex
  memory use and fixed the customer join order in TPC-H Q18 (#330), and added
  Vortex user documentation and 8–64 core format comparison charts (#329, #341).
- **Benchmark poller hardening.** Updated `benchmarks/tpch/pr_smoke.py` to match
  both head and base repositories against the configured target repository and
  require live `admin`, `maintain`, or `write` collaborator permission for
  GitHub `User` accounts before tracking, fetching, or running PR benchmarks
  (#328).

## 0.4.1

<small>2026-12-14</small>

Packaging qualification fix and benchmark/documentation updates following the
unreleased `v0.4.0` tag.

- **Wheel qualification fix.** Synced the optional Vortex test skip allowlist
  in `scripts/wheel_manifest.py` with the three tests added in #319/#320 and
  added PR CI skip-parity validation (#323) so all 12 Linux, macOS, and Windows
  release wheels qualify for PyPI publication.
- **Benchmarks & docs.** Added verified 43/43 chDB 4.5.1 ClickBench results
  and charts across AMD EPYC 7763, Apple M5 Max, and AMD Ryzen AI 9 HX 370
  (#325), promoted the tabbed TPC-H and ClickBench results onto the
  documentation homepage (#324), and standardized the three-phase BenchDB
  benchmark runners (`benchmarks/{tpch,clickbench}/benchdb_runner.py`, #326).

## 0.4.0

<small>2026-12-13</small>

!!! note "Not published"

    0.4.0 is only a tag. Its packages were never on PyPI. Install 0.4.1 or later,
    which has all of these changes.

Broad SQL dialect expansion, opt-in direct querying of local Polars and Arrow
tables, ClickBench 43-query support, parallel radix sorting and window
partitioning, radix-partitioned SwissTable grouping, and Parquet/Vortex/Arrow
performance and memory improvements across 118 merged pull requests since 0.3.0.
The Python, C++, and SQL interfaces remain experimental and will change.

- **Direct Polars & Arrow SQL querying.** Added opt-in `python_tables=True` to
  `qe.sql()`, `qe.execute()`, `Session.sql()` and `Session.execute()` (when
  `tables=` is omitted) to resolve missing unqualified table names from the
  caller's Python locals and globals (catalog objects and `tables=` remain the
  default, and `CREATE VIEW` reads only catalog objects). Added
  `qe.from_polars()` / `Session.from_polars()`, an actionable error when a
  `polars.LazyFrame` is passed without `.collect()`, and recursive Arrow
  normalization for nested Polars columns (`list[str]`, structs with strings,
  `list[Categorical]`, and maps with string views or dictionary keys).
- **Broader SQL dialect & functions.** Added `ROLLUP`, `CUBE`, `GROUPING SETS`
  and `GROUPING()`, `QUALIFY`, `GROUP BY ALL`, `SELECT DISTINCT ON`, named
  `WINDOW` clauses, `percent_rank()`, `cume_dist()`, `ntile(n)`, `bool_and` and
  `bool_or` aggregates and windows, `sum(DISTINCT)` and `avg(DISTINCT)`,
  `TRY_CAST` (with C++ `Expr::TryCast` and Python `expr.try_cast`), `SIMILAR TO`
  and regex operators (`~`, `!~`, `~*`, `!~*`), non-literal `LIKE`/`ILIKE` with
  `ESCAPE`, quantified `ANY`/`SOME`/`ALL` and tuple `IN`/`NOT IN` subqueries,
  `IN`/`EXISTS` in `OR`/`NOT`/`CASE`/`SELECT`/`HAVING`, runtime interval
  arithmetic and multi-unit `date_diff`, `extract` (`dow`, `doy`, `week`,
  `quarter`, `epoch`), `date_trunc` (`week`, `quarter`), statement-consistent
  `current_date`, `current_timestamp`, `now()` and `today()`, date/time/string
  casts with DuckDB-aligned rounding, string functions (`left`, `right`, `lpad`,
  `rpad`, `repeat`, `reverse`, `initcap`, `ascii`, `chr`, `translate`, `strpos`,
  `instr`, `position`), `greatest`, `least`, `ifnull`, `nvl`, `iff`, `typeof`,
  scalar math functions and `//` integer division, and aggregates inside window
  `PARTITION BY` and `ORDER BY`.
- **Parallel sorting, windows & grouping.** Parallelized stable radix ordering
  for full sorts and windows, halved 64-bit sort index entries and skipped
  already-ordered radix passes, parallelized sort output materialization and
  independent window partitions, and added typed window accumulation with
  streaming partition retirement. Enabled radix-partitioned grouping on
  SwissTable with interned string IDs, lock-free query memory allocation,
  transparent huge page hints on Linux, lower peak memory on high-cardinality
  `GROUP BY` and `COUNT(DISTINCT)`, faster string/binary hash joins, and faster
  regex NFA execution, `REPLACE` and `SPLIT_PART`.
- **SQL planner improvements.** Added selective `HAVING` join sizing, reused
  joined rows for correlated aggregates, simplified non-nullable `NOT IN`,
  deferred wide lookup columns until after ranking grouped results, skipped
  redundant `GROUP BY` keys, and shrunk inner join builds with broader filter
  pushdown. On 64-core AMD EPYC 7763 TPC-H SF 100, unmodified SQL dropped from
  16.15 s (`2.7 GiB` peak) to 13.69 s (`2.4 GiB` peak), and hand-written plans
  dropped from 11.97 s to 10.93 s.
- **Parquet, Vortex, Arrow & Windows.** Reduced Parquet writer CPU time and
  peak working memory, added AVX2 unpacking for 1-to-24-bit Parquet dictionary
  indices, decoded narrow dictionary integers directly into output buffers,
  cut scratch memory on filtered Parquet string and dictionary reads, and reused
  matching Parquet schemas across files. Added compressed string filter pushdown
  and join-key pre-filtering on Vortex scans plus Vortex profile attribution,
  faster Arrow string/binary/list imports and Python profile exports, 64-bit
  word-at-a-time string hashing on Windows, and cancellation race fixes in ADBC
  scripts and SQL startup.

## 0.3.0

<small>2026-12-09</small>

Streamlined Python and ADBC ergonomics with host-sized defaults, a cost-based
SQL optimizer, faster sorting, string, `GROUP BY`, and join execution, Parquet
glob scans, and optional Vortex support. The Python, C++, and SQL interfaces
remain experimental and will change.

- Python queries no longer require setting up a `Runtime` and `Session` first.
  Top-level helpers (`qe.sql`, `qe.execute`, `qe.register`, `qe.unregister`,
  `qe.tables`, `qe.from_arrow`, `qe.scan_parquet`, `qe.scan_vortex`) use a
  lazily created default session on a shared default runtime, and `qe.Session()`
  without arguments creates an isolated catalog on that same default runtime.
  Importing `quixote` still starts no threads, and `atexit` and POSIX `fork`
  hooks clean up the default runtime automatically. Use `qe.default_runtime()`,
  `qe.default_session()`, `qe.set_default_session()` and
  `qe.close_default_session()` to inspect or replace the defaults, or set
  `QUIXOTE_CPU_THREADS`, `QUIXOTE_IO_THREADS`, `QUIXOTE_MEMORY_LIMIT` and
  `QUIXOTE_QUERY_MEMORY_LIMIT` before the first call.
- `qe.Runtime()` and the ADBC driver now default to host-sized capacities rather
  than 1 CPU thread and 512 MiB: all available process/cgroup CPUs,
  `clamp(cpu_threads, 1, 8)` I/O threads, and 80% of host/cgroup RAM, with
  `Session` and ADBC query budgets defaulting to one quarter of the runtime
  memory limit. Read the resolved settings from `Runtime.cpu_threads`,
  `Runtime.io_threads`, `Runtime.memory_limit`, `Session.runtime`,
  `Session.query_memory_limit`, and ADBC `AdbcDatabaseGetOption` /
  `AdbcDatabaseGetOptionInt`. In C++, `RuntimeOptions{}` keeps its explicit
  defaults, and `RuntimeOptions::HostDefaults()`, `DefaultIoThreads()` and
  `DefaultQueryMemoryLimit()` provide the same host sizing.
- Added zero-dependency `.to_arrow()` and `.to_polars()` helpers on `Query` and
  `Result`, `.to_arrow()` on `Batch`, `Schema.names`, readable `repr()` output
  on `Runtime`, `Session`, `Query`, `Result` and `Batch`, and clearer working
  memory limit errors that show the budget and suggest raising `memory_limit`
  or using `stream()`.
- One `COUNT(DISTINCT x)` beside `count`, `sum`, `min` or `max` no longer
  sorts the whole input on one thread. `SELECT count(*), count(DISTINCT
  o_custkey) FROM orders` over 15 million rows takes about 18 ms where it took
  about 1.3 seconds, and grouped forms are about 6 times faster. Where nearly
  every row has its own distinct value the query now uses 2 to 2.5 times
  the memory. An average, or a second distinct column, still sorts.
- `upper`, `lower`, `||`, `concat_ws` and `replace` no longer get slower as
  threads are added. Over 1.5 million rows on 16 threads they take 15 to
  50 ms where they took 0.8 to 2.8 seconds, and they are 1.4 to 1.9 times
  faster on one thread.
- `GROUP BY` on string columns with many distinct values is 1.5 to 1.8 times
  faster, up to 2.5 times with several string keys, and uses 25 to 40% less
  memory. Grouping 1.5 million customers by name takes about 50 ms where it
  took about 90 ms, and by five columns, four of them strings, about 210 ms
  where it took about 530 ms.
- An expression that fails on a row now names what failed. A filter on
  `a % b` with a zero divisor reports an invalid modulo, and a cast of a
  value that does not fit reports `cast overflow: a value does not fit
  int32`. Before, the message depended on where the expression was used: a
  filter reported "decimal arithmetic overflow" and an aggregate "aggregate
  operand overflow", whatever had gone wrong.
- SQL can subtract two dates and add days to a date: `l_receiptdate -
  l_shipdate` is a number of days, and `o_orderdate + 7` a date. Both raised
  a type error before.
- A correlated subquery whose aggregate reads a column of the outer query,
  such as `(SELECT sum(o2.amount * customer.rate) FROM orders o2 WHERE
  o2.cust = customer.id)`, now raises `NotImplementedError` with the
  position of the subquery. It failed before with `unknown field` and an
  internal column name. Multiply outside the aggregate where that means the
  same: `sum(o2.amount) * customer.rate`.
- `ORDER BY` without `LIMIT` is 4 to 7 times faster. One million rows by an
  integer key take about 90 ms where they took about 620 ms. A window
  function sorts its input the same way, and a query with one is about 3
  times faster. The order of the result, ties included, is unchanged.
- Filtered Vortex queries copy only the rows that pass: on one thread TPC-H
  Q1 over SF 10 Vortex files is about 3 times faster and Q6 about 5 times
  faster. Vortex's buffers count against the query's memory limit while a
  scan holds them.
- A subquery that compares a row with the other rows of its group no longer
  reads the table a second time, when the outer query joins that table to one
  with a declared primary key. `WHERE amount > (SELECT avg(o2.amount) FROM
  orders o2 WHERE o2.cust = customer.id)` over orders joined to a few
  customers is about 1.3 to 1.6 times faster, and so is TPC-H Q17 through
  SQL.
- A `GROUP BY` over a join that only looks up a table with a declared primary
  key now groups first and looks the table up once for each group. A query
  that sums orders for each customer and lists the customer's name and
  address is about 2 to 6 times faster and uses far less memory, and TPC-H
  Q10 through SQL is about 1.5 times faster. The aggregates must read only
  the grouped rows, and the looked-up table must not be filtered.
- A table can declare its primary key: `session.register(name, source,
  primary_key=[...])` in Python, `Session::DeclarePrimaryKey` in C++, and
  `ALTER TABLE name ADD PRIMARY KEY (...) NOT ENFORCED` in SQL and ADBC.
  Quixote trusts the key without checking it. A `GROUP BY` that lists the key
  and other columns of its table then compares the key alone, which makes
  grouping by a key plus long strings such as names and addresses about twice
  as fast. Writing to the table removes the key. See
  [Declare a primary key](sql.md#declare-a-primary-key).
- `DESCRIBE name` has a fourth column, `key`, that marks the columns of a
  declared primary key with `PRI`.
- `query.explain()` and `EXPLAIN` separate a group's keys from the values
  computed for each group with a semicolon: `group [k; total, n]`.
- `any_value()` in a `GROUP BY` returns a non-nullable column when its input
  is non-nullable. It was always nullable before.
- `ANY_VALUE` of a string column with few distinct values, such as a status or
  a category, uses about a third less memory in a `GROUP BY` with many groups
  and runs about 1.2 times faster. Groups that pick the same text now share
  one copy of it.
- `MIN`, `MAX` and `ANY_VALUE` of a string column in a `GROUP BY` with many
  groups are about 10 times faster on many threads. Each group's value was
  allocated under a lock that every thread shared.
- Comparing a decimal column with a literal that has fewer decimal places,
  such as `l_quantity <= 11`, is about twice as fast where the comparison
  sits inside an `OR` or another expression. The literal is now converted to
  the column's scale once, not for every row.
- A filter with `OR` between comparisons is faster when an earlier condition
  has already removed most rows: TPC-H Q19 through SQL runs about 1.2 times
  faster. Each side of the `OR` is now checked only for the rows the other
  side has not already accepted.
- Vortex queries with decimals or filters are faster: TPC-H Q1 over SF 10
  Vortex files on 8 threads went from 1.7 to 0.76 seconds. Decimals of at most
  18 digits are kept in eight bytes, filtered rows are packed before later
  steps, and string views from Vortex or any Arrow input convert to Quixote's
  layout faster.
- Reading a dictionary-encoded Parquet string column whose values all have
  the same length is about 20% faster. Such columns hold codes, padded
  identifiers, UUIDs and the like.
- `GROUP BY` on string keys is about 1.5 times faster when most rows start a
  new group. A worker thread no longer looks such strings up in its own table
  before the merge looks them up again. A string column with few values, and
  a query on one thread, work as before. A profile shows the affected batches
  as `GroupBy.Append`.
- Vortex scans now decode on all of a query's CPU threads. Before, they decoded
  only on the I/O threads, one by default, so adding threads barely helped. TPC-H
  Q1 over SF 10 Vortex files with 32 threads went from 4.0 to 0.48 seconds.
- `GROUP BY` on string keys is 5 to 10% faster with many groups. Each distinct
  key's hash is now computed once and kept; before, it was computed again
  whenever the key was looked up, compared or merged.
- `GROUP BY` on a decimal column of at most 18 digits is about three times
  faster and uses about half the memory. Such a key is now grouped by its
  value like an integer; before, it was handled like a string.
- Fixed a cancelled query that could leave an imported Arrow stream unreleased
  until its `Query` object was destroyed. It happened when the cancel arrived
  just after the stream's `get_next` callback returned.
- A semi join, or an inner join that only filters, with a large build side now
  prepares its scan filter on all worker threads. With 32 threads a join of
  `lineitem` to a 15M-key build runs about 1.7 times faster at SF 10.
- Right semi and anti joins, and the unmatched rows of right and full outer
  joins, are now emitted by all worker threads after the probe, in full
  batches. One thread emitted them before, one build batch at a time. TPC-H
  Q21 through SQL runs about 1.3 times faster at SF 10 with 32 threads.
- Right and full outer joins, and a SQL `LEFT JOIN` that the planner runs with
  the preserved table as the hash-build side, now probe on all worker threads.
  Before, each thread recorded its matched rows while holding the join's lock.
  At SF 10 with 32 threads such joins run 1.4 to 3 times faster, and TPC-H Q13
  through SQL about 1.4 times faster.
- `GROUP BY` with many groups now uses every worker thread to merge the
  threads' partial results, where it used at most eight, and to free them,
  where it used one. With 32 threads, queries with 50,000 to 15 million groups
  run 1.3 to 3 times faster, and TPC-H Q10 through SQL about 2 times faster.
- Fixed wrong results when one query reads the same relation twice and that
  relation has a `LIMIT`, a window function, `any_value` or a floating-point
  aggregate. A CTE with `LIMIT` that was joined to itself could return rows
  from two different samples. Such a relation is now evaluated once. A table
  registered from a one-shot Arrow stream can also be named twice in one
  statement; it failed before with `stream input has already been executed`.
- SQL `OR` conditions across joined tables now filter each table before the
  join when their arms use constant arithmetic or casts, such as
  `l_quantity <= 1 + 10`. TPC-H Q19 runs about 19 times faster at SF 10.
- Added metadata-only cardinality estimation (using Parquet row-group bounds
  and filter selectivity), DPccp cost-based join ordering with equality
  equivalence classes, per-leaf `OR` filter extraction, selective single-leaf
  `IN` subquery pushdown, and automatic build-side flipping for outer,
  semi/anti, and correlated scalar joins in the SQL planner.
- SQL correlated aggregate subqueries, such as
  `WHERE x < (SELECT avg(y) FROM t WHERE t.k = outer.k)`, aggregate only the
  keys the outer query has when the outer query is the smaller side. TPC-H Q17
  runs about 9 times faster at SF 10 and uses about 1% of the working memory;
  Q20 runs about 5 times faster.
- Added optional Vortex file read and write support (`QUIXOTE_BUILD_VORTEX=ON`),
  exposing C++ `ScanVortex`, `WriteVortex`, `EnableVortexSql`, and
  `RegisterVortex`, Python `Session.scan_vortex` and `Query.sink_vortex` /
  `write_vortex`, and SQL `read_vortex(...)` and `COPY ... (FORMAT VORTEX)`.
- `ORDER BY ... LIMIT` (`TopK`) now runs per-context local heaps in parallel
  across worker threads (merging local winners at EOF while preserving exact
  source-order tie breaking) and uses first-key scalar screening for multi-key
  sorts, lifting the 512-row parallel multi-key cap on late-materialized top-K.
- Eligible `ORDER BY ... LIMIT` queries over Parquet and Vortex files now use
  automatic late-materialized top-K (scanning sort keys and filter columns
  first, then fetching payload columns only for winning row positions while
  skipping untouched row groups and pages with or without Parquet page
  indexes).
- Parquet scans (`scan_parquet`, `register`, `read_parquet(...)`, and SQL
  `FROM 'path'` / `DESCRIBE 'path'` literals) expand `*`, `?`, `[...]`, and
  recursive `**` glob patterns, and `read_parquet(?)` accepts bound string
  parameters in ADBC prepared statements.
- Finished queries release their logical metadata charge, profiler reference,
  and session ownership before waking `Wait()` / `collect()` callers so
  `Runtime.stats()["metadata_logical_bytes"]` does not race with worker task
  teardown.
- Multi-threaded Parquet scans feeding `ORDER BY` and `ORDER BY ... LIMIT` now
  deliver batches out of order with source row ordinals instead of blocking
  behind the earliest row group, preserving exact tie order while scaling
  across worker threads.
- SQL queries with `ORDER BY ... LIMIT` where the sort key is not in the
  `SELECT` list now apply `LIMIT` before dropping the extra sort columns so
  sort-and-limit fuses into a top-K stage instead of sorting every row.
- SQL constant folding evaluates pure constant scalar expressions during
  binding so Parquet pruning and scan filters see literals directly, while
  deferring runtime errors until a row reaches the expression.
- Bare SQL integer literals in decimal arithmetic, comparisons, `CASE`, and
  `COALESCE` use their significant digit count (for example, `1 - l_discount`
  stays `DECIMAL(16, 2)` instead of widening to `DECIMAL(22, 2)`).
- `BETWEEN` and `BETWEEN SYMMETRIC` predicates participate in Parquet row-group
  and page-index pruning, contradictory-range short-circuiting, SIMD range
  selection, and fused decimal product reductions.
- Added physical `RightSemi` and `RightAnti` hash joins across the C++ API
  (`JoinType::RightSemi`, `JoinType::RightAnti`), Python API
  (`how="right_semi"`, `how="right_anti"`), and SQL (`RIGHT SEMI JOIN`,
  `RIGHT ANTI JOIN`), with runtime filter pushdown and Grace hash-join spill.
- Added whole-plan top-down column pruning across joins (all 9 join types,
  including residual filters and 0-column outputs), sorts, limits, windows,
  aggregates, `UNION ALL`, and shared subplans so unused columns are dropped
  before hash builds, sorts, and Parquet scans.

## 0.2.0

<small>2026-12-05</small>

The first release on PyPI. Install it with `pip install quixote-engine` and
import it as `quixote`. The Python, C++ and SQL interfaces are experimental and
will change.

- Wheels for CPython 3.11 through 3.14 on Linux x86-64 (`manylinux_2_28`),
  macOS 15 on Apple Silicon, and Windows x86-64. See [Install](installation.md).
- Run SQL with `session.sql()` and `session.execute()`: PostgreSQL-style
  queries, views, in-memory tables, `INSERT`, `UPDATE`, `DELETE` and
  `COPY ... TO` Parquet. DuckDB's TPC-H queries Q01 through Q22 run unchanged. See
  [SQL](sql.md).
- Query Quixote from ADBC tools with the ADBC 1.1 driver in the Python package.
  The driver passes the ADBC driver validation suite and does not load Python,
  Arrow C++ or Parquet libraries. See [ADBC](adbc.md).
- Build queries from Python or C++: filters, projections, all join types,
  grouped aggregates, window functions, set operations, sorting, top-K and
  linear-time UTF-8 regular expressions.
- Pass Arrow data in and out without copying through the Arrow C Data and C
  Stream interfaces: 19 scalar types plus struct, list, large list and map
  columns.
- Read and write Parquet without Arrow C++, with Zstd, Snappy, LZ4 and Gzip
  pages and row-group and page-index pruning. See [Parquet](parquet.md).
- Set a memory budget per query. Sorts, joins, grouped aggregates and set
  operations spill to disk when they outgrow it.
- Inspect per-operator time, rows and memory with `QueryProfile`, and export
  OTLP JSON or Perfetto traces. See [Profiling](profiling.md).
- Embed the engine in C++ with standalone SDKs for Linux and macOS. The Windows
  SDK is not yet qualified. See [C++](cpp.md).
