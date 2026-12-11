"""ClickBench schema, 43 official SQL queries, and comparison metadata.

Queries follow the ClickHouse/ClickBench DuckDB/SQL specification with
double-quoted ClickBench column names so Quixote, DuckDB, DataFusion, and chDB
can execute the same SQL over identically typed Parquet files.

The only engine-specific function name difference is Q27/Q28 byte length:
Quixote, DataFusion, and chDB use standard `OCTET_LENGTH(col)`, while DuckDB
uses `STRLEN(col)` for UTF-8 byte length on VARCHAR columns.
"""
from __future__ import annotations

from dataclasses import dataclass

# All 105 ClickBench `hits` columns in official order, with normalized Arrow types.
# Raw ClickBench Athena-compatible Parquet stores string columns as binary,
# EventDate as uint16 days since epoch, and EventTime/ClientEventTime/LocalEventTime
# as int64 Unix seconds; `prepare.py` normalizes them once into typed Parquet.
CLICKBENCH_COLUMNS: tuple[tuple[str, str], ...] = (
    ("WatchID", "int64"),
    ("JavaEnable", "int16"),
    ("Title", "string"),
    ("GoodEvent", "int16"),
    ("EventTime", "timestamp[us]"),
    ("EventDate", "date32"),
    ("CounterID", "int32"),
    ("ClientIP", "int32"),
    ("RegionID", "int32"),
    ("UserID", "int64"),
    ("CounterClass", "int16"),
    ("OS", "int16"),
    ("UserAgent", "int16"),
    ("URL", "string"),
    ("Referer", "string"),
    ("IsRefresh", "int16"),
    ("RefererCategoryID", "int16"),
    ("RefererRegionID", "int32"),
    ("URLCategoryID", "int16"),
    ("URLRegionID", "int32"),
    ("ResolutionWidth", "int16"),
    ("ResolutionHeight", "int16"),
    ("ResolutionDepth", "int16"),
    ("FlashMajor", "int16"),
    ("FlashMinor", "int16"),
    ("FlashMinor2", "string"),
    ("NetMajor", "int16"),
    ("NetMinor", "int16"),
    ("UserAgentMajor", "int16"),
    ("UserAgentMinor", "string"),
    ("CookieEnable", "int16"),
    ("JavascriptEnable", "int16"),
    ("IsMobile", "int16"),
    ("MobilePhone", "int16"),
    ("MobilePhoneModel", "string"),
    ("Params", "string"),
    ("IPNetworkID", "int32"),
    ("TraficSourceID", "int16"),
    ("SearchEngineID", "int16"),
    ("SearchPhrase", "string"),
    ("AdvEngineID", "int16"),
    ("IsArtifical", "int16"),
    ("WindowClientWidth", "int16"),
    ("WindowClientHeight", "int16"),
    ("ClientTimeZone", "int16"),
    ("ClientEventTime", "timestamp[us]"),
    ("SilverlightVersion1", "int16"),
    ("SilverlightVersion2", "int16"),
    ("SilverlightVersion3", "int32"),
    ("SilverlightVersion4", "int16"),
    ("PageCharset", "string"),
    ("CodeVersion", "int32"),
    ("IsLink", "int16"),
    ("IsDownload", "int16"),
    ("IsNotBounce", "int16"),
    ("FUniqID", "int64"),
    ("OriginalURL", "string"),
    ("HID", "int32"),
    ("IsOldCounter", "int16"),
    ("IsEvent", "int16"),
    ("IsParameter", "int16"),
    ("DontCountHits", "int16"),
    ("WithHash", "int16"),
    ("HitColor", "string"),
    ("LocalEventTime", "timestamp[us]"),
    ("Age", "int16"),
    ("Sex", "int16"),
    ("Income", "int16"),
    ("Interests", "int16"),
    ("Robotness", "int16"),
    ("RemoteIP", "int32"),
    ("WindowName", "int32"),
    ("OpenerName", "int32"),
    ("HistoryLength", "int16"),
    ("BrowserLanguage", "string"),
    ("BrowserCountry", "string"),
    ("SocialNetwork", "string"),
    ("SocialAction", "string"),
    ("HTTPError", "int16"),
    ("SendTiming", "int32"),
    ("DNSTiming", "int32"),
    ("ConnectTiming", "int32"),
    ("ResponseStartTiming", "int32"),
    ("ResponseEndTiming", "int32"),
    ("FetchTiming", "int32"),
    ("SocialSourceNetworkID", "int16"),
    ("SocialSourcePage", "string"),
    ("ParamPrice", "int64"),
    ("ParamOrderID", "string"),
    ("ParamCurrency", "string"),
    ("ParamCurrencyID", "int16"),
    ("OpenstatServiceName", "string"),
    ("OpenstatCampaignID", "string"),
    ("OpenstatAdID", "string"),
    ("OpenstatSourceID", "string"),
    ("UTMSource", "string"),
    ("UTMMedium", "string"),
    ("UTMCampaign", "string"),
    ("UTMContent", "string"),
    ("UTMTerm", "string"),
    ("FromTag", "string"),
    ("HasGCLID", "int16"),
    ("RefererHash", "int64"),
    ("URLHash", "int64"),
    ("CLID", "int32"),
)

TIMESTAMP_COLUMNS: frozenset[str] = frozenset({"EventTime", "ClientEventTime", "LocalEventTime"})
DATE_COLUMNS: frozenset[str] = frozenset({"EventDate"})


@dataclass(frozen=True)
class ClickBenchQuerySpec:
    qid: int
    sql: str
    # Column indices (0-based) and descending flags for ORDER BY verification.
    # Empty for unordered or single-row queries.
    order_by: tuple[tuple[int, bool], ...] = ()
    limit: int | None = None
    offset: int = 0
    # True only when ORDER BY is absent and LIMIT selects arbitrary rows (Q17).
    unordered_limit: bool = False
    # True when ORDER BY key is not in the SELECT output and ties may swap values (Q24).
    order_by_unprojected: bool = False
    # True when ORDER BY fully determines the output row sequence even though a
    # prefix sort key is unprojected (Q26: ORDER BY EventTime, SearchPhrase).
    exact_sequence: bool = False


_Q29_SUMS = ", ".join(
    ['SUM("ResolutionWidth")'] + [f'SUM("ResolutionWidth" + {k})' for k in range(1, 90)]
)

CLICKBENCH_SPECS: dict[int, ClickBenchQuerySpec] = {
    0: ClickBenchQuerySpec(0, "SELECT COUNT(*) FROM hits"),
    1: ClickBenchQuerySpec(1, 'SELECT COUNT(*) FROM hits WHERE "AdvEngineID" <> 0'),
    2: ClickBenchQuerySpec(
        2, 'SELECT SUM("AdvEngineID"), COUNT(*), AVG("ResolutionWidth") FROM hits'
    ),
    3: ClickBenchQuerySpec(3, 'SELECT AVG("UserID") FROM hits'),
    4: ClickBenchQuerySpec(4, 'SELECT COUNT(DISTINCT "UserID") FROM hits'),
    5: ClickBenchQuerySpec(5, 'SELECT COUNT(DISTINCT "SearchPhrase") FROM hits'),
    6: ClickBenchQuerySpec(6, 'SELECT MIN("EventDate"), MAX("EventDate") FROM hits'),
    7: ClickBenchQuerySpec(
        7,
        'SELECT "AdvEngineID", COUNT(*) FROM hits WHERE "AdvEngineID" <> 0 '
        'GROUP BY "AdvEngineID" ORDER BY COUNT(*) DESC',
        order_by=((1, True),),
    ),
    8: ClickBenchQuerySpec(
        8,
        'SELECT "RegionID", COUNT(DISTINCT "UserID") AS u FROM hits '
        'GROUP BY "RegionID" ORDER BY u DESC LIMIT 10',
        order_by=((1, True),),
        limit=10,
    ),
    9: ClickBenchQuerySpec(
        9,
        'SELECT "RegionID", SUM("AdvEngineID"), COUNT(*) AS c, AVG("ResolutionWidth"), '
        'COUNT(DISTINCT "UserID") FROM hits GROUP BY "RegionID" ORDER BY c DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    10: ClickBenchQuerySpec(
        10,
        'SELECT "MobilePhoneModel", COUNT(DISTINCT "UserID") AS u FROM hits '
        'WHERE "MobilePhoneModel" <> \'\' GROUP BY "MobilePhoneModel" ORDER BY u DESC LIMIT 10',
        order_by=((1, True),),
        limit=10,
    ),
    11: ClickBenchQuerySpec(
        11,
        'SELECT "MobilePhone", "MobilePhoneModel", COUNT(DISTINCT "UserID") AS u FROM hits '
        'WHERE "MobilePhoneModel" <> \'\' GROUP BY "MobilePhone", "MobilePhoneModel" '
        'ORDER BY u DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    12: ClickBenchQuerySpec(
        12,
        'SELECT "SearchPhrase", COUNT(*) AS c FROM hits WHERE "SearchPhrase" <> \'\' '
        'GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10',
        order_by=((1, True),),
        limit=10,
    ),
    13: ClickBenchQuerySpec(
        13,
        'SELECT "SearchPhrase", COUNT(DISTINCT "UserID") AS u FROM hits '
        'WHERE "SearchPhrase" <> \'\' GROUP BY "SearchPhrase" ORDER BY u DESC LIMIT 10',
        order_by=((1, True),),
        limit=10,
    ),
    14: ClickBenchQuerySpec(
        14,
        'SELECT "SearchEngineID", "SearchPhrase", COUNT(*) AS c FROM hits '
        'WHERE "SearchPhrase" <> \'\' GROUP BY "SearchEngineID", "SearchPhrase" '
        'ORDER BY c DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    15: ClickBenchQuerySpec(
        15,
        'SELECT "UserID", COUNT(*) FROM hits GROUP BY "UserID" ORDER BY COUNT(*) DESC LIMIT 10',
        order_by=((1, True),),
        limit=10,
    ),
    16: ClickBenchQuerySpec(
        16,
        'SELECT "UserID", "SearchPhrase", COUNT(*) FROM hits '
        'GROUP BY "UserID", "SearchPhrase" ORDER BY COUNT(*) DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    17: ClickBenchQuerySpec(
        17,
        'SELECT "UserID", "SearchPhrase", COUNT(*) FROM hits '
        'GROUP BY "UserID", "SearchPhrase" LIMIT 10',
        limit=10,
        unordered_limit=True,
    ),
    18: ClickBenchQuerySpec(
        18,
        'SELECT "UserID", extract(minute FROM "EventTime") AS m, "SearchPhrase", COUNT(*) '
        'FROM hits GROUP BY "UserID", m, "SearchPhrase" ORDER BY COUNT(*) DESC LIMIT 10',
        order_by=((3, True),),
        limit=10,
    ),
    19: ClickBenchQuerySpec(
        19,
        'SELECT "UserID" FROM hits WHERE "UserID" = 435090932899640449',
    ),
    20: ClickBenchQuerySpec(
        20,
        'SELECT COUNT(*) FROM hits WHERE "URL" LIKE \'%google%\'',
    ),
    21: ClickBenchQuerySpec(
        21,
        'SELECT "SearchPhrase", MIN("URL"), COUNT(*) AS c FROM hits '
        'WHERE "URL" LIKE \'%google%\' AND "SearchPhrase" <> \'\' '
        'GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    22: ClickBenchQuerySpec(
        22,
        'SELECT "SearchPhrase", MIN("URL"), MIN("Title"), COUNT(*) AS c, '
        'COUNT(DISTINCT "UserID") FROM hits '
        'WHERE "Title" LIKE \'%Google%\' AND "URL" NOT LIKE \'%.google.%\' '
        'AND "SearchPhrase" <> \'\' GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10',
        order_by=((3, True),),
        limit=10,
    ),
    23: ClickBenchQuerySpec(
        23,
        'SELECT * FROM hits WHERE "URL" LIKE \'%google%\' ORDER BY "EventTime" LIMIT 10',
        order_by=((4, False),),
        limit=10,
    ),
    24: ClickBenchQuerySpec(
        24,
        'SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" <> \'\' ORDER BY "EventTime" LIMIT 10',
        limit=10,
        order_by_unprojected=True,
    ),
    25: ClickBenchQuerySpec(
        25,
        'SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" <> \'\' '
        'ORDER BY "SearchPhrase" LIMIT 10',
        order_by=((0, False),),
        limit=10,
    ),
    26: ClickBenchQuerySpec(
        26,
        'SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" <> \'\' '
        'ORDER BY "EventTime", "SearchPhrase" LIMIT 10',
        limit=10,
        exact_sequence=True,
    ),
    27: ClickBenchQuerySpec(
        27,
        'SELECT "CounterID", AVG(OCTET_LENGTH("URL")) AS l, COUNT(*) AS c FROM hits '
        'WHERE "URL" <> \'\' GROUP BY "CounterID" HAVING COUNT(*) > 100000 '
        'ORDER BY l DESC LIMIT 25',
        order_by=((1, True),),
        limit=25,
    ),
    28: ClickBenchQuerySpec(
        28,
        r"""SELECT REGEXP_REPLACE("Referer", '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, """
        'AVG(OCTET_LENGTH("Referer")) AS l, COUNT(*) AS c, MIN("Referer") FROM hits '
        'WHERE "Referer" <> \'\' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25',
        order_by=((1, True),),
        limit=25,
    ),
    29: ClickBenchQuerySpec(29, f"SELECT {_Q29_SUMS} FROM hits"),
    30: ClickBenchQuerySpec(
        30,
        'SELECT "SearchEngineID", "ClientIP", COUNT(*) AS c, SUM("IsRefresh"), '
        'AVG("ResolutionWidth") FROM hits WHERE "SearchPhrase" <> \'\' '
        'GROUP BY "SearchEngineID", "ClientIP" ORDER BY c DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    31: ClickBenchQuerySpec(
        31,
        'SELECT "WatchID", "ClientIP", COUNT(*) AS c, SUM("IsRefresh"), '
        'AVG("ResolutionWidth") FROM hits WHERE "SearchPhrase" <> \'\' '
        'GROUP BY "WatchID", "ClientIP" ORDER BY c DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    32: ClickBenchQuerySpec(
        32,
        'SELECT "WatchID", "ClientIP", COUNT(*) AS c, SUM("IsRefresh"), '
        'AVG("ResolutionWidth") FROM hits GROUP BY "WatchID", "ClientIP" '
        'ORDER BY c DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    33: ClickBenchQuerySpec(
        33,
        'SELECT "URL", COUNT(*) AS c FROM hits GROUP BY "URL" ORDER BY c DESC LIMIT 10',
        order_by=((1, True),),
        limit=10,
    ),
    34: ClickBenchQuerySpec(
        34,
        'SELECT 1, "URL", COUNT(*) AS c FROM hits GROUP BY 1, "URL" ORDER BY c DESC LIMIT 10',
        order_by=((2, True),),
        limit=10,
    ),
    35: ClickBenchQuerySpec(
        35,
        'SELECT "ClientIP", "ClientIP" - 1, "ClientIP" - 2, "ClientIP" - 3, COUNT(*) AS c '
        'FROM hits GROUP BY "ClientIP", "ClientIP" - 1, "ClientIP" - 2, "ClientIP" - 3 '
        'ORDER BY c DESC LIMIT 10',
        order_by=((4, True),),
        limit=10,
    ),
    36: ClickBenchQuerySpec(
        36,
        'SELECT "URL", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 '
        'AND "EventDate" >= \'2013-07-01\' AND "EventDate" <= \'2013-07-31\' '
        'AND "DontCountHits" = 0 AND "IsRefresh" = 0 AND "URL" <> \'\' '
        'GROUP BY "URL" ORDER BY PageViews DESC LIMIT 10',
        order_by=((1, True),),
        limit=10,
    ),
    37: ClickBenchQuerySpec(
        37,
        'SELECT "Title", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 '
        'AND "EventDate" >= \'2013-07-01\' AND "EventDate" <= \'2013-07-31\' '
        'AND "DontCountHits" = 0 AND "IsRefresh" = 0 AND "Title" <> \'\' '
        'GROUP BY "Title" ORDER BY PageViews DESC LIMIT 10',
        order_by=((1, True),),
        limit=10,
    ),
    38: ClickBenchQuerySpec(
        38,
        'SELECT "URL", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 '
        'AND "EventDate" >= \'2013-07-01\' AND "EventDate" <= \'2013-07-31\' '
        'AND "IsRefresh" = 0 AND "IsLink" <> 0 AND "IsDownload" = 0 '
        'GROUP BY "URL" ORDER BY PageViews DESC LIMIT 10 OFFSET 1000',
        order_by=((1, True),),
        limit=10,
        offset=1000,
    ),
    39: ClickBenchQuerySpec(
        39,
        'SELECT "TraficSourceID", "SearchEngineID", "AdvEngineID", '
        'CASE WHEN ("SearchEngineID" = 0 AND "AdvEngineID" = 0) THEN "Referer" ELSE \'\' END AS Src, '
        '"URL" AS Dst, COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 '
        'AND "EventDate" >= \'2013-07-01\' AND "EventDate" <= \'2013-07-31\' '
        'AND "IsRefresh" = 0 '
        'GROUP BY "TraficSourceID", "SearchEngineID", "AdvEngineID", Src, Dst '
        'ORDER BY PageViews DESC LIMIT 10 OFFSET 1000',
        order_by=((5, True),),
        limit=10,
        offset=1000,
    ),
    40: ClickBenchQuerySpec(
        40,
        'SELECT "URLHash", "EventDate", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 '
        'AND "EventDate" >= \'2013-07-01\' AND "EventDate" <= \'2013-07-31\' '
        'AND "IsRefresh" = 0 AND "TraficSourceID" IN (-1, 6) '
        'AND "RefererHash" = 3594120000172545465 '
        'GROUP BY "URLHash", "EventDate" ORDER BY PageViews DESC LIMIT 10 OFFSET 100',
        order_by=((2, True),),
        limit=10,
        offset=100,
    ),
    41: ClickBenchQuerySpec(
        41,
        'SELECT "WindowClientWidth", "WindowClientHeight", COUNT(*) AS PageViews FROM hits '
        'WHERE "CounterID" = 62 AND "EventDate" >= \'2013-07-01\' '
        'AND "EventDate" <= \'2013-07-31\' AND "IsRefresh" = 0 AND "DontCountHits" = 0 '
        'AND "URLHash" = 2868770270353813622 '
        'GROUP BY "WindowClientWidth", "WindowClientHeight" ORDER BY PageViews DESC LIMIT 10 OFFSET 10000',
        order_by=((2, True),),
        limit=10,
        offset=10000,
    ),
    42: ClickBenchQuerySpec(
        42,
        'SELECT DATE_TRUNC(\'minute\', "EventTime") AS M, COUNT(*) AS PageViews FROM hits '
        'WHERE "CounterID" = 62 AND "EventDate" >= \'2013-07-14\' '
        'AND "EventDate" <= \'2013-07-15\' AND "IsRefresh" = 0 AND "DontCountHits" = 0 '
        'GROUP BY DATE_TRUNC(\'minute\', "EventTime") '
        'ORDER BY DATE_TRUNC(\'minute\', "EventTime") LIMIT 10 OFFSET 1000',
        order_by=((0, False),),
        limit=10,
        offset=1000,
    ),
}


def query_sql(qid: int, *, byte_length_fn: str = "OCTET_LENGTH") -> str:
    sql = CLICKBENCH_SPECS[qid].sql
    if byte_length_fn != "OCTET_LENGTH":
        sql = sql.replace("OCTET_LENGTH(", f"{byte_length_fn}(")
    return sql
