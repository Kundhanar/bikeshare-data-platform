import io
import zipfile
from datetime import date

import pytest

from ingestion.trips_batch import (
    EXPECTED_COLUMNS,
    SchemaMismatch,
    candidate_urls,
    csv_members,
    next_month,
    parse_header,
    parse_month,
    partition_name,
)


def test_month_helpers():
    assert parse_month("2024-01") == date(2024, 1, 1)
    assert next_month(date(2024, 12, 1)) == date(2025, 1, 1)
    assert next_month(date(2024, 1, 1)) == date(2024, 2, 1)
    assert partition_name(date(2024, 3, 1)) == "trips_202403"


def test_candidate_urls_cover_both_naming_styles():
    urls = candidate_urls(date(2024, 1, 1))
    assert any(u.endswith("202401-citibike-tripdata.zip") for u in urls)
    assert any(u.endswith("202401-citibike-tripdata.csv.zip") for u in urls)


def test_parse_header_accepts_reordered_quoted_header_with_bom():
    cols = list(reversed(EXPECTED_COLUMNS))
    line = "﻿" + ",".join(f'"{c}"' for c in cols) + "\r\n"
    assert parse_header(line) == cols


def test_parse_header_rejects_schema_drift():
    with pytest.raises(SchemaMismatch):
        parse_header(",".join(EXPECTED_COLUMNS[:-1]))  # missing a column
    with pytest.raises(SchemaMismatch):
        parse_header(",".join(EXPECTED_COLUMNS + ("new_col",)))


def test_csv_members_skips_mac_metadata():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("202401-citibike-tripdata_2.csv", "x")
        zf.writestr("202401-citibike-tripdata_1.csv", "x")
        zf.writestr("__MACOSX/._202401-citibike-tripdata_1.csv", "x")
        zf.writestr("readme.txt", "x")
    with zipfile.ZipFile(buf) as zf:
        assert csv_members(zf) == [
            "202401-citibike-tripdata_1.csv",
            "202401-citibike-tripdata_2.csv",
        ]
