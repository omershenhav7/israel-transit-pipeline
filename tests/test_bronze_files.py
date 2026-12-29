import pytest

from conftest import feed_text, make_zip
from transit.bronze import (
    BronzeLoadError, check_header, count_rows, extract_table, join_split_rows,
)

STOP_ROW = ["1", "100", "Central", "", "32.0", "34.8", "0", "", "5"]


def test_extract_only_the_requested_file(tmp_path):
    zp = make_zip(
        tmp_path / "g.zip",
        {"stops.txt": feed_text("stops", [STOP_ROW]), "trips.txt": "x\n"},
    )
    dest = tmp_path / "out"
    dest.mkdir()
    path = extract_table(zp, "stops", dest)
    assert path == dest / "stops.txt"
    assert [p.name for p in dest.iterdir()] == ["stops.txt"]


def test_extract_missing_file_fails(tmp_path):
    zp = make_zip(tmp_path / "g.zip", {"trips.txt": "x\n"})
    with pytest.raises(BronzeLoadError, match="stops.txt"):
        extract_table(zp, "stops", tmp_path)


def test_header_with_bom_passes(tmp_path):
    p = tmp_path / "stops.txt"
    p.write_bytes(feed_text("stops", [STOP_ROW], bom=True).encode("utf-8"))
    check_header(p, "stops")


def test_missing_column_fails(tmp_path):
    p = tmp_path / "stops.txt"
    text = feed_text("stops", [STOP_ROW]).replace(",zone_id", "", 1)
    p.write_bytes(text.encode("utf-8"))
    with pytest.raises(BronzeLoadError, match="zone_id"):
        check_header(p, "stops")


def test_extra_column_fails(tmp_path):
    p = tmp_path / "stops.txt"
    text = feed_text("stops", [STOP_ROW]).replace("zone_id", "zone_id,platform_code", 1)
    p.write_bytes(text.encode("utf-8"))
    with pytest.raises(BronzeLoadError, match="platform_code"):
        check_header(p, "stops")


def test_count_rows_ignores_header_and_blank_lines(tmp_path):
    p = tmp_path / "stops.txt"
    text = feed_text("stops", [STOP_ROW, STOP_ROW, STOP_ROW]) + "\r\n"
    p.write_bytes(text.encode("utf-8"))
    assert count_rows(p) == 3


def test_reordered_columns_fail(tmp_path):
    p = tmp_path / "stops.txt"
    text = feed_text("stops", [STOP_ROW]).replace("stop_lat,stop_lon", "stop_lon,stop_lat", 1)
    p.write_bytes(text.encode("utf-8"))
    with pytest.raises(BronzeLoadError, match="reordered"):
        check_header(p, "stops")


def test_duplicate_column_fails(tmp_path):
    p = tmp_path / "stops.txt"
    text = feed_text("stops", [STOP_ROW]).replace("zone_id", "zone_id,zone_id", 1)
    p.write_bytes(text.encode("utf-8"))
    with pytest.raises(BronzeLoadError, match="duplicated"):
        check_header(p, "stops")


def write_stops(tmp_path, *lines):
    p = tmp_path / "stops.txt"
    p.write_bytes((feed_text("stops", []) + "".join(f"{line}\r\n" for line in lines)).encode("utf-8"))
    return p


def stops_lines(path):
    return path.read_bytes().decode("utf-8").splitlines()[1:]


WHOLE = ",".join(STOP_ROW)


def test_name_split_over_two_lines_is_joined(tmp_path):
    # stops.txt of 2026-11-28
    p = write_stops(
        tmp_path, WHOLE, "51902,2694,קריית בגין", "קריית בגין,רחוב: א,31.79,35.23,0,,2694", WHOLE
    )
    assert join_split_rows(p, "stops") == ["51902"]
    assert stops_lines(p) == [
        WHOLE, "51902,2694,קריית בגין קריית בגין,רחוב: א,31.79,35.23,0,,2694", WHOLE,
    ]
    assert count_rows(p) == 3


def test_name_split_over_four_lines_is_joined(tmp_path):
    # stops.txt of 2026-11-28
    p = write_stops(
        tmp_path, "35135,6158,גבעת", "גבעת", "גבעת", ",רחוב: א,31.79,35.23,0,,6158", WHOLE
    )
    assert join_split_rows(p, "stops") == ["35135"]
    assert stops_lines(p) == ["35135,6158,גבעת גבעת גבעת ,רחוב: א,31.79,35.23,0,,6158", WHOLE]


def test_file_without_split_rows_is_unchanged(tmp_path):
    p = tmp_path / "stops.txt"
    p.write_bytes((feed_text("stops", [STOP_ROW, STOP_ROW], bom=True) + "\r\n").encode("utf-8"))
    before = p.read_bytes()
    assert join_split_rows(p, "stops") == []
    assert p.read_bytes() == before


def test_row_missing_a_field_does_not_swallow_the_next(tmp_path):
    p = write_stops(tmp_path, ",".join(STOP_ROW[:-1]), WHOLE)
    with pytest.raises(BronzeLoadError, match="line 2"):
        join_split_rows(p, "stops")


def test_row_with_an_extra_field_fails_to_join(tmp_path):
    p = write_stops(tmp_path, WHOLE + ",extra")
    with pytest.raises(BronzeLoadError, match="line 2"):
        join_split_rows(p, "stops")


def test_file_ending_inside_a_row_fails(tmp_path):
    p = write_stops(tmp_path, WHOLE, "51902,2694,קריית בגין")
    with pytest.raises(BronzeLoadError, match="line 3"):
        join_split_rows(p, "stops")
