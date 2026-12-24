import pytest

from tests.files import MAKERS
from worker.chunker import chunk_text
from worker.extractors import ExtractionError, extract_text


@pytest.mark.parametrize("file_type", MAKERS)
def test_every_type_gives_text(tmp_path, rng, file_type):
    path = tmp_path / f"a.{file_type}"
    path.write_bytes(MAKERS[file_type](rng))
    text = extract_text(str(path), file_type)
    assert len(text) > 500
    if file_type != "pdf":
        assert "amount: " in text


@pytest.mark.parametrize("file_type", ["pdf", "xlsx", "json"])
def test_damaged_file_is_a_permanent_error(tmp_path, file_type):
    path = tmp_path / f"a.{file_type}"
    path.write_bytes(b"this is not really that kind of file")
    with pytest.raises(ExtractionError):
        extract_text(str(path), file_type)


def test_file_without_text_is_an_error(tmp_path):
    path = tmp_path / "a.csv"
    path.write_bytes(b"")
    with pytest.raises(ExtractionError, match="No text"):
        extract_text(str(path), "csv")


def test_cells_beyond_the_header_are_kept(tmp_path):
    path = tmp_path / "a.csv"
    path.write_text("name\nAda,extra\n")
    assert extract_text(str(path), "csv") == "name: Ada, extra"


def test_nul_characters_are_removed(tmp_path):
    path = tmp_path / "a.json"
    path.write_text('{"a": "x\\u0000y"}')
    assert extract_text(str(path), "json") == "a: xy"


def test_missing_file_can_be_tried_again():
    with pytest.raises(FileNotFoundError):
        extract_text("/nowhere/a.csv", "csv")


def test_chunks_respect_size_overlap_and_lose_nothing():
    text = " ".join(f"word{n}" for n in range(2000))
    chunks = chunk_text(text, 300, 50)
    assert all(len(c) <= 300 for c in chunks)
    joined = " ".join(chunks)
    assert all(f"word{n}" in joined for n in range(2000))
    assert chunks[0][-20:] in chunks[1]


def test_text_without_spaces_still_ends():
    assert "".join(chunk_text("x" * 1000, 100, 0)) == "x" * 1000
    assert chunk_text("x" * 1000, 100, 49)


def test_short_and_empty_text():
    assert chunk_text("hello", 100, 10) == ["hello"]
    assert chunk_text("   ", 100, 10) == []


def test_overlap_must_leave_room_to_move_forward():
    with pytest.raises(ValueError):
        chunk_text("abc", 100, 50)
