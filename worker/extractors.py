"""Turn a file into plain text. One small function per file type."""

import csv
import json
from collections.abc import Iterator
from itertools import zip_longest
from pathlib import Path

from openpyxl import load_workbook
from pypdf import PdfReader

MAX_CHARACTERS = 20_000_000


class ExtractionError(Exception):
    """The file itself is bad, so trying again would not help."""


def _pdf(path: Path) -> Iterator[str]:
    for page in PdfReader(path).pages:
        yield page.extract_text() or ""


def _row(header: list[str], row) -> str:
    # "column: value" keeps each row readable once it is cut into chunks.
    # A cell beyond the header keeps its value and has no name.
    return ", ".join(
        f"{name}: {value}" if name else str(value)
        for name, value in zip_longest(header, row)
        if value not in (None, "")
    )


def _csv(path: Path) -> Iterator[str]:
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as source:
        rows = csv.reader(source)
        header = next(rows, [])
        for row in rows:
            yield _row(header, row)


def _xlsx(path: Path) -> Iterator[str]:
    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        for sheet in workbook.worksheets:
            rows = sheet.iter_rows(values_only=True)
            header = [str(cell or "") for cell in next(rows, ())]
            for row in rows:
                yield _row(header, row)
    finally:
        workbook.close()


def _flatten(value, prefix: str = "") -> Iterator[str]:
    if isinstance(value, dict):
        for key, item in value.items():
            yield from _flatten(item, f"{prefix}.{key}" if prefix else str(key))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _flatten(item, f"{prefix}[{index}]")
    elif value is not None:
        yield f"{prefix}: {value}" if prefix else str(value)


def _json(path: Path) -> Iterator[str]:
    with open(path, encoding="utf-8-sig") as source:
        yield from _flatten(json.load(source))


EXTRACTORS = {"pdf": _pdf, "csv": _csv, "xlsx": _xlsx, "json": _json}
SUPPORTED_TYPES = frozenset(EXTRACTORS)


def extract_text(path: str, file_type: str) -> str:
    parts: list[str] = []
    size = 0
    try:
        for part in EXTRACTORS[file_type](Path(path)):
            size += len(part)
            if size > MAX_CHARACTERS:
                raise ExtractionError("The document contains too much text")
            if part.strip():
                parts.append(part)
    except (ExtractionError, OSError, MemoryError):
        raise
    except Exception as error:
        # Parsers raise many different errors on a damaged file. All mean the same thing here.
        raise ExtractionError(f"Could not read this {file_type} file: {error}") from error

    # PostgreSQL text columns cannot hold NUL characters, which some PDFs contain.
    text = "\n".join(parts).replace("\x00", "")
    if not text.strip():
        raise ExtractionError("No text found in the document")
    return text
