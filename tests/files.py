"""Small sample documents, also used by the benchmark."""

import csv
import io
import json
import random

from fpdf import FPDF
from openpyxl import Workbook

WORDS = (
    "account ledger trade settle margin invoice region client report audit balance "
    "transfer quarter revenue policy review branch system record value"
).split()


def sentence(rng: random.Random, words: int = 12) -> str:
    return " ".join(rng.choices(WORDS, k=words)).capitalize() + "."


def make_pdf(rng: random.Random, pages: int = 2) -> bytes:
    pdf = FPDF()
    pdf.set_font("Helvetica", size=11)
    for _ in range(pages):
        pdf.add_page()
        pdf.multi_cell(0, 6, " ".join(sentence(rng) for _ in range(35)))
    return bytes(pdf.output())


def _rows(rng: random.Random, count: int) -> list[list]:
    return [[n, sentence(rng, 3), rng.randint(1, 9999)] for n in range(count)]


def make_csv(rng: random.Random, rows: int = 50) -> bytes:
    out = io.StringIO()
    csv.writer(out).writerows([["id", "note", "amount"], *_rows(rng, rows)])
    return out.getvalue().encode()


def make_xlsx(rng: random.Random, rows: int = 50) -> bytes:
    workbook = Workbook()
    for row in [["id", "note", "amount"], *_rows(rng, rows)]:
        workbook.active.append(row)
    out = io.BytesIO()
    workbook.save(out)
    return out.getvalue()


def make_json(rng: random.Random, rows: int = 50) -> bytes:
    return json.dumps(
        {"records": [{"id": i, "note": n, "amount": a} for i, n, a in _rows(rng, rows)]}
    ).encode()


MAKERS = {"pdf": make_pdf, "csv": make_csv, "xlsx": make_xlsx, "json": make_json}
