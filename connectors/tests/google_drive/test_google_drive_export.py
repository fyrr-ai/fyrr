"""The export parsers: located sections from Docs, Sheets and Slides exports."""

import io

import pytest
from conftest import pptx, xlsx

from fyrr_connectors.arrow import Location
from fyrr_connectors.google_drive import export
from fyrr_connectors.google_drive.export import Unexportable

LIMIT = 1 << 20


def _unsupported_deck() -> bytes:
    deck = bytearray(pptx([["Slide"]]))
    # Compression method in the first ZIP central directory entry.
    deck[deck.index(b"PK\x01\x02") + 10] = 255
    return bytes(deck)


@pytest.mark.parametrize(
    ("parse", "data"),
    [
        (export.document, b"\xff\xfe broken"),
        (export.document, b"# big\n" + b"x" * 200),
        (export.spreadsheet, b"not a workbook"),
        (export.spreadsheet, xlsx({"S": [["h"], ["x" * 200]]})),
        (export.presentation, b"not a deck"),
        (export.presentation, _unsupported_deck()),
        (export.presentation, xlsx({"S": [["a workbook is not a deck"]]})),
        (export.presentation, pptx([["x" * 200]])),
    ],
    ids=[
        "document-invalid-encoding",
        "document-oversized",
        "spreadsheet-invalid",
        "spreadsheet-oversized",
        "presentation-invalid",
        "presentation-unsupported-compression",
        "presentation-wrong-format",
        "presentation-oversized",
    ],
)
def test_unreadable_or_oversized_exports_are_unexportable(parse, data: bytes) -> None:
    with pytest.raises(Unexportable):
        parse(data, 100)


def test_clean_yields_contract_valid_single_line_values() -> None:
    assert export.clean("  a\tb\n ") == "a b"
    assert export.clean("\n ") is None
    assert export.clean("é" * 600) == "é" * 512


def test_a_sparse_sheet_is_refused_before_its_empty_cells_are_walked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from openpyxl import Workbook

    workbook = Workbook()
    workbook.active["A1"] = "header"
    workbook.active.cell(row=1_048_576, column=2_000, value="far away")
    data = io.BytesIO()
    workbook.save(data)
    assert len(data.getvalue()) < 10_000, "tiny as a file, two billion cells as a grid"
    with pytest.raises(Unexportable):
        export.spreadsheet(data.getvalue(), LIMIT)
    monkeypatch.setattr(export, "WORKBOOK_MAX_CELLS", 5)
    assert export.spreadsheet(xlsx({"S": [["a", "b"], ["c", "d"]]}), LIMIT)
    with pytest.raises(Unexportable):
        export.spreadsheet(xlsx({"S": [["a", "b"], ["c", "d"]], "T": [["e", "f"]]}), LIMIT)


def _texts(sections: list) -> list[str]:
    return [section.text for section in sections]


def test_a_docs_title_opens_its_first_section_above_the_text() -> None:
    plain = export.document(b"Body.\n\n# Next\n\nRest.\n", LIMIT, "Quokka plan")
    assert _texts(plain) == ["Quokka plan\n\nBody.", "# Next\n\nRest."]
    headed = export.document(b"# Intro\n\nBody.\n\n# Next\n\nRest.\n", LIMIT, "Quokka plan")
    assert _texts(headed) == ["Quokka plan\n\n# Intro\n\nBody.", "# Next\n\nRest."]
    assert headed[0].location.label == "Intro"


def test_a_docs_title_equal_to_its_first_line_is_not_repeated() -> None:
    for data in (b"  Quokka plan \nBody.\n", b"# Quokka plan\n\nBody.\n"):
        assert _texts(export.document(data, LIMIT, "Quokka plan"))[0] == data.decode().strip()
    assert _texts(export.document(b"Quokka plan is here.\n", LIMIT, "Quokka plan")) == [
        "Quokka plan\n\nQuokka plan is here."
    ]
    # Only a heading is told from its marker: this line is text.
    assert _texts(export.document(b"#Quokka plan\n", LIMIT, "Quokka plan")) == [
        "Quokka plan\n\n#Quokka plan"
    ]


def test_a_missing_title_changes_nothing() -> None:
    assert _texts(export.document(b"Body.\n", LIMIT, None)) == ["Body."]
    assert _texts(export.spreadsheet(xlsx({"S": [["h"], ["x"]]}), LIMIT, None)) == ["h\nx"]
    assert _texts(export.presentation(pptx([["Slide"]]), LIMIT, None)) == ["Slide"]


def test_a_file_without_text_stays_without_sections_whatever_its_title() -> None:
    assert export.document(b"\n", LIMIT, "Quokka plan") == []
    assert export.spreadsheet(xlsx({"S": []}), LIMIT, "Quokka plan") == []
    assert export.presentation(pptx([]), LIMIT, "Quokka plan") == []


def test_a_sheet_or_deck_title_is_its_own_section_before_the_first_sheet_or_slide() -> None:
    sheet = export.spreadsheet(xlsx({"Costs": [["item", "eur"], ["rent", 1200]]}), LIMIT, "Quokka")
    assert _texts(sheet) == ["Quokka", "item | eur\nrent | 1200"]
    assert sheet[0].location == Location(kind="title")
    assert sheet[1].location == Location(kind="sheet", label="Costs", index=1)
    deck = export.presentation(pptx([["Roadmap", "2026"]]), LIMIT, "Quokka")
    assert _texts(deck) == ["Quokka", "Roadmap\n2026"]
    assert deck[1].location == Location(kind="slide", index=1)


def test_the_title_counts_toward_the_limit_in_bytes() -> None:
    title, body = "Žluťoučký kůň", "úpěl ďábelské ódy"
    exact = len(title.encode()) + 2 + len(body.encode())
    assert _texts(export.document(body.encode(), exact, title)) == [f"{title}\n\n{body}"]
    with pytest.raises(Unexportable):
        export.document(body.encode(), exact - 1, title)
    cells = len(title.encode()) + len(body.encode())
    assert len(export.spreadsheet(xlsx({"S": [[body]]}), cells, title)) == 2
    with pytest.raises(Unexportable):
        export.spreadsheet(xlsx({"S": [[body]]}), cells - 1, title)
    assert len(export.presentation(pptx([[body]]), cells, title)) == 2
    with pytest.raises(Unexportable):
        export.presentation(pptx([[body]]), cells - 1, title)


def _located(sections):
    return [(section.location.index, section.text) for section in sections]


def test_row_groups_repeat_the_header_and_stay_within_16_kib() -> None:
    rows = [["h"]] + [[f"{n}" * 6000] for n in range(1, 6)]
    assert _located(export.spreadsheet(xlsx({"S": rows}), LIMIT)) == [
        (1, f"h\n{'1' * 6000}\n{'2' * 6000}"),
        (4, f"h\n{'3' * 6000}\n{'4' * 6000}"),
        (6, f"h\n{'5' * 6000}"),
    ]


@pytest.mark.parametrize("unit", ["a", "\u4e2d"], ids=["ascii", "multibyte"])
def test_a_header_and_row_that_do_not_fit_together_are_sections_of_their_own(unit) -> None:
    width = len(unit.encode())
    header = unit * (8190 // width)
    # At the cap: the header, a newline and the row are exactly 16,384 bytes.
    row = unit * ((16_383 - len(header.encode())) // width)
    row += "a" * (16_383 - len(header.encode()) - len(row.encode()))
    at = _located(export.spreadsheet(xlsx({"S": [[header], [row], ["tail"]]}), LIMIT))
    assert at == [(1, f"{header}\n{row}"), (3, f"{header}\ntail")]
    assert len(at[0][1].encode()) == export.GROUP_BYTES
    # One byte above: the header goes first alone, then the row without it.
    above = _located(export.spreadsheet(xlsx({"S": [[header], [row + "a"], ["tail"]]}), LIMIT))
    assert above == [(1, header), (2, row + "a"), (3, f"{header}\ntail")]


@pytest.mark.parametrize("unit", ["a", "\u4e2d"], ids=["ascii", "multibyte"])
def test_a_header_or_row_over_16_kib_is_one_section(unit) -> None:
    # The writer cuts a section over 16 KiB into records; the export keeps it whole.
    long = unit * (16_385 // len(unit.encode()) + 1)
    assert _located(export.spreadsheet(xlsx({"S": [["h"], [long]]}), LIMIT)) == [
        (1, "h"),
        (2, long),
    ]
    assert _located(export.spreadsheet(xlsx({"S": [[long], ["x"]]}), LIMIT)) == [
        (1, long),
        (2, "x"),
    ]


def test_section_locations_are_distinct_within_a_document() -> None:
    # The writer refuses a document whose sections share a location.
    import random

    rng = random.Random(603)
    for _ in range(60):
        sheets = {
            f"S{sheet}": [
                [rng.choice("a\u4e2d") * rng.choice([1, 3000, 8191, 8193, 17000])]
                for _ in range(rng.randint(1, 6))
            ]
            for sheet in range(rng.randint(1, 2))
        }
        sections = export.spreadsheet(xlsx(sheets), 1 << 24, "Quokka plan")
        located = [(s.location.kind, s.location.label, s.location.index) for s in sections]
        assert len(located) == len(set(located)), located
        texts = "\n".join(section.text for section in sections)
        for rows in sheets.values():
            assert all(row[0] in texts for row in rows)


def test_wide_rows_keep_the_title_section_and_count_toward_the_limit() -> None:
    header, row = "h" * 9000, "r" * 9000
    data = xlsx({"S": [[header], [row]]})
    sections = export.spreadsheet(data, LIMIT, "Quokka plan")
    assert [section.location.kind for section in sections] == ["title", "sheet", "sheet"]
    assert [section.text for section in sections] == ["Quokka plan", header, row]
    # Every byte counts toward `document_max_bytes`, the title too: 18,011.
    assert export.spreadsheet(data, 18_011, "Quokka plan") == sections
    with pytest.raises(Unexportable):
        export.spreadsheet(data, 18_010, "Quokka plan")
