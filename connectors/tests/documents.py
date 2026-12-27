"""Small Office and PDF files for connector tests."""

import io
import zipfile
from xml.sax.saxutils import escape

PAGE_ONE = {"kind": "page", "label": "Page 1", "index": 1}


def word(text: str, *headings: tuple[str, str]) -> bytes:
    def paragraph(value: str, props: str = "") -> str:
        return f"<w:p>{props}<w:r><w:t>{escape(value)}</w:t></w:r></w:p>"

    body = paragraph(text)
    # Built-in, localized and directly outlined headings.
    styles = (
        '<w:pStyle w:val="Heading1"/>',
        '<w:pStyle w:val="Nadpis2"/>',
        '<w:outlineLvl w:val="2"/>',
    )
    for index, (title, content) in enumerate(headings):
        props = styles[index]
        body += paragraph(title, f"<w:pPr>{props}</w:pPr>")
        body += paragraph(content)
    sheet = (
        '<w:style w:styleId="Nadpis2"><w:pPr><w:outlineLvl w:val="1"/></w:pPr></w:style>'
        if len(headings) > 1
        else ""
    )
    return word_xml(body, sheet)


def word_xml(body: str, styles: str, *, doctype: str = "") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as doc:
        doc.writestr(
            "word/document.xml",
            '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
            f"<w:body>{body}</w:body></w:document>",
        )
        if styles or doctype:
            doc.writestr(
                "word/styles.xml",
                f'{doctype}<w:styles xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
                f"{styles}</w:styles>",
            )
        doc.writestr("word/comments.xml", "unrelated comment")
    return buf.getvalue()


def pdf(*pages: str, scan: bool = False, encrypted: bool = False) -> bytes:
    from pypdf import PdfWriter
    from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

    pdf = PdfWriter()
    font = DictionaryObject(
        {
            NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"),
            NameObject("/BaseFont"): NameObject("/Helvetica"),
        }
    )
    for text in pages or ("" if scan else "Document number 42",):
        page = pdf.add_blank_page(width=200, height=200)
        page[NameObject("/Resources")] = DictionaryObject(
            {NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})}
        )
        stream = DecodedStreamObject()
        stream.set_data(
            f"BT /F1 12 Tf 10 50 Td ({text}) Tj ET".encode()
            if text
            else b"BI /W 1 /H 1 /BPC 8 /CS /G ID \xff EI\n"
        )
        page[NameObject("/Contents")] = stream.flate_encode()
    if encrypted:
        pdf.encrypt("test")
    data = io.BytesIO()
    pdf.write(data)
    return data.getvalue()
