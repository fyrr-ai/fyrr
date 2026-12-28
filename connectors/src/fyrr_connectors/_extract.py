"""Byte-in, text-out document parser run in a separate, bounded process."""

import io
import json
import re
import sys
from collections.abc import Iterator

_WORD = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"


def _parts(kind: str, data: bytes, limit: int) -> Iterator[tuple[int | str | None, str]]:
    """Page number or heading at a section boundary, then the original text."""
    if kind in ("html", "htm"):
        from ._html import file_parts

        yield from file_parts(data)
        return

    if kind == "pdf":
        from pypdf import PdfReader

        reader = PdfReader(io.BytesIO(data), strict=True)
        if reader.is_encrypted:
            raise ValueError
        for number, page in enumerate(reader.pages, 1):
            yield number, page.extract_text()
        return

    from .google_drive.export import _archive, clean, presentation, spreadsheet

    if kind == "docx":
        import zipfile
        import zlib
        from xml.etree.ElementTree import ParseError

        from defusedxml.ElementTree import fromstring  # type: ignore[import-untyped]

        def outline(node) -> str | None:
            level = node.find(f"{_WORD}pPr/{_WORD}outlineLvl")
            return level.get(_WORD + "val") if level is not None else None

        levels: dict[str, str | None] = {}
        parents: dict[str, str] = {}
        with _archive(data) as archive:
            root = fromstring(archive.read("word/document.xml"), forbid_dtd=True)
            if "word/styles.xml" in archive.namelist():
                try:
                    sheet = fromstring(archive.read("word/styles.xml"), forbid_dtd=True)
                except (
                    ParseError,
                    LookupError,
                    ValueError,
                    zipfile.BadZipFile,
                    EOFError,
                    OSError,
                    zlib.error,
                    RuntimeError,
                ):
                    # Optional styles, including a rejected DTD, cannot hide the main story.
                    pass
                else:
                    for style in sheet.findall(_WORD + "style"):
                        name = style.get(_WORD + "styleId")
                        if not name:
                            continue
                        parent = style.find(_WORD + "basedOn")
                        if level := outline(style):
                            levels[name] = level
                        elif parent is not None:
                            parents[name] = parent.get(_WORD + "val", "")
        if root.tag != _WORD + "document" or root.find(_WORD + "body") is None:
            raise ValueError

        def heading_style(name: str) -> bool:
            # Follow each link once, including in cyclic templates. Level 9 is body text.
            seen: dict[str, None] = {}
            while name and name not in seen and name not in levels:
                seen[name] = None
                name = parents.get(name, "")
            level = levels.get(name)
            for child in reversed(seen):
                if level is None and re.fullmatch(r"Heading ?[1-9]", child, re.I):
                    level = "0"
                levels[child] = level
            return bool(re.fullmatch("[0-8]", level or ""))

        # Read the main story only, including table cells. Do not visit
        # comments, deleted runs, field instructions, headers or external links.
        replacements = {_WORD + "tab": "\t", _WORD + "br": "\n", _WORD + "cr": "\n"}
        for para in root.iter(_WORD + "p"):
            text = "".join(
                (node.text or "") if node.tag == _WORD + "t" else replacements.get(node.tag, "")
                for node in para.iter()
            )
            style = para.find(f"{_WORD}pPr/{_WORD}pStyle")
            name = style.get(_WORD + "val", "") if style is not None else ""
            level = outline(para)
            heading = re.fullmatch("[0-8]", level) if level is not None else heading_style(name)
            yield clean(text) if heading else None, text
        return

    parser = {"xlsx": spreadsheet, "pptx": presentation}[kind]
    for section in parser(data, limit):
        yield None, section.text


def main() -> None:
    if sys.platform.startswith("linux"):
        import resource
        import signal

        # A soft CPU limit reports SIGXCPU. A hard kill cannot be distinguished
        # from a worker killed for reasons unrelated to this document.
        signal.signal(signal.SIGXCPU, signal.SIG_DFL)
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        for kind, cap in ((resource.RLIMIT_AS, 768 << 20), (resource.RLIMIT_CPU, 15)):
            soft, hard = resource.getrlimit(kind)
            if soft != resource.RLIM_INFINITY:
                cap = min(cap, soft)
            if kind == resource.RLIMIT_CPU and hard != resource.RLIM_INFINITY:
                cap = min(cap, max(0, hard - 1))
            ceiling = cap + 1 if kind == resource.RLIMIT_CPU and hard != 0 else cap
            resource.setrlimit(kind, (cap, ceiling))
    limit = int(sys.argv[2])
    data = sys.stdin.buffer.read()
    try:
        sections: list[tuple[int | str | None, str]] = []
        marker: int | str | None = None
        paragraphs: list[str] = []
        size = 0
        for boundary, text in _parts(sys.argv[1], data, limit):
            text = text.strip()
            if not text:
                continue
            size += len(text.encode()) + (2 if size else 0)
            if size > limit or "\0" in text:
                raise ValueError
            if boundary is not None:
                if paragraphs:
                    sections.append((marker, "\n\n".join(paragraphs)))
                    paragraphs.clear()
                marker = boundary
            paragraphs.append(text)
        if paragraphs:
            sections.append((marker, "\n\n".join(paragraphs)))
        output = json.dumps(sections, ensure_ascii=False).encode()
    except ImportError:
        raise
    except Exception:
        sys.exit(65)  # EX_DATAERR, distinct from interpreter startup errors
    sys.stdout.buffer.write(output)


if __name__ == "__main__":
    main()
