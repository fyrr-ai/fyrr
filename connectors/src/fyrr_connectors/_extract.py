"""Byte-in, text-out document parser run in a separate, bounded process."""

import io
import sys
from collections.abc import Iterator

_WORD = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"


def _parts(kind: str, data: bytes, limit: int) -> Iterator[str]:
    if kind == "pdf":
        from pypdf import PdfReader

        reader = PdfReader(io.BytesIO(data), strict=True)
        if reader.is_encrypted:
            raise ValueError
        for page in reader.pages:
            yield page.extract_text()
        return

    from .google_drive.export import _archive, presentation, spreadsheet

    if kind == "docx":
        from defusedxml.ElementTree import fromstring  # type: ignore[import-untyped]

        with _archive(data) as archive:
            root = fromstring(archive.read("word/document.xml"), forbid_dtd=True)
        if root.tag != _WORD + "document":
            raise ValueError
        # Read the main story only, including table cells. Do not visit
        # comments, deleted runs, field instructions, headers or external links.
        replacements = {_WORD + "tab": "\t", _WORD + "br": "\n", _WORD + "cr": "\n"}
        for para in root.iter(_WORD + "p"):
            yield "".join(
                (node.text or "") if node.tag == _WORD + "t" else replacements.get(node.tag, "")
                for node in para.iter()
            )
        return

    parser = {"xlsx": spreadsheet, "pptx": presentation}[kind]
    for section in parser(data, limit):
        yield section.text


def main() -> None:
    if sys.platform.startswith("linux"):
        import resource

        for kind, cap in ((resource.RLIMIT_AS, 768 << 20), (resource.RLIMIT_CPU, 15)):
            for bound in resource.getrlimit(kind):
                if bound != resource.RLIM_INFINITY:
                    cap = min(cap, bound)
            resource.setrlimit(kind, (cap, cap))
    limit = int(sys.argv[2])
    data = sys.stdin.buffer.read()
    try:
        output = bytearray()
        for text in _parts(sys.argv[1], data, limit):
            if text.strip():
                if output:
                    output.extend(b"\n\n")
                output.extend(text.strip().encode())
                if len(output) > limit:
                    raise ValueError
    except ImportError:
        raise
    except Exception:
        sys.exit(65)  # EX_DATAERR, distinct from interpreter startup errors
    sys.stdout.buffer.write(output)


if __name__ == "__main__":
    main()
