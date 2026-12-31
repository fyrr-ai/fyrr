"""Text and opt-in binary formats for file sources. Discovery needs only the SDK."""

import codecs
import json
import os
import re
import signal
import subprocess
import sys
from collections.abc import Iterator
from importlib.util import find_spec
from typing import ClassVar

from ._html import MAX_HTML_SECTIONS
from ._local_probe import SUBTITLES
from .arrow import Location, Section
from .config import ConfigError, ConfigModel, setting
from .validate import MAX_METADATA_VALUE_BYTES

HTML = (".html", ".htm")
TEXT = (".txt", ".md", *HTML, *sorted(SUBTITLES))
FORMATS = (".pdf", ".docx", ".xlsx", ".pptx")


class FileScope(ConfigModel):
    include_documents: bool = setting(
        default=False, description="Also extract PDF, DOCX, XLSX and PPTX with the documents extra"
    )


class SubtreeScope(FileScope):
    """FileScope with a root folder field optional when include_subfolders is true."""

    _folder_field: ClassVar[str] = ""
    include_subfolders: bool = setting(
        description="Read the tree below the folder or root", default=False
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        if cls._folder_field:
            schema["if"] = {
                "required": ["include_subfolders"],
                "properties": {"include_subfolders": {"const": True}},
            }
            schema["else"] = {"required": [cls._folder_field]}
        return schema

    def __post_init__(self) -> None:
        if (
            self._folder_field
            and getattr(self, self._folder_field) is None
            and not self.include_subfolders
        ):
            raise ConfigError(
                f"scope.{self._folder_field}", "required unless include_subfolders is true"
            )


def require_documents() -> None:
    if any(find_spec(lib) is None for lib in ("defusedxml", "openpyxl", "pypdf")):
        raise ImportError("document extraction needs fyrr-connectors[documents]")


def _records(
    marker: int | str | None, text: str, index: int, prefix: str, reserve: int
) -> Iterator[Section]:
    """Repeat the location in the text since search and fetch return the text alone."""
    if marker is None:
        kind = label = repeat = ""
    elif isinstance(marker, int):
        kind, label, index = "page", f"Page {marker}", marker
        repeat = f"[{label}]\n"
        prefix += repeat
    else:
        kind, label = "heading", marker
        repeat = label + "\n\n"  # The first part already starts with the heading.
    remaining = memoryview(text.encode())
    part = 1
    while remaining:
        room = 16_384 - len(prefix.encode()) - reserve
        if room < 4:
            raise ValueError("title too long")
        body, used = codecs.utf_8_decode(remaining[:room])
        if (
            used < len(remaining)
            and (word := re.search(r"\s(\S+)\Z", body))
            and word.start(1) > len(body) // 2
        ):
            used -= len(word[1].encode())
            body = body[: word.start(1)]
        # Locations must be unique within the document, even across continuations.
        suffix = "" if part == 1 else f" (part {part})"
        name = label.encode()[: MAX_METADATA_VALUE_BYTES - len(suffix)].decode(errors="ignore")
        location = Location(kind=kind, label=name + suffix, index=index) if kind else None
        yield Section(text=prefix + body, location=location)
        remaining = remaining[used:]
        reserve = 0
        prefix = repeat
        part += 1


def _parse(name: str, data: bytes | bytearray, limit: int) -> list[tuple[int | str | None, str]]:
    quarantine: list[tuple[int | str | None, str]] = [(None, "\0")]
    suffix = name.rsplit(".", 1)[1].lower()
    # Keep credentials and SDK protocol streams out of the parser process.
    env = {"OPENBLAS_NUM_THREADS": "1", "OPENPYXL_LXML": "False"}
    if "LD_LIBRARY_PATH" in os.environ:
        env["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH"]
    try:
        result = subprocess.run(
            [sys.executable, "-I", "-m", "fyrr_connectors._extract", suffix, str(limit)],
            input=data,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=20,
            env=env,
        )
    except subprocess.TimeoutExpired:
        return quarantine
    if sys.platform.startswith("linux") and result.returncode == -signal.SIGXCPU:
        return quarantine
    if result.returncode == 65:  # EX_DATAERR from _extract
        return quarantine
    if result.returncode:
        raise ValueError("document_worker_failed")
    try:
        parts = json.loads(result.stdout)
    except ValueError as error:
        raise ValueError("document_worker_failed") from error
    if not isinstance(parts, list) or any(
        not isinstance(part, list)
        or len(part) != 2
        or not isinstance(part[1], str)
        or not part[1].strip()
        or not (
            (part[0] is None and index == 0)
            or (suffix == "pdf" and type(part[0]) is int and 1 <= part[0] <= 0xFFFFFFFF)
            or (suffix in ("docx", "html", "htm") and isinstance(part[0], str) and part[0])
        )
        for index, part in enumerate(parts)
    ):
        raise ValueError("document_worker_failed")
    if sum(len(text.encode()) for _, text in parts) > limit:
        raise ValueError("document_worker_failed")
    return parts


def file_text(name: str, data: bytes | bytearray, limit: int) -> str:
    """The flat text used for mail attachments and pre-upgrade permission proofs."""
    return "\n\n".join(text for _, text in _parse(name, data, limit))


def file_sections(
    name: str,
    data: bytes | bytearray,
    limit: int,
    *,
    title: str | None = None,
    reserve: int = 0,
    allow_flat: bool = False,
) -> list[Section]:
    """Empty text removes a document. Rejected or timed-out files go to quarantine."""
    quarantine = [Section(text="\0")]
    parts = _parse(name, data, limit)
    prefix = f"{title}\n\n".encode(errors="replace").decode() if title else ""
    if allow_flat and parts:
        # Listings prove readability and return only IDs. Labels count when
        # publishing new content, never when checking a pre-label revision.
        flat = prefix + "\n\n".join(text for _, text in parts)
        if len(flat.encode()) <= limit and "\0" not in flat:
            return [Section(text=flat)]
    html = name.lower().endswith(HTML)
    sections: list[Section] = []
    try:
        for index, (marker, text) in enumerate(parts):
            if title is None and not isinstance(marker, int) and not text.lstrip("\ufeff").strip():
                # Keep the optional local filename reservation for the first real section.
                continue
            records = (
                [Section(text=prefix + text)]
                if marker is None and not html
                else _records(marker, text, index, prefix, reserve)
            )
            for section in records:
                limit -= len(section.text.encode())
                if (
                    limit < 0
                    or "\0" in section.text
                    or (html and len(sections) >= MAX_HTML_SECTIONS)
                ):
                    return quarantine
                sections.append(section)
            prefix = ""
            reserve = 0
    except ValueError:
        return quarantine
    return sections
