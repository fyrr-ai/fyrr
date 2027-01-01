"""Bounded subset of scip.proto used by the approved build tools."""

from array import array
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from hashlib import sha256
from io import BytesIO
from pathlib import PurePosixPath

Span = tuple[int, int]
LIMIT = 1 << 20


def require(ok):
    if not ok:
        raise ValueError("invalid or unsupported SCIP input")


def _uint(stream):
    number = 0
    for shift in range(0, 32, 7):
        byte = stream.read(1)
        require(byte)
        number |= (byte[0] & 127) << shift
        if byte[0] < 128:
            require(number < 1 << 31)
            return number
    raise ValueError("oversized varint")


class _Fields:
    def __init__(self, data):
        self.items: dict[int, list] = defaultdict(list)
        stream = BytesIO(data)
        while stream.tell() < len(data):
            tag, wire = divmod(_uint(stream), 8)
            require(tag and wire in (0, 2) and len(self.items[tag]) < 16384)
            value = _uint(stream)
            if wire == 2:
                require(value <= len(data) - stream.tell())
                value = stream.read(value)
            self.items[tag].append(value)
            require(len(self.items) <= 64)

    def one(self, tag, default=b""):
        values = self.items.get(tag, [default])
        require(len(values) == 1 and isinstance(values[0], type(default)))
        return values[0]

    def messages(self, tag):
        for raw in self.items[tag]:
            require(isinstance(raw, bytes))
            yield _Fields(raw)


def _positions(source, encoding):
    require(encoding in (1, 2, 3))
    # Build tools can treat these as line breaks. Only map LF and CRLF.
    require(source.count(b"\r") == source.count(b"\r\n"))
    # Map code units to UTF-8 bytes. Interior bytes and surrogate halves
    # are not boundaries. Two compact arrays bound memory even for ASCII.
    offsets = array("i", [0])
    lines = array("i", [0])
    for char in source.decode():
        size = len(char.encode())
        units = (size, 1 + (ord(char) > 65535), 1)[encoding - 1]
        end = offsets[-1] + size
        offsets.extend([-1] * (units - 1))
        offsets.append(end)
        if char == "\n":
            lines.append(len(offsets) - 1)
    lines.append(len(offsets))

    def position(row, column):
        require(row + 1 < len(lines) and lines[row] + column < lines[row + 1])
        return offsets[lines[row] + column]

    def span(packed):
        require(3 <= len(packed) <= 20)
        stream = BytesIO(packed)
        row, start, end = _uint(stream), _uint(stream), _uint(stream)
        last = row
        if stream.tell() < len(packed):
            last, end = end, _uint(stream)
        a, b = position(row, start), position(last, end)
        require(stream.tell() == len(packed) and 0 <= a <= b)
        return a, b

    return span


@dataclass(frozen=True)
class Occurrence:
    span: Span
    symbol: str
    definition: bool
    enclosing: Span | None
    function: bool
    # Role flags qualify a read without changing occurrence identity.
    reference_roles: int = field(default=0, kw_only=True, compare=False, repr=False)


def decode(data, sources, digests, artifact_digest):
    """Digests come from an approved build manifest, never the artifact."""
    require(0 < len(data) <= LIMIT and sha256(data).hexdigest() == artifact_digest)
    index = _Fields(data)
    metadata = _Fields(index.one(1))
    tool = _Fields(metadata.one(2))
    producer = tool.one(1).decode(), tool.one(2).decode()
    require(producer[1] and metadata.one(4, 0) == 1)
    documents = {}
    remaining = LIMIT
    for doc in index.messages(2):
        path = doc.one(1).decode()
        require(path and not set("\\\0:").intersection(path))
        require(all(p not in ("", ".", "..") for p in path.split("/")))
        require(path in sources and path not in documents)
        source = sources[path]
        remaining -= len(source)
        require(remaining >= 0 and sha256(source).hexdigest() == digests.get(path))
        require(doc.one(5, source) == source)
        language = doc.one(4).decode().lower()
        encoding = doc.one(6, 0)
        # scip-python 0.6.8 omits both fields. Only ASCII has identical
        # offsets in all three encodings.
        if producer == ("scip-python", "0.6.8") and not language and not encoding:
            require(path.endswith(".py") and source.isascii())
            language, encoding = "python", 1
        else:
            require(
                (producer[0], language)
                == {
                    ".rs": ("rust-analyzer", "rust"),
                    ".ts": ("scip-typescript", "typescript"),
                    ".tsx": ("scip-typescript", "typescriptreact"),
                    ".js": ("scip-typescript", "javascript"),
                    ".jsx": ("scip-typescript", "javascriptreact"),
                }.get(PurePosixPath(path).suffix)
            )
        if producer[0] == "scip-typescript":
            require(b"\xe2\x80\xa8" not in source and b"\xe2\x80\xa9" not in source)
        span = _positions(source, encoding)
        functions = {s.one(1) for s in doc.messages(3) if s.one(5, 0) == 17}
        occurrences = []
        for o in doc.messages(2):
            # Reject newer typed ranges rather than ignoring their precedence.
            require(not o.items.keys() & {8, 9, 10, 11})
            token = span(o.one(1))
            symbol = o.one(2)
            roles = o.one(3, 0)
            definition = bool(roles & 1)
            enclosing = span(o.one(7)) if o.one(7) else None
            if not symbol or token[0] == token[1]:
                continue
            if enclosing and definition:
                require(enclosing[0] <= token[0] and token[1] <= enclosing[1])
            occurrences.append(
                Occurrence(
                    token,
                    symbol.decode(),
                    definition,
                    enclosing,
                    symbol in functions,
                    reference_roles=0 if definition else roles,
                )
            )
        # Multiple compiler identities on one token cannot prove a unique edge.
        counts = Counter(o.span for o in occurrences)
        documents[path] = language, [o for o in occurrences if counts[o.span] == 1]
    require(documents)
    return producer, documents
