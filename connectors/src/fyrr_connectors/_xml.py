"""Bounded XML for feed and object storage responses."""

from xml.etree import ElementTree as ET

from ._http import MAX_ENTRIES


class _Tree(ET.TreeBuilder):
    """Bound the tree during parsing, before allocating all the elements."""

    def __init__(self, provider: str):
        super().__init__()
        self.provider = provider

    depth = 0
    remaining = MAX_ENTRIES

    def doctype(self, name, pubid, system):
        # Expat reports the declaration before processing the internal subset.
        raise ValueError(f"{self.provider}_doctype")

    def start_ns(self, prefix, uri):
        # Namespace names are expanded into element and attribute names.
        if len(uri) > 512:
            raise ValueError(f"{self.provider}_xml_limit")

    def start(self, tag, attrs):
        self.depth += 1
        self.remaining -= 1 + len(attrs)
        if self.depth > 64 or self.remaining < 0:
            raise ValueError(f"{self.provider}_xml_limit")
        return super().start(tag, attrs)

    def end(self, tag):
        self.depth -= 1
        return super().end(tag)


def parse(data: bytes, provider: str) -> ET.Element:
    try:
        return ET.fromstring(data, parser=ET.XMLParser(target=_Tree(provider)))
    except (ET.ParseError, LookupError, UnicodeError):
        raise ValueError(f"{provider}_xml_invalid") from None
