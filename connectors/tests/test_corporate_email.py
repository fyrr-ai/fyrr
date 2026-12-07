"""Which addresses a source may report as verified corporate addresses."""

import random
import re

import pytest

from fyrr_connectors.connector import corporate_email

DOMAINS = ["corp.invalid", "kcorp.invalid"]
# U+212A KELVIN SIGN, which lowercases to an ASCII `k`.
KELVIN = chr(0x212A)


@pytest.mark.parametrize(
    "address",
    [
        "person@corp.invalid",
        "person@CORP.invalid",
        "first.last+tag@corp.invalid",
        "o'brien@corp.invalid",
        "k@kcorp.invalid",
    ],
)
def test_a_plain_ascii_address_of_an_approved_domain_is_corporate(address):
    assert corporate_email(address, DOMAINS)


@pytest.mark.parametrize(
    "address",
    [
        # Invisible and formatting characters in the local part.
        "per\u200bson@corp.invalid",
        "\ufeffperson@corp.invalid",
        "per\xadson@corp.invalid",
        "per\u202eson@corp.invalid",
        "per\x7fson@corp.invalid",
        "per\x80son@corp.invalid",
        "per\x9fson@corp.invalid",
        "per\x85son@corp.invalid",
        # A scheme before the address.
        "mailto:person@corp.invalid",
        "MAILTO:person@corp.invalid",
        # A domain that lowercases to an approved one only through Unicode.
        f"k@{KELVIN}corp.invalid",
        "person@corp.\u0130nvalid",
        # Spaces, controls, no local part, two `@`, too long.
        "person @corp.invalid",
        "person\t@corp.invalid",
        "@corp.invalid",
        "a@b@corp.invalid",
        "p" * 308 + "@corp.invalid",
        None,
        "",
    ],
)
def test_any_other_address_is_unverified(address):
    assert not corporate_email(address, DOMAINS)


# The rule this one replaced, kept as the reference it may only narrow.
_EARLIER = re.compile(r"[^@\s\x00-\x1f]+@[^@\s\x00-\x1f]+")


def _earlier(address, domains):
    if not isinstance(address, str):
        return False
    try:
        if len(address.encode()) > 320:
            return False
    except UnicodeError:
        return False
    return _EARLIER.fullmatch(address) is not None and address.rsplit("@", 1)[1].lower() in domains


def test_no_address_becomes_corporate_that_was_not():
    """Generated addresses: a corporate address now was one before; the
    others that change go from corporate to unverified."""
    rng = random.Random(399)
    pieces = [
        "person",
        "k",
        "o'brien",
        "first.last",
        "+tag",
        "mailto:",
        "MAILTO:",
        ":",
        "\u200b",
        "\ufeff",
        "\xad",
        "\u202e",
        "\x7f",
        "\x80",
        "\x85",
        "\x9f",
        KELVIN,
        "\u0130",
        "\xe9",
        " ",
        "\t",
        "\n",
        "@",
        "@corp.invalid",
        "@CORP.invalid",
        "@kcorp.invalid",
        f"@{KELVIN}corp.invalid",
        "@corp.invalid\u200b",
        "corp.invalid",
        "\ud800",
        '"',
        "<",
        ">",
        "(",
        ")",
        ",",
        ";",
        "\\",
    ]
    narrowed = 0
    for _ in range(100_000):
        address = "".join(rng.choice(pieces) for _ in range(rng.randint(1, 6)))
        now, before = corporate_email(address, DOMAINS), _earlier(address, DOMAINS)
        assert not now or before, repr(address)
        narrowed += before and not now
    assert narrowed > 0


def test_a_string_subclass_is_judged_by_its_value():
    """An address of a `str` subclass whose `str()` is not its value, as an
    enum member's (`Mail.TEAM`), is judged by its value."""

    class Labelled(str):
        def __str__(self):
            return "Mail.TEAM"

    assert corporate_email(Labelled("team@corp.invalid"), DOMAINS)
    assert not corporate_email(Labelled("team@other.invalid"), DOMAINS)
