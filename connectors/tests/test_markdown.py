"""The Markdown heading rule shared by the GitHub and Google Drive connectors."""

import pytest

from fyrr_connectors import markdown


def headings(text):
    return [i for i, (_, title, _) in enumerate(markdown.lines(text.splitlines())) if title]


# Each expectation is the line indices of the ATX headings CommonMark finds
# (checked against markdown-it-py 3.0.0).
@pytest.mark.parametrize(
    "text,expected",
    [
        ("```\n~~~\n# in code\n```\n# real", [4]),
        ("````\n```\n# in code\n```\n````\n# real", [5]),
        ("```\n# in\n`````\n# real", [3]),
        ("```\n```py\n# in code\n```\n# real", [4]),
        ("    ```\n# real\n    ```\n# real2", [1, 3]),
        ("   ```\n# in\n   ```\n# real", [3]),
        ("```\n# in\n# in2", []),
        ("```a`b\n# real", [1]),
        ("~~~ a`b\n# in\n~~~\n# real", [3]),
        ("```\n# in\n``` x\n# in too\n```\n# real", [5]),
        ("\t```\n# real", [1]),
        ("Intro.\n```sh\n# not a heading\n```\n## Žluťoučký kůň ##", [4]),
    ],
)
def test_fences_open_and_close_as_commonmark_has_them(text, expected):
    assert headings(text) == expected
