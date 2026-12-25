"""Run the bundled CLI with the connectors installed alongside it."""

import os
import sys
from pathlib import Path


def main() -> None:
    os.environ["VIRTUAL_ENV"] = sys.prefix
    os.execv(Path(__file__).with_name("fyrr"), sys.argv)
