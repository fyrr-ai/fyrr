"""Stand-ins for providers without a free account that can prove revocation.

Each module serves synthetic data on a loopback port with the answers that the provider
documents. A pass proves what fyrr does with these answers, not how the provider behaves,
so it never counts as verified.
"""

import sys
from pathlib import Path

# The connector tests already have the HTTP servers.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "connectors/tests"))
