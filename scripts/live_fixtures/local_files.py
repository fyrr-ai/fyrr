"""Use the unprivileged runner's account for a real Linux access check."""

import os
import pwd
from contextlib import contextmanager


@contextmanager
def fixture(work, marker):
    user = pwd.getpwuid(os.getuid())
    folder = work / "notes"
    folder.mkdir()
    path = folder / "verification.md"
    path.write_text(marker)
    settings = {"profiles": [{"username": user.pw_name, "uid": user.pw_uid}]}
    reader = f"usr:local-files:live:{user.pw_uid}:{user.pw_name}"
    yield (
        settings,
        {"paths": [str(folder)]},
        {},
        reader,
        lambda: path.chmod(0),
        lambda: path.chmod(0o600),
    )
