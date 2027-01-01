from alternate import retry

later = (retry for _ in (1,))
for _ in (1, 2):
    item = retry
    from service import *  # noqa: F403
