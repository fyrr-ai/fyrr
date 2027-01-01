from service import retry as imported


def retry():
    return 3


for retry in *[1], 2:
    imported = retry  # noqa: F811

saved = retry, imported
