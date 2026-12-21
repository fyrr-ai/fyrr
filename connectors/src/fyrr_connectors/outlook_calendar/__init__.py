"""Bundled Outlook Calendar provider. Discovery loads only its configuration."""

__all__ = ["OutlookCalendar"]


def __getattr__(name):
    if name == "OutlookCalendar":
        from .connector import OutlookCalendar

        return OutlookCalendar
    raise AttributeError(name)
