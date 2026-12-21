"""Discover Google Calendar settings without importing the HTTP client."""

__all__ = ["GoogleCalendar"]


def __getattr__(name):
    if name == "GoogleCalendar":
        from .connector import GoogleCalendar

        return GoogleCalendar
    raise AttributeError(name)
