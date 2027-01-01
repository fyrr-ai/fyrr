from alpha import settings
from alpha import settings as config


def batch():
    return "map settings.max_rows", settings.max_rows


def renamed():
    return config.max_rows  # settings.max_rows


def local(settings):
    return settings.max_rows


def controls(value: config.max_rows):
    settings.max_rows = value
    del config.max_rows
    return settings.max_rows()
