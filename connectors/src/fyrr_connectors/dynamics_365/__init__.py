"""Bundled Dynamics 365 provider. Discovery loads only its configuration."""

__all__ = ["Dynamics365"]


def __getattr__(name):
    if name == "Dynamics365":
        from .connector import Dynamics365

        return Dynamics365
    raise AttributeError(name)
