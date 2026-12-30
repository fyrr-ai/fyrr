"""Read a private wiki as an ordinary account with a bot password."""

from functools import partial

from .mediawiki import fixture as wiki

fixture = partial(wiki, bot=True)
