"""Consistent paged reads and confirmed facts while the source changes."""

import pytest

from fyrr_connectors import ConfirmedFacts, consistent_read


class Pages:
    """A listing paged by offset, two entries a page, that runs `change`
    after the page `after` of the read `during` was answered."""

    def __init__(self, entries, change=None, during=0, after=0):
        self.entries = list(entries)
        self.change, self.during, self.after = change, during, after
        self.reads = 0

    def read(self):
        self.reads += 1
        found, offset, page = [], 0, 0
        while offset < len(self.entries):
            found += self.entries[offset : offset + 2]
            offset += 2
            page += 1
            if self.change and self.reads - 1 == self.during and page == self.after:
                self.change(self.entries)
        return found


def test_a_change_between_pages_is_read_again():
    # Removing the first entry after page one shifts "c" onto page one: the
    # first read misses it, the next two agree.
    pages = Pages("abcde", change=lambda entries: entries.pop(0), after=1)
    assert consistent_read(pages.read) == list("bcde")
    assert pages.reads == 3


def test_a_change_between_two_reads_is_read_again():
    pages = Pages("abc", change=lambda entries: entries.append("d"), after=2)
    assert consistent_read(pages.read) == list("abcd")
    assert pages.reads == 3


def test_an_unchanged_listing_is_read_twice():
    pages = Pages("abc")
    assert consistent_read(pages.read) == list("abc")
    assert pages.reads == 2


def test_a_listing_that_never_settles_fails_with_its_code():
    reads = iter(range(10))
    with pytest.raises(ValueError, match=r"^demo_unsettled$"):
        consistent_read(lambda: next(reads), attempts=3, error="demo_unsettled")
    assert next(reads) == 3


def test_reads_are_compared_on_what_the_caller_names():
    reads = iter([("x", 1), ("x", 2)])
    assert consistent_read(lambda: next(reads), compare=lambda read: read[0]) == ("x", 2)


def test_a_confirmed_fact_is_read_once_and_once_more_on_confirm():
    source = {"group": ["u1", "u2"]}
    asked = []

    def read():
        asked.append("group")
        return list(source["group"])

    facts = ConfirmedFacts(error="demo_changed")
    assert facts.get("group", read) == ["u1", "u2"]
    assert facts.get("group", read) == ["u1", "u2"]
    assert asked == ["group"]
    facts.confirm()
    assert asked == ["group", "group"]


def test_a_fact_that_changes_before_hand_over_fails_the_batch():
    source = {"lead": "u1"}
    facts = ConfirmedFacts(error="demo_changed")
    facts.get("lead", lambda: source["lead"])
    source["lead"] = "u2"
    with pytest.raises(ValueError, match=r"^demo_changed$"):
        facts.confirm()


def test_a_fact_is_compared_on_what_the_caller_names():
    source = {"roles": [("b", 2), ("a", 1)]}
    facts = ConfirmedFacts(compare=lambda read: sorted(read))
    facts.get("roles", lambda: list(source["roles"]))
    source["roles"].reverse()
    facts.confirm()
    facts.forget()
    assert len(facts) == 0


def test_held_answers_without_raising_and_stops_at_the_first_change():
    source = {"a": 1, "b": 2}
    asked = []

    def reader(key):
        def read():
            asked.append(key)
            return source[key]

        return read

    facts = ConfirmedFacts()
    for key in ("a", "b"):
        facts.get(key, reader(key))
    source["a"] = 9
    del asked[:]
    assert not facts.held()
    assert asked == ["a"]


def test_a_reused_buffer_does_not_make_two_reads_agree():
    """A source that refills one list: the second read changes the first."""
    buffer: list[str] = []
    answers = iter([["a", "b"], ["a"], ["a"]])

    def read():
        buffer[:] = next(answers)
        return buffer

    assert consistent_read(read) == ["a"]
    assert next(answers, None) is None, "the second read did not agree with the first"


def test_a_cached_list_changed_in_place_reads_as_a_change():
    members = ["u1", "u2"]
    facts = ConfirmedFacts()
    facts.get("group", lambda: members)
    members.remove("u2")
    assert not facts.held()


def test_a_caller_that_sorts_a_returned_value_changes_no_fact():
    source = ["b", "a"]
    facts = ConfirmedFacts(error="demo_changed")
    facts.get("roles", lambda: list(source)).sort()
    facts.confirm()
    assert facts.held()


def test_a_key_view_is_compared_as_a_frozenset():
    answers = iter([{"a": 1, "b": 2}, {"b": 3, "a": 4}])
    assert set(consistent_read(lambda: next(answers).keys(), compare=frozenset)) == {"a", "b"}


def test_a_persistent_sentinel_is_compared_by_identity():
    sentinel = object()
    facts = ConfirmedFacts(compare=id)
    facts.get("marker", lambda: sentinel)
    assert facts.held()


def test_a_read_that_raises_stop_iteration_propagates_it():
    answers = iter([["a"]])
    facts = ConfirmedFacts()
    facts.get("list", lambda: next(answers))
    with pytest.raises(StopIteration):
        facts.held()


def test_the_baseline_is_the_first_read_until_forget():
    answers = iter(["a", "b", "a", "c"])
    facts = ConfirmedFacts()
    facts.get("fact", lambda: next(answers))
    assert not facts.held()
    assert facts.held()
    facts.forget()
    assert facts.get("fact", lambda: next(answers)) == "c"
