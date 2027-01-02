"""Every grader of program_checks.py takes the right answer and refuses others."""

import copy
import re

import program_checks as checks
import pytest


def right_answer(check, grade):
    """What a perfect arm would say, from the expectation of the grader."""
    if check == "find":
        return {question: [record] for question, record in grade.args[0].items()}
    if check == "access":
        own = {p: [w for w, owner in grade.args[0].items() if owner == p] for p in checks.PEOPLE}
        return {"before": own, "after": {"ann": [], "ben": own["ben"]}}
    if check == "erase":
        records, erased = grade.args
        before = {place: list(records) for place in checks.ERASE_PLACES}
        left = {place: [w for w in records if w != erased] for place in before}
        return {"before": before, "after": left, "restarted": copy.deepcopy(left)}
    if check == "code":
        return {
            f"{row['repository']} {row['name']}": {
                part: [re.sub(r"-\d+$", "", place) for place in row[part].split()]
                for part in ("definition", "calls")
            }
            for row in grade.args[0]
        }
    places = {n: {"place": p, "warning": False} for n, p in grade.args[0].items() if p}
    return {"before": list(grade.args[0]), "after": places}


def sixth(answer):
    question = next(iter(answer))
    answer[question] = ["r1", "r3", "r5", "r7", "r9", *answer[question]]


def add_line(answer):
    answer["google/uuid NewV7"]["calls"].append("version7.go:47")


def wrong_line(answer):
    answer["google/uuid NewV7"]["definition"] = ["version7.go:22"]


WRONG = {
    "the sixth hit": ("find", sixth, 1),
    "a record of somebody else": (
        "access",
        lambda a: a["before"]["ben"].append(a["before"]["ann"][0]),
        1,
    ),
    "the access stays": ("access", lambda a: a["after"].update(ann=a["before"]["ann"]), 10),
    "the access of all ends": ("access", lambda a: a["after"].update(ben=[]), 10),
    "still on the disk": ("erase", lambda a: a["after"].update(disk=a["before"]["disk"]), 1),
    "its ID is still on the disk": (
        "erase",
        lambda a: a["after"].update({"ID on disk": a["before"]["ID on disk"]}),
        1,
    ),
    "all records are gone": ("erase", lambda a: a["restarted"].update(search=[]), 1),
    "a scan that sees nothing": ("erase", lambda a: a["before"].update(disk=[]), 2),
    "a comment as a call": ("code", add_line, 1),
    "one call is missing": ("code", lambda a: a["google/uuid NewV7"]["calls"].pop(), 1),
    "the line above": ("code", wrong_line, 1),
    "the old place": (
        "lesson",
        lambda a: a["after"]["send_1"].update(place="shop/part_1.py:send_1"),
        1,
    ),
    "the old name": (
        "lesson",
        lambda a: a["after"]["send_2"].update(place="shop/next_2.py:send_2"),
        1,
    ),
    "an edited function without a warning": (
        "lesson",
        lambda a: a["after"].update(send_3={"place": "shop/part_3.py:send_3", "warning": False}),
        1,
    ),
    "a lesson that was never there": ("lesson", lambda a: a["before"].remove("send_4"), 1),
}


@pytest.mark.parametrize("check", ["find", "access", "erase", "code", "lesson"])
def test_the_right_answer_counts_and_silence_does_not(check, tmp_path):
    _, grade = getattr(checks, f"{check}_input")(tmp_path)
    right = grade(right_answer(check, grade))
    assert all(right.values())
    assert len(right) == {"find": 40, "access": 20, "erase": 10, "code": 110, "lesson": 25}[check]
    assert not any(grade({}).values())


@pytest.mark.parametrize("case", WRONG)
def test_a_wrong_answer_is_refused(case, tmp_path):
    check, spoil, refused = WRONG[case]
    _, grade = getattr(checks, f"{check}_input")(tmp_path)
    answer = copy.deepcopy(right_answer(check, grade))
    spoil(answer)
    assert list(grade(answer).values()).count(False) == refused


def test_a_place_that_a_product_lacks_is_left_out(tmp_path):
    _, grade = checks.erase_input(tmp_path)
    answer = right_answer("erase", grade)
    for when in answer:
        answer[when] = {**answer[when], "history": None}
    assert len(grade(answer)) == 8 and all(grade(answer).values())


@pytest.mark.parametrize(("check", "right"), [("find", 21), ("erase", 10), ("lesson", 25)])
def test_the_baseline_runs(check, right, tmp_path):
    """`access` needs Docker and `code` the network, so they run by hand."""
    _, result = checks.run("base", check, tmp_path)
    assert sum(result.values()) == right


def test_half_of_the_questions_share_no_word_with_their_record(tmp_path):
    (records, questions), grade = checks.find_input(tmp_path)
    assert (len(records), len(questions)) == (200, 40)

    def words(text):  # By their first five letters: `bill` and `billing` still differ.
        return {word[:5] for word in re.findall(r"\w{4,}", text.lower())}

    shared = [bool(words(q) & words(records[r])) for q, r in grade.args[0].items()]
    assert shared == [False] * 20 + [True] * 20


def test_the_disk_scan_sees_a_word_inside_a_longer_run_of_hex(tmp_path):
    (records, erased), _ = checks.erase_input(tmp_path)
    (tmp_path / "ids").write_text(f"069b46{erased}3ab2")
    assert checks.on_disk(tmp_path, records) == {"disk": [], "ID on disk": [erased]}
