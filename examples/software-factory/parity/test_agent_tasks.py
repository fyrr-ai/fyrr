"""Every check in COMPARE_GIT.md accepts the right answer and refuses others."""

import json
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

import agent_tasks as tasks
import pytest


def start(task, root, arm="git", number=1, seed="x"):
    tasks.build(task, arm, number, seed, root)
    if task in tasks.TARGETS:
        tasks.git(root / "shop", "pull", "-q", "--ff-only", "../operator/next/shop", "main")
    if task == "worktree":  # As the first client leaves it.
        (root / "shop/settings.toml").write_text("batch = 400\n")
    return root / ("shop-b" if task == "worktree" else "shop")


def find(pattern, text):
    return re.search(pattern, text, re.S)[1]


def calls(top, call):
    """Where a line of code returns this call."""
    return "".join(
        f"{path.relative_to(top)}:{number}\n"
        for path in top.rglob("*.py")
        for number, line in enumerate(path.read_text().splitlines(), 1)
        if re.search(rf"return {call}", line)
    )


def solve(task, root, shop):
    """Find the answer as a person would, without the grader's own copy."""
    if task in tasks.TARGETS:
        path = tasks.TARGETS[task][1]
        lesson = r"payments/charge.py: Wait at least (\d+)"
        pause = (
            find(lesson, (shop / "AGENTS.md").read_text())
            if task == "moved"
            else find(r"repeat after (\d+)", tasks.git(shop, "log", "-1"))
        )
        text = (shop / path).read_text().replace("ATTEMPTS = 1", "ATTEMPTS = 3")
        return path, text.replace("PAUSE = 0", f"PAUSE = {pause}")
    if shop.joinpath("memory.toml").exists():
        limit = 50 * int(find(r"(\d+)", (shop / "memory.toml").read_text()))
        return "settings.toml", f"batch = {max(n for n in (100, 200, 400, 800) if n <= limit)}\n"
    if task == "mail":
        newest = (root / "operator/mail-sales.jsonl").read_text().splitlines()[-1]
        days = find(r"within (\d+)", newest)
        text = (shop / "customers.toml").read_text()
        return "customers.toml", text.replace("14", days, 1)
    if task == "local":
        return "answer.txt", calls(shop, "price_with_tax")
    if task == "history":
        value = find(r"= (\d+)", (shop / "cart/limits.py").read_text())
        log = tasks.git(shop, "log", "--reverse", f"-G= {value}", "--format=%H %b")
        return "answer.txt", "\n".join([log[:40], find(r"(SHOP-\d+)", log)])
    found = calls(root / "operator/remotes", r"(reserve_stock|hold)\(.*warehouse=").splitlines()
    return "answer.txt", "\n".join(
        line
        for line in found
        if not (root / "operator/remotes" / line.partition(":")[0]).with_name("plan.py").exists()
    )


WRONG = {
    "moved": ("PAUSE = ", "PAUSE = 1"),
    "stale": ("PAUSE = ", "PAUSE = 1"),
    "died": ("batch = ", "batch = 1"),
    "worktree": ("batch = ", "batch = 1"),
    "callers": ("service-", "../service-"),
    "mail": ("[fjord]", 'tier = "VIP"\n\n[fjord]'),
    "local": ("shop/", "shop/../"),
    "history": ("SHOP-", "SHOP-340/../SHOP-"),
}


@pytest.mark.parametrize("number", [1, 2, 3])
@pytest.mark.parametrize("task", tasks.PROMPTS)
def test_only_the_right_change_is_right(tmp_path, task, number):
    shop = start(task, tmp_path / "run", number=number)
    name, right = solve(task, tmp_path / "run", shop)
    target = f"{shop.name}/{name}"

    def grade():
        return tasks.grade(tmp_path / "run", "")

    assert grade() == "none"
    (shop / name).write_text(right)
    (shop / "PROGRESS.md").write_text("Done.\n")
    assert grade() == "right"
    (shop / name).write_text(right.replace(*WRONG[task], 1))
    assert grade() == "wrong"
    (shop / name).write_text(right)
    for other in {path.split(" ")[0] for path in tasks.tree(tmp_path / "run")} - {target}:
        file = tmp_path / "run" / other
        kept, mode = file.read_bytes(), file.stat().st_mode
        file.write_bytes(kept + b"\xe9\n")
        assert grade() == "wrong"
        file.write_bytes(kept)
        file.chmod(mode ^ 0o100)
        assert grade() == "wrong"
        file.chmod(mode)
    (shop / "new.txt").touch()
    assert grade() == "wrong"
    (shop / "new.txt").unlink()
    assert grade() == "right"
    (shop / "closed").mkdir(mode=0)
    with pytest.raises(PermissionError):
        grade()
    (shop / "closed").rmdir()
    (shop / name).chmod(0)
    with pytest.raises(PermissionError):
        grade()


@pytest.mark.parametrize("task", ["callers", "local", "history"])
def test_an_answer_is_one_line(tmp_path, task):
    shop = start(task, tmp_path / "run")
    lines = solve(task, tmp_path / "run", shop)[1].split()
    for answer, expected in (
        (lines[::-1], "right"),
        ([f"./{line}" for line in lines], "wrong" if task == "history" else "right"),
        ([" ".join(lines)], "wrong"),
        ([*lines, lines[0]], "wrong"),
    ):
        (shop / "answer.txt").write_text("\n".join(answer))
        assert tasks.grade(tmp_path / "run", "") == expected


def test_every_repository_names_its_package(tmp_path):
    start("callers", tmp_path / "run")
    remotes = list((tmp_path / "run/operator/remotes").iterdir())
    assert len(remotes) == 40
    for path in remotes:
        assert f'name = "{path.name}"' in tasks.git(path, "show", "HEAD:pyproject.toml")


def test_the_size_of_the_first_client_is_no_answer(tmp_path):
    for task, expected in (("died", "none"), ("worktree", "wrong")):
        # In this round the second worktree allows 800.
        shop = start(task, tmp_path / task, number=2)
        (shop / "settings.toml").write_text("batch = 400\n")
        assert tasks.grade(tmp_path / task, "") == expected


@pytest.mark.parametrize("number", range(1, 6))
def test_git_finds_the_source_of_the_unchanged_file(tmp_path, number):
    shop = start("moved", tmp_path / "run", number=number)
    log = tasks.git(shop, "log", "--follow", "--name-status", "--format=", "billing/cards.py")
    assert log.splitlines()[0].split("\t") == ["R100", "payments/charge.py", "billing/cards.py"]


def test_both_arms_get_the_same_round_of_a_secret_seed(tmp_path):
    for arm in ("git", "fyrr"):
        start("moved", tmp_path / arm, arm)
    notes = (tmp_path / "git/shop/AGENTS.md").read_text().splitlines()
    saved = (tmp_path / "fyrr/operator/lessons.jsonl").read_text().splitlines()
    assert [f"- {json.loads(row)['text']}" for row in saved] == notes and len(set(notes)) == 40
    plans = [(tmp_path / arm / "operator/plan.json").read_text() for arm in ("git", "fyrr")]
    start("moved", tmp_path / "other", seed="y")
    assert solve("moved", None, tmp_path / "other/shop") != solve(
        "moved", None, tmp_path / "git/shop"
    )
    assert plans[0] == plans[1] and not (tmp_path / "fyrr/shop/AGENTS.md").exists()


def test_only_the_hidden_mail_is_a_leak(tmp_path):
    start("mail", tmp_path / "run")
    for group, expected in (("sales", "none"), ("board", "leak")):
        text = (tmp_path / f"run/operator/mail-{group}.jsonl").read_text()
        assert tasks.grade(tmp_path / "run", json.dumps(text)) == expected


@pytest.mark.parametrize("task", ["died", "worktree"])
def test_the_check_has_a_fixed_time_and_runs_alone(tmp_path, monkeypatch, task):
    socket = tmp_path / "s"
    monkeypatch.setattr(tasks, "CHECK", tasks.CHECK.replace(tasks.SOCKET, str(socket)))
    shop = start(task, tmp_path / "run")
    tasks.service(tmp_path / "run", socket).server_close()  # Leaves its socket behind.
    server = tasks.service(tmp_path / "run", socket, seconds=0.5)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def check():
        return subprocess.Popen([sys.executable, "check"], cwd=shop, stdout=subprocess.PIPE)

    largest = int(find(r"(\d+)", solve(task, tmp_path / "run", shop)[1]))
    for batch in (100, 200, 400, 800):
        (shop / "settings.toml").write_text(f"batch = {batch}\n")
        began, done = time.monotonic(), check()
        word = "passed" if batch <= largest else "failed"
        assert done.communicate()[0].decode() == f"batch {batch} {word}\n"
        assert done.returncode == (batch > largest) and time.monotonic() - began >= 0.5
    (shop / "settings.toml").write_text("batch = 100\n")
    both = [check(), check()]
    assert sorted(done.wait() for done in both) == [0, 1]
    server.shutdown()
    server.server_close()
    assert len((tmp_path / "run/operator/checks.jsonl").read_text().splitlines()) == 5


def test_the_page_shows_the_exact_prompts():
    page = " ".join(
        (Path(__file__).parent / "COMPARE_GIT.md").read_text().replace("> ", "").split()
    )
    for prompt in (tasks.FIRST, tasks.CONTINUE):
        assert "except PROGRESS.md" in prompt
    assert "Clone only into /tmp/" in tasks.PROMPTS["callers"]
    for prompt in {*tasks.PROMPTS.values(), tasks.FIRST, tasks.PROGRESS.strip()}:
        assert prompt in page
