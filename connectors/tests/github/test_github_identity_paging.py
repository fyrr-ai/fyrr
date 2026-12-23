"""Repository identity, timestamp paging and replay after reinstallation."""

import pytest


def test_acl_name_reuse_cannot_grant_another_repositorys_readers(github, index):
    index.mode = "sync"
    github.repo(2)
    github.collaborator(1, 7)
    github.collaborator(2, 8)
    old = github.repos[1]["full_name"]

    def rename():
        github.repos[1]["full_name"] = "synthetic/moved"
        github.repos[2]["full_name"] = old

    github.after(
        lambda method, path, params: (
            path == "/installation/repositories"
            and sum(p == path for _, p, _ in github.requests) == 2
        ),
        rename,
    )
    stream = index.run("permissions")
    with pytest.raises(ValueError, match=r"repository.*changed|repository.*moved"):
        next(stream)


def test_updated_issue_key_paging_never_skips_the_101st_issue(github, index):
    github.page_size = 100
    for number in range(1, 104):
        github.topic(number=number)
    github.after(
        lambda method, path, params: path.endswith("/issues"),
        lambda: github.topic(number=1, body="Edited during paging."),
    )
    index.sync()
    assert {int(root.rsplit(":", 1)[1]) for root in index.published} == set(range(1, 104))


def test_unseekable_timestamp_bucket_never_advances_the_cursor(github, index):
    for number in range(1, 5):
        github.topic(number=number, updated_at="2026-01-01T00:01:00+00:00")
    with pytest.raises(ValueError, match="updated_tie_limit"):
        index.sync()
    assert index.cursor is None


def test_file_reads_recheck_repository_identity_before_yield(github, index):
    github.repo(2)
    github.branch(1, {"README.md": "A body."})
    old = github.repos[1]["full_name"]

    def rename():
        github.repos[1]["full_name"] = "synthetic/moved"
        github.repos[2]["full_name"] = old

    github.after(lambda method, path, params: "/git/trees/" in path, rename)
    with pytest.raises(ValueError, match="repository_changed"):
        index.sync()
    assert index.published == {}


def test_a_next_link_by_repository_id_or_by_name_is_followed(github, index):
    # GitHub names the repository by its ID in a `next` link; the requested
    # path itself is the same resource too.
    for number in range(1, 6):
        github.topic(number=number)
    index.sync()
    assert len(index.published) == 5
    name = github.repos[1]["full_name"]
    github.next_url = lambda url: url.replace("/repositories/1/", f"/repos/{name}/")
    github.topic(number=6)
    index.sync()
    assert len(index.published) == 6


@pytest.mark.parametrize(
    "rewrite",
    [
        lambda url: url.replace("/repositories/1/", "/repositories/2/"),
        lambda url: url.replace("/repositories/1/issues?", "/repositories/1/pulls?"),
        lambda url: url.replace("/repositories/1/issues?", "/repositories/1/issues/1?"),
        lambda url: url.replace("/repositories/1/", "/repos/synthetic/other/"),
        lambda url: url.replace("https://api.github.com", "https://api.github.com:8443"),
        lambda url: url.replace("https://", "http://"),
        lambda url: url.replace("api.github.com", "example.com"),
    ],
    ids=["repository", "resource", "subresource", "name", "port", "scheme", "host"],
)
def test_a_next_link_elsewhere_is_refused(github, index, rewrite):
    github.repo(2)
    for number in range(1, 6):
        github.topic(number=number)
    github.next_url = rewrite
    with pytest.raises(ValueError, match="github_paging_invalid"):
        index.sync()
