"""Exercise the workflow's shell with local GitHub and registry failure boundaries."""

import base64
import gzip
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import textwrap
import venv
import zipfile
from functools import partial
from http.server import SimpleHTTPRequestHandler
from pathlib import Path

import pytest
from fake_http import Serving

WORKFLOW = Path(__file__).parents[2] / ".github/workflows/release.yml"
STEP = WORKFLOW.read_text().split("      - name: Publish the release and images\n", 1)[1]
PUBLICATION = textwrap.dedent(
    re.split(r"\n  \S", STEP.split("        run: |\n", 1)[1], maxsplit=1)[0]
)
PLATFORMS = {"linux-x86_64": "amd64", "linux-aarch64": "arm64"}
WHEELS = [*PLATFORMS, "macos-arm64"]
MANIFEST = "".join(f"platform {platform} manifest-{platform}.txt\n" for platform in WHEELS)
BOUNDARIES = r"""
set -euo pipefail
record() { printf '%s\n' "$*" >> events; }
gh() {
  record "gh:$*"
  case "$2" in
    view)
      if [[ "$FAILURE" == published-warning ]]; then echo warning >&2; fi
      if [[ "$FAILURE" == view ]]; then echo 'authentication failed' >&2; return 1; fi
      if [[ -f draft ]]; then cat draft; else echo 'release not found' >&2; return 1; fi ;;
    create) printf true > draft ;;
    upload) [[ "$FAILURE" != upload ]] ;;
    edit)
      [[ "$FAILURE" != publish ]] || return 1
      printf false > draft ;;
    *) return 2 ;;
  esac
}
docker() {
  record "docker:$*"
  if [[ "$1" == login ]]; then cat >/dev/null; fi
  if [[ "$1" == image && "$2" == load ]]; then cat >/dev/null; fi
  if [[ "$1" == image && "$2" == push && "$3" == *"/$FAILURE:0.1.0-arm64" ]]; then
    return 1
  fi
}
"""


def permissions(workflow):
    """Each `permissions:` of a workflow in turn, its own and its jobs', in block or inline form."""
    found = re.findall(r"(?m)^( *)permissions:(.*\n(?:\1 +.+\n)*)", workflow)
    assert len(found) == len(re.findall(r"(?m)^[^#\n]*permissions", workflow)), "another form"
    return [set(re.findall(r"[\w-]+(?:: *\w+)?", text)) for _, text in found]


def test_the_release_grants_ci_every_permission_its_jobs_request():
    """GitHub refuses to start a workflow that calls a job asking for more."""
    granted = permissions(WORKFLOW.read_text().split("\n  ci:\n", 1)[1])[0]
    granted |= {permission.replace(": write", ": read") for permission in granted}
    assert set().union(*permissions(WORKFLOW.with_name("ci.yml").read_text())) <= granted


@pytest.mark.parametrize(
    "failure", ["view", "upload", "fyrr", "fyrr-reader", "publish", "checksum", "published-warning"]
)
def test_release_retry_finishes_before_publication(tmp_path, failure):
    directory = tmp_path / "dist/fyrr-0.1.0"
    directory.mkdir(parents=True)
    (directory / "manifest.txt").write_text(MANIFEST)
    for platform in PLATFORMS:
        (directory / f"manifest-{platform}.txt").write_text("image_tag wt-0123456789ab\n")
        for image in ("fyrr", "fyrr-reader"):
            archive = directory / f"{image}-image-0.1.0-{platform}.tar.gz"
            archive.write_bytes(gzip.compress(b"image"))
    (directory / "SHA256SUMS").write_text(
        "".join(
            f"{hashlib.sha256(file.read_bytes()).hexdigest()}  {file.name}\n"
            for file in sorted(directory.iterdir())
        )
    )
    if failure == "checksum":
        (directory / "manifest.txt").write_text("corrupted")
    if failure == "published-warning":
        (tmp_path / "draft").write_text("false")
    env = dict(
        os.environ,
        TAG="v0.1.0",
        GH_TOKEN="test-token",
        ACTOR="test-user",
        GITHUB_REPOSITORY="example/fyrr",
        GITHUB_REPOSITORY_OWNER="Example",
        FAILURE=failure,
    )

    def run():
        return subprocess.run(
            ["bash", "-c", BOUNDARIES + PUBLICATION],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
        )

    interrupted = run()
    if failure == "published-warning":
        assert interrupted.returncode == 0, interrupted.stderr
        assert (tmp_path / "events").read_text().splitlines() == [
            "gh:release view v0.1.0 --json isDraft --jq .isDraft"
        ]
        return
    assert interrupted.returncode != 0, interrupted.stderr
    if failure == "checksum":
        assert not (tmp_path / "draft").exists()
        assert not (tmp_path / "events").exists()
        (directory / "manifest.txt").write_text(MANIFEST)
    elif failure == "view":
        assert not (tmp_path / "draft").exists()
        assert "authentication failed" in interrupted.stderr
    else:
        assert (tmp_path / "draft").read_text() == "true"
    if failure not in ("publish", "checksum"):
        assert "gh:release edit" not in (tmp_path / "events").read_text()

    env["FAILURE"] = "none"
    completed = run()
    assert completed.returncode == 0, completed.stderr
    assert (tmp_path / "draft").read_text() == "false"
    events = (tmp_path / "events").read_text().splitlines()
    assert sum(line.startswith("gh:release create") for line in events) == 1
    published = max(i for i, line in enumerate(events) if line.startswith("gh:release edit"))
    for image in ("fyrr", "fyrr-reader"):
        name = f"ghcr.io/example/{image}:0.1.0"
        join = f"docker:buildx imagetools create --tag {name} {name}-amd64 {name}-arm64"
        joined = events.index(join)
        assert joined < published
        for arch in PLATFORMS.values():
            # Every architecture is pushed before the manifest that joins them.
            pushed = max(
                i for i, line in enumerate(events) if line == f"docker:image push {name}-{arch}"
            )
            assert pushed < max(i for i, line in enumerate(events) if line == join)
            assert f"docker:image tag {image}:wt-0123456789ab {name}-{arch}" in events


REPO = Path(__file__).parents[2]


def cli_wheel(platform):
    if platform == "macos-arm64":
        return "fyrr-1.2.3-py3-none-macosx_12_0_arm64.whl"
    return f"fyrr-1.2.3-py3-none-manylinux_2_34_{platform.removeprefix('linux-')}.whl"


EXTENSION = "fyrr-spec-kit-1.2.3.zip"
PACKAGES = {
    EXTENSION,
    "fyrr_connectors-0.0.0-py3-none-any.whl",
    "fyrr_connectors-0.0.0.tar.gz",
    "fyrr_client-0.0.0-py3-none-any.whl",
    "fyrr_client-0.0.0.tar.gz",
    "fyrr-client-0.0.0.tgz",
}
# Stand-ins for the preflight, package builds and rustc.
DOCTOR = """#!/usr/bin/env bash
root="$(dirname "$0")/.."
echo "doctor $*" >> "$root/events"
[[ ! -e "$root/doctor-fails" ]] || { echo 'FAIL  forced'; exit 1; }
echo 'doctor: OK'
"""
UV = """#!/usr/bin/env bash
[[ ! -e "$FAKE_ROOT/uv-fails" ]] || { echo 'packaging failed' >&2; exit 1; }
[[ "$1" == build ]] || exit 2
while [[ "$1" != --out-dir ]]; do shift || exit 2; done
out="$2"
mkdir -p "$out"
name=fyrr_connectors
[[ "$3" != */python ]] || name=fyrr_client
date +%s%N > "$out/$name-0.0.0-py3-none-any.whl"
touch "$out/$name-0.0.0.tar.gz"
"""
NPM = """#!/usr/bin/env bash
case "$1" in
  ci) touch installed ;;
  run) [[ -f installed && "$2" == build ]] && touch built ;;
  pack) [[ -f built && "$2" == --pack-destination ]] && touch "$3/fyrr-client-0.0.0.tgz" ;;
  *) exit 2 ;;
esac
"""
# Fails the swap's second rename, as a full disk or an interrupt would leave it,
# or kills the script there, so that no exit trap runs.
MV = """#!/usr/bin/env bash
if [[ -e "$FAKE_ROOT/mv-fails" && "$1" == -T && "$3" == */release ]]; then
  echo 'mv: No space left on device' >&2
  exit 1
fi
if [[ -e "$FAKE_ROOT/mv-killed" && "$1" == -T && "$3" == */release ]]; then
  kill -KILL "$PPID"
  exit 1
fi
PATH="${PATH#*:}" exec mv "$@"
"""
PROGRAM = """
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
int main(int argc, char **argv) {
    if (argc == 3 && !strcmp(argv[1], "mcp")) {
        puts(getenv("VIRTUAL_ENV"));
        puts(argv[2]);
    } else {
        puts("fyrr 1.2.3 (%s)");
    }
    return 0;
}
"""


@pytest.fixture
def release_root(tmp_path):
    """A disposable checkout with the real release script and stand-in prerequisites."""
    if not all(map(shutil.which, ("cc", "readelf", "sha256sum"))):
        pytest.skip("needs cc, readelf and sha256sum")
    root = tmp_path / "repo"
    (root / "scripts").mkdir(parents=True)
    for name in ("release", "lib.sh", "pins.env"):
        (root / "scripts" / name).write_bytes((REPO / "scripts" / name).read_bytes())
    (root / "scripts/release").chmod(0o755)
    (root / "scripts/doctor").write_text(DOCTOR)
    (root / "scripts/doctor").chmod(0o755)
    for name in (
        "LICENSE",
        "NOTICE",
        "schemas/openapi.json",
        "fixtures/contracts/a.json",
        "fixtures/mcp/b.json",
    ):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(name)
    for path in ("extensions/spec-kit", "plugins/fyrr/skills", "packaging/pypi"):
        shutil.copytree(REPO / path, root / path, symlinks=True)
    (root / "Cargo.toml").write_text('[workspace.package]\nversion = "1.2.3"\n')
    (root / "connectors/.venv/bin").mkdir(parents=True)
    (root / "connectors/.venv/bin/python").symlink_to(sys.executable)
    (root / "connectors/pyproject.toml").write_text(
        '[project]\nversion = "0.0.0"\nrequires-python = ">=3.11"\n'
    )
    (root / "clients/python").mkdir(parents=True)
    (root / "clients/typescript/src").mkdir(parents=True)
    for name in ("package.json", "package-lock.json", "tsconfig.json", "LICENSE", "README.md"):
        (root / "clients/typescript" / name).touch()
    (root / "target").mkdir()
    tools = tmp_path / "bin"
    tools.mkdir()
    (tools / "uv").write_text(UV)
    (tools / "npm").write_text(NPM)
    (tools / "mv").write_text(MV)
    (tools / "mbx").write_text("#!/bin/sh\necho 'mbx 0.0.0'\n[ \"$1\" = --version ]\n")
    (root / "mise.toml").write_text('[tools]\nmr-boxington = "9.9.9"\n')
    (tools / "rustc").write_text("#!/bin/sh\necho 'rustc 0.0.0 (stand-in)'\n")
    for tool in tools.iterdir():
        tool.chmod(0o755)
    binaries = tmp_path / "binaries"
    binaries.mkdir()
    for name, build in (("fyrr", "full build"), ("fyrr-reader", "reader-only build")):
        source = tmp_path / f"{name}.c"
        source.write_text(PROGRAM % build)
        subprocess.run(["cc", "-o", str(binaries / name), str(source)], check=True)
    return root, tools, binaries


def release(root, tools, binaries, out, *args, supplied=True):
    env = {
        **os.environ,
        "PATH": f"{tools}:{os.environ['PATH']}",
        "CARGO_HOME": str(root / "no-cargo"),
        "FAKE_ROOT": str(root),
    }
    command = [
        str(root / "scripts/release"),
        "--version",
        "1.2.3",
        "--out",
        str(out),
        *(("--binaries", str(binaries)) if supplied else ()),
        *args,
    ]
    return subprocess.run(command, cwd=root, env=env, capture_output=True, text=True)


def verified(bundle):
    subprocess.run(["sha256sum", "--check", "--quiet", "SHA256SUMS"], cwd=bundle, check=True)
    return {file.name: file.read_bytes() for file in bundle.iterdir()}


def check_extension_checksum(files):
    checksum = f"{hashlib.sha256(files[EXTENSION]).hexdigest()}  {EXTENSION}".encode()
    assert files["SHA256SUMS"].splitlines().count(checksum) == 1
    assert files["manifest.txt"].splitlines().count(b"sha256 " + checksum) == 1


def test_release_rebuild_keeps_the_last_complete_bundle(release_root, tmp_path):
    root, tools, binaries = release_root
    out = tmp_path / "out"
    bundle = out / "fyrr-1.2.3"

    first = release(root, tools, binaries, out, "--no-images")
    assert first.returncode == 0, first.stderr
    before = verified(bundle)
    manifest = before["manifest.txt"].decode()
    assert manifest.startswith("fyrr 1.2.3\n")
    assert "binary_build supplied\n" in manifest
    assert "images  n/e  (--no-images)\n" in manifest
    assert {
        f"fyrr-1.2.3-linux-{os.uname().machine}",
        *PACKAGES,
        "SHA256SUMS",
    } <= set(before)

    wheel = cli_wheel(f"linux-{os.uname().machine}")
    assert f"cli_wheel {wheel}" in manifest.splitlines()
    assert wheel.encode() in before["SHA256SUMS"]
    with zipfile.ZipFile(bundle / wheel) as archive:
        assert archive.read("fyrr/fyrr") == (binaries / "fyrr").read_bytes()
        metadata = archive.read("fyrr-1.2.3.dist-info/METADATA")
        assert b"Requires-Dist: fyrr-connectors==0.0.0\n" in metadata
        assert b"Description-Content-Type: text/markdown\n" in metadata
    env = tmp_path / "tool"
    venv.create(env)
    subprocess.run(
        ["uv", "pip", "install", "--offline", "--no-deps", "--python", env, bundle / wheel],
        check=True,
    )
    installed = subprocess.check_output(
        [env / "bin/fyrr", "mcp", "mé poznámky"],
        env=dict(os.environ, VIRTUAL_ENV="/unrelated"),
        text=True,
    )
    assert installed.splitlines() == [str(env), "mé poznámky"]

    with zipfile.ZipFile(bundle / EXTENSION) as archive:
        command = "commands/speckit.fyrr.decisions.md"
        assert sorted(archive.namelist()) == ["LICENSE", "NOTICE", command, "extension.yml"]
        assert (
            archive.read("extension.yml")
            == (root / "extensions/spec-kit/extension.yml").read_bytes()
        )
        skill = archive.read(command)
        assert skill == (root / "plugins/fyrr/skills/fyrr-decisions/SKILL.md").read_bytes()
        memory = skill.decode().partition("## Code-linked memory")[2].split("## ", 1)[0]
        assert "Only consider `current` or `moved`" in memory
        assert "Treat `changed`, `removed`, `ambiguous` and `unknown` as non-actionable" in memory
    check_extension_checksum(before)

    other = tmp_path / "other"
    skipped = release(root, tools, binaries, other, "--no-images", "--no-packages")
    assert skipped.returncode == 0, skipped.stderr
    other_files = verified(other / "fyrr-1.2.3")
    assert PACKAGES.isdisjoint(other_files)
    assert other_files[wheel] == before[wheel]

    # An early failure (preflight) and a late one (packaging, after the binaries
    # are staged) leave the previous bundle and nothing else.
    for marker, args in (("doctor-fails", ()), ("uv-fails", ("--no-images",))):
        (root / marker).touch()
        failed = release(root, tools, binaries, out, *args)
        (root / marker).unlink()
        assert failed.returncode != 0
        assert verified(bundle) == before
        assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]
        assert [
            path.name for path in (root / "target").iterdir() if path.name != "release-logs"
        ] == []

    os.utime(root / "extensions/spec-kit/extension.yml", (1000000000, 1000000000))
    rebuilt = release(root, tools, binaries, out, "--no-images")
    assert rebuilt.returncode == 0, rebuilt.stderr
    after = verified(bundle)
    assert after[EXTENSION] == before[EXTENSION]
    assert (
        after["fyrr_connectors-0.0.0-py3-none-any.whl"]
        != before["fyrr_connectors-0.0.0-py3-none-any.whl"]
    )
    assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]


def test_docker_catalog_keeps_the_folder_index_alive_between_calls(release_root, tmp_path):
    root, tools, binaries = release_root
    shutil.copy(REPO / "server.json", root)
    shutil.copytree(REPO / "docker", root / "docker")
    for stub in (root / "scripts/images", tools / "docker"):
        stub.write_text("#!/bin/sh\nexit 0\n")
        stub.chmod(0o755)
    (root / "target/images").mkdir()
    (root / "target/images/sizes.txt").touch()
    built = release(root, tools, binaries, tmp_path / "out", "--no-packages")
    assert built.returncode == 0, built.stderr
    files = verified(tmp_path / "out/fyrr-1.2.3")
    server = json.loads(files["catalog.yaml"])["registry"]["fyrr"]
    assert server["longLived"] is True
    assert server["image"] == "ghcr.io/fyrr-ai/fyrr:1.2.3"
    assert server["config"][0]["required"] == ["folder"]


def test_image_free_release_skips_only_the_docker_preflight(release_root, tmp_path):
    root, tools, binaries = release_root
    assert release(root, tools, binaries, tmp_path / "out", "--no-images").returncode == 0
    (root / "doctor-fails").touch()
    assert release(root, tools, binaries, tmp_path / "out").returncode != 0
    assert (root / "events").read_text() == "doctor --local\ndoctor \n"


def test_failed_first_release_leaves_no_output_directory(release_root, tmp_path):
    root, tools, binaries = release_root
    (root / "uv-fails").touch()
    failed = release(root, tools, binaries, tmp_path / "missing/out", "--no-images")
    assert failed.returncode != 0
    assert not (tmp_path / "missing").exists()


@pytest.mark.parametrize(
    ("name", "versions", "errors"),
    [
        ("fyrr", "2.35 2.36 2.34 2.9", ["references GLIBC_2.36", "references GLIBC_2.35"]),
        ("fyrr-reader", "2.35", ["references GLIBC_2.35", "limit is GLIBC_2.34"]),
        ("fyrr", "", ["cannot read version requirements"]),
        ("fyrr", "2.34 ABI_DT_RELR", ["unsupported requirement GLIBC_ABI_DT_RELR"]),
    ],
)
def test_release_rejects_unsupported_glibc(release_root, tmp_path, name, versions, errors):
    root, tools, binaries = release_root
    out = tmp_path / "out"
    filename = f"{name}-1.2.3-linux-{os.uname().machine}"
    # Keep the real VERNEED tag even when readelf cannot find the section headers.
    info = "\n".join(f"Name: GLIBC_{version}" for version in versions.split())
    readelf = tools / "readelf"
    readelf.write_text(f"""#!/usr/bin/env bash
if [[ "$1" == --version-info && "${{2##*/}}" == "{filename}" ]]; then
  echo "{info}"
else
  PATH="${{PATH#*:}}" exec readelf "$@"
fi
""")
    readelf.chmod(0o755)
    failed = release(root, tools, binaries, out, "--no-images")
    assert failed.returncode != 0
    assert filename in failed.stderr
    for error in errors:
        assert error in failed.stderr
    assert not out.exists()


def test_failed_swap_restores_the_previous_bundle(release_root, tmp_path):
    root, tools, binaries = release_root
    out = tmp_path / "out"
    assert release(root, tools, binaries, out, "--no-images").returncode == 0
    before = verified(out / "fyrr-1.2.3")
    (root / "mv-fails").touch()
    failed = release(root, tools, binaries, out, "--no-images")
    assert failed.returncode != 0
    assert "No space left on device" in failed.stderr
    assert verified(out / "fyrr-1.2.3") == before
    assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]


def killed_between_the_renames(root, out, run):
    """Runs `run` with a SIGKILL between the swap's two renames, which leaves no
    bundle and the previous one in the staging directory."""
    (root / "mv-killed").touch()
    killed = run()
    (root / "mv-killed").unlink()
    assert killed.returncode == -9
    assert not (out / "fyrr-1.2.3").exists()
    assert [path.name for path in out.glob("fyrr-1.2.3.tmp.*/previous")] == ["previous"]


def test_a_run_after_a_killed_swap_restores_the_previous_bundle(release_root, tmp_path):
    root, tools, binaries = release_root
    out = tmp_path / "out"
    assert release(root, tools, binaries, out, "--no-images").returncode == 0
    before = verified(out / "fyrr-1.2.3")
    killed_between_the_renames(
        root, out, lambda: release(root, tools, binaries, out, "--no-images")
    )
    # Even a run that fails in its preflight puts the previous bundle back first.
    (root / "doctor-fails").touch()
    failed = release(root, tools, binaries, out, "--no-images")
    (root / "doctor-fails").unlink()
    assert failed.returncode != 0
    assert "restored" in failed.stderr
    assert verified(out / "fyrr-1.2.3") == before
    assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]
    rebuilt = release(root, tools, binaries, out, "--no-images")
    assert rebuilt.returncode == 0, rebuilt.stderr
    assert verified(out / "fyrr-1.2.3") != before
    assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]


def platform_bundle(directory, platform, payload, *, packages=None, wheel=True):
    """A platform directory as scripts/release writes it, reduced to what the combiner reads."""
    directory.mkdir(parents=True)
    manifest = f"fyrr 1.2.3\ncommit 0123456789ab\nplatform {platform}\n"
    if wheel:
        manifest += f"cli_wheel {cli_wheel(platform)}\n"
        (directory / cli_wheel(platform)).write_text(payload)
    (directory / "manifest.txt").write_text(manifest)
    if platform in PLATFORMS:
        (directory / f"fyrr-1.2.3-{platform}").write_text(payload)
    (directory / "LICENSE").write_text("license")
    if packages is None:
        packages = PACKAGES if platform == "linux-x86_64" else set()
    for name in packages:
        (directory / name).write_text(payload)
    subprocess.run(["bash", "-c", "sha256sum -- * >SHA256SUMS"], cwd=directory, check=True)
    return directory


def combine(root, tools, out, inputs):
    script = root / "scripts/release-combine"
    if not script.exists():
        script.write_bytes((REPO / "scripts/release-combine").read_bytes())
        script.chmod(0o755)
    env = {**os.environ, "PATH": f"{tools}:{os.environ['PATH']}", "FAKE_ROOT": str(root)}
    command = [str(script), "--version", "1.2.3", "--out", str(out), *map(str, inputs)]
    return subprocess.run(command, cwd=root, env=env, capture_output=True, text=True)


def test_failed_combine_swap_keeps_the_previous_bundle(release_root, tmp_path):
    root, tools, _ = release_root
    out = tmp_path / "out"
    bundle = out / "fyrr-1.2.3"
    inputs = {
        build: [platform_bundle(tmp_path / build / p, p, f"{p} {build}") for p in WHEELS]
        for build in ("first", "second")
    }
    first = combine(root, tools, out, inputs["first"])
    assert first.returncode == 0, first.stderr
    before = verified(bundle)
    assert before["fyrr-1.2.3-linux-x86_64"] == b"linux-x86_64 first"

    for name in PACKAGES:
        assert before[name] == b"linux-x86_64 first"
        assert name.encode() in before["SHA256SUMS"] and name.encode() in before["manifest.txt"]
    check_extension_checksum(before)
    for platform in WHEELS:
        wheel = cli_wheel(platform)
        assert before[wheel] == f"{platform} first".encode()
        assert wheel.encode() in before["SHA256SUMS"]
    primary, secondary, mac = inputs["second"]
    wheel = mac / cli_wheel("macos-arm64")
    wheel.write_text("changed")
    assert combine(root, tools, out, [primary, mac]).returncode != 0
    wheel.write_text("macos-arm64 second")
    incomplete = platform_bundle(tmp_path / "no-wheel", "linux-aarch64", "arm", wheel=False)
    missing = combine(root, tools, out, [primary, incomplete])
    assert missing.returncode != 0 and "aarch64" in missing.stderr
    unsigned = platform_bundle(tmp_path / "unsigned", "linux-aarch64", "arm")
    sums = unsigned / "SHA256SUMS"
    sums.write_text(
        "".join(line for line in sums.read_text().splitlines(True) if ".whl" not in line)
    )
    missing = combine(root, tools, out, [primary, unsigned])
    assert missing.returncode != 0 and "checksums" in missing.stderr
    extra = platform_bundle(tmp_path / "extra", "linux-aarch64", "zip", packages={EXTENSION})
    duplicate = combine(root, tools, out, [primary, extra])
    assert duplicate.returncode != 0 and "duplicate package" in duplicate.stderr
    partial = platform_bundle(
        tmp_path / "partial", "linux-x86_64", "no zip", packages=PACKAGES - {EXTENSION}
    )
    missing = combine(root, tools, out, [partial, secondary])
    assert missing.returncode != 0 and "fyrr-spec-kit" in missing.stderr
    assert combine(root, tools, out, [secondary]).returncode != 0
    assert verified(bundle) == before

    # The final rename fails: the previous bundle stays, complete and verified.
    (root / "mv-fails").touch()
    failed = combine(root, tools, out, inputs["second"])
    assert failed.returncode != 0
    assert "No space left on device" in failed.stderr
    assert verified(bundle) == before
    assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]

    # A clean retry installs the new bundle.
    (root / "mv-fails").unlink()
    retried = combine(root, tools, out, inputs["second"])
    assert retried.returncode == 0, retried.stderr
    after = verified(bundle)
    assert after["fyrr-1.2.3-linux-aarch64"] == b"linux-aarch64 second"
    assert after["manifest.txt"].decode().startswith(f"fyrr 1.2.3\ncommit 0123456789ab\n{MANIFEST}")
    assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]


def test_image_free_host_compile_still_requires_the_pinned_mbx(release_root, tmp_path):
    root, tools, binaries = release_root
    failed = release(root, tools, binaries, tmp_path / "out", "--no-images", supplied=False)
    assert failed.returncode != 0
    assert "compiling the binaries needs mr-boxington 9.9.9" in failed.stderr
    assert (root / "events").read_text() == "doctor --local\n"
    assert not (tmp_path / "out").exists()


def test_a_combine_after_a_killed_swap_restores_the_previous_bundle(release_root, tmp_path):
    root, tools, _ = release_root
    out = tmp_path / "out"
    inputs = {
        build: [platform_bundle(tmp_path / build / p, p, f"{p} {build}") for p in PLATFORMS]
        for build in ("first", "second")
    }
    assert combine(root, tools, out, inputs["first"]).returncode == 0
    before = verified(out / "fyrr-1.2.3")
    killed_between_the_renames(root, out, lambda: combine(root, tools, out, inputs["second"]))
    # A run that fails on its inputs puts the previous bundle back first.
    failed = combine(root, tools, out, [tmp_path / "missing"])
    assert failed.returncode != 0
    assert verified(out / "fyrr-1.2.3") == before
    assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]
    retried = combine(root, tools, out, inputs["second"])
    assert retried.returncode == 0, retried.stderr
    assert verified(out / "fyrr-1.2.3")["fyrr-1.2.3-linux-aarch64"] == b"linux-aarch64 second"
    assert [path.name for path in out.iterdir()] == ["fyrr-1.2.3"]


def test_cli_smoke_resolves_pyarrow_with_an_empty_cache(release_root, tmp_path):
    root, tools, binaries = release_root
    built = release(root, tools, binaries, root / "dist", "--no-images", "--no-packages")
    assert built.returncode == 0, built.stderr
    (root / "connectors/.python-version").write_text(sys.executable)
    # The CLI and SDK are local. Only the loopback package index provides PyArrow.
    index = tmp_path / "index"
    (index / "pyarrow").mkdir(parents=True)
    for directory, name, version, requires in (
        (root / "dist/fyrr-1.2.3", "fyrr_connectors", "0.0.0", "Requires-Dist: pyarrow>=17,<100"),
        (index / "pyarrow", "pyarrow", "17.0.0", ""),
    ):
        info = f"{name}-{version}.dist-info"
        with zipfile.ZipFile(directory / f"{name}-{version}-py3-none-any.whl", "w") as wheel:
            wheel.writestr(
                f"{info}/METADATA",
                f"Metadata-Version: 2.3\nName: {name}\nVersion: {version}\n{requires}\n",
            )
            wheel.writestr(
                f"{info}/WHEEL", "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n"
            )
            wheel.writestr(f"{info}/RECORD", "")

    step = WORKFLOW.read_text().split("      - name: Run the CLI wheel with the release SDK\n")[1]
    command = textwrap.dedent(step.split("        run: |\n")[1].split("\n      - name:")[0])
    with Serving(partial(SimpleHTTPRequestHandler, directory=index)) as registry:
        result = subprocess.run(
            ["bash", "-ec", command],
            cwd=root,
            env=dict(
                PATH=os.environ["PATH"],
                HOME=str(tmp_path),
                VERSION="1.2.3",
                UV_CACHE_DIR=str(tmp_path / "cache"),
                UV_DEFAULT_INDEX=registry.endpoint,
            ),
            capture_output=True,
            text=True,
        )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "fyrr 1.2.3 (full build)"


def test_registry_retry_uses_the_verified_release_files(tmp_path):
    wheels = [cli_wheel(platform) for platform in WHEELS]
    packages = platform_bundle(
        tmp_path / "packages", "linux-x86_64", "release bytes", packages=PACKAGES.union(wheels)
    )
    for project in ("connectors", "clients/python", "clients/typescript"):
        directory = tmp_path / project
        directory.mkdir(parents=True)
        (directory / "pyproject.toml").write_text('version = "0.0.0"\n')
        (directory / "package.json").write_text('{"version":"0.0.0"}')
    step = STEP.split("      - name: Publish the verified package\n")[1]
    publish = textwrap.dedent(step.split("        run: |\n")[1])
    boundaries = r"""
set -euo pipefail
curl() { printf '%s' "$STATUS"; }
npm() { echo "npm $*"; }
uv() { echo "uv $*"; [[ "$STATUS" != 500 ]]; }
"""

    def run(project, status=404):
        return subprocess.run(
            ["bash", "-c", boundaries + publish],
            cwd=tmp_path,
            env=dict(os.environ, PACKAGE=project, STATUS=str(status), TAG="v1.2.3"),
            capture_output=True,
            text=True,
        )

    publish_cmd = "uv publish --trusted-publishing always --check-url https://pypi.org/simple "
    client = run("clients/python")
    assert client.returncode == 0, client.stderr
    assert (
        client.stdout.strip()
        == publish_cmd + "fyrr_client-0.0.0.tar.gz fyrr_client-0.0.0-py3-none-any.whl"
    )

    sdk = publish_cmd + "fyrr_connectors-0.0.0.tar.gz fyrr_connectors-0.0.0-py3-none-any.whl"
    result = run("connectors")
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [sdk, publish_cmd + " ".join(wheels)]
    failed = run("connectors", 500)
    assert failed.returncode != 0 and failed.stdout.splitlines() == [sdk]
    (packages / wheels[-1]).write_text("changed after release")
    corrupt = run("connectors")
    assert corrupt.returncode != 0 and "Checksum mismatch" in corrupt.stderr
    assert "uv publish" not in corrupt.stdout

    project = "clients/typescript"
    tarball = packages / "fyrr-client-0.0.0.tgz"
    first = run(project)
    assert first.returncode == 0, first.stderr
    assert first.stdout.strip() == f"npm publish {tarball.name} --ignore-scripts --access public"

    digest = base64.b64encode(hashlib.sha512(tarball.read_bytes()).digest()).decode()
    metadata = packages / "metadata.json"
    metadata.write_text('{"dist":{"integrity":"sha512-' + digest + '"}}')
    retry = run(project, 200)
    assert retry.returncode == 0, retry.stderr
    assert "npm publish" not in retry.stdout
    metadata.write_text('{"dist":{"integrity":"sha512-other"}}')
    for status, error in ((200, "different bytes"), (503, "HTTP 503")):
        failed = run(project, status)
        assert failed.returncode != 0 and error in failed.stderr
        assert "npm publish" not in failed.stdout
    tarball.write_text("changed after release")
    corrupt = run(project)
    assert corrupt.returncode != 0 and "Checksum mismatch" in corrupt.stderr
    assert "npm publish" not in corrupt.stdout
