"""Local text acquisition; durable revisions are supplied by the Rust worker."""

import errno
import hashlib
import os
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

from .arrow import Delete, Metadata, Section, Upsert, document_changes
from .config import ConfigModel, NoConfig, setting
from .connector import Connector, ContentBatch, ListingBatch


class LocalFilesScope(ConfigModel):
    paths: list[str] = setting(description="Text roots", min_items=1)
    include: list[str] = setting(description="Relative patterns", default_factory=lambda: ["**/*"])


def _walk(base: Path) -> Iterator[Path]:
    """The regular files beneath `base`, in name order, a directory's own files
    before its subdirectories. Links are not followed, not even a directory
    replaced by one before the walk descends into it. A directory or entry
    that vanishes, or stops being a directory, is skipped. Any other entry
    that cannot be listed or classified fails the walk with
    `source_unavailable`: a file the walk misses would be deleted."""
    stack = [base]
    while stack:
        directory = stack.pop()
        try:
            flags = os.O_RDONLY | os.O_DIRECTORY
            handle = os.open(directory, flags if directory is base else flags | os.O_NOFOLLOW)
        except OSError as error:
            gone = isinstance(error, FileNotFoundError | NotADirectoryError)
            if directory is not base and (gone or error.errno == errno.ELOOP):
                continue
            raise ValueError("source_unavailable") from error
        files, children = [], []
        try:
            with os.scandir(handle) as entries:
                for entry in sorted(entries, key=lambda entry: entry.name):
                    try:
                        if entry.is_symlink():
                            continue
                        if entry.is_dir(follow_symlinks=False):
                            children.append(directory / entry.name)
                        elif entry.is_file(follow_symlinks=False):
                            files.append(directory / entry.name)
                    except FileNotFoundError:
                        continue
        except OSError as error:
            raise ValueError("source_unavailable") from error
        finally:
            os.close(handle)
        yield from files
        stack.extend(reversed(children))


class LocalFiles(Connector[NoConfig, LocalFilesScope]):
    Settings = NoConfig
    Scope = LocalFilesScope

    def _files(self) -> Iterator[tuple[str, Path]]:
        scope = self.context.scope
        assert isinstance(scope, LocalFilesScope)
        for index, directory in enumerate(scope.paths):
            base = Path(directory)
            if not base.is_dir():
                raise ValueError("source_unavailable")

            for path in _walk(base):
                relative = path.relative_to(base)
                if not any(
                    relative.match(p) or relative.match(p.removeprefix("**/"))
                    for p in scope.include
                ):
                    continue
                root = str(relative) if len(scope.paths) == 1 else f"{index}/{relative}"
                yield root, path

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        changes: list[Upsert | Delete] = []
        width = min(256, self.context.limits.max_rows)
        batch_number = size = 0

        def batch() -> ContentBatch:
            nonlocal batch_number, size
            batch_number += 1
            size = 0
            fingerprint = hashlib.sha256()
            fingerprint.update((cursor or "").encode())
            fingerprint.update(str(batch_number).encode())
            for change in changes:
                fingerprint.update(change.root_id.encode())
                fingerprint.update((change.source_revision or "delete").encode())
            result = ContentBatch(changes=document_changes(changes), cursor=fingerprint.hexdigest())
            changes.clear()
            return result

        def hand(change: Upsert | Delete) -> Iterator[ContentBatch]:
            nonlocal size
            weight = document_changes([change]).get_total_buffer_size()
            if weight > self.context.limits.max_bytes and isinstance(change, Upsert):
                # Its own row is over a batch: quarantined, as a file over the text limit is.
                change = replace(change, sections=[Section(text="\0")])
                weight = document_changes([change]).get_total_buffer_size()
            if changes and size + weight > self.context.limits.max_bytes:
                yield batch()
            changes.append(change)
            size += weight
            if len(changes) >= width:
                yield batch()

        # The IDs this walk found. Every other ID the revision view holds is
        # deleted, whatever form the roots gave it when it was written.
        found: set[str] = set()
        page: list[tuple[str, Path]] = []
        files = iter(self._files())
        while True:
            page.clear()
            for _ in range(width):
                item = next(files, None)
                if item is None:
                    break
                page.append(item)
            if not page:
                break
            known = (
                self.context.lookup_revisions([root for root, _ in page])
                if self.context.lookup_revisions
                else {}
            )
            for root, path in page:
                source_uri = path.absolute().as_uri()
                fingerprint = hashlib.sha256()
                # The URI is part of the revision: a root that moves to
                # another path under the same ID is republished.
                for token in [*sorted(self.context.readers), source_uri]:
                    encoded = token.encode("utf-8")
                    fingerprint.update(len(encoded).to_bytes(8, "big"))
                    fingerprint.update(encoded)
                data = bytearray()
                oversized = False
                try:
                    stream = path.open("rb")
                except FileNotFoundError:
                    # Gone since the walk listed it: deleted below like any other.
                    continue
                with stream:
                    while piece := stream.read(65536):
                        fingerprint.update(piece)
                        if len(data) + len(piece) <= self.context.limits.document_max_bytes:
                            data.extend(piece)
                        else:
                            oversized = True
                found.add(root)
                revision = fingerprint.hexdigest()
                if known.get(root) == revision:
                    continue
                try:
                    # Normalize extracted text, never the bytes used for source revisions.
                    # Keep tabs and line boundaries; replace other C0 controls
                    # with spaces so words on either side do not concatenate.
                    text = (
                        "\0"
                        if oversized
                        else data.decode("utf-8").translate(
                            {code: " " for code in range(32) if code not in (9, 10, 13)}
                        )
                    )
                except UnicodeDecodeError:
                    text = "\0"
                yield from hand(
                    Upsert(
                        root_id=root,
                        source_revision=revision,
                        metadata=Metadata(source_uri=source_uri, source_type="local-files"),
                        sections=[Section(text=text)],
                        readers=self.context.readers,
                    )
                )
        if self.context.next_revisions:
            while revisions := self.context.next_revisions():
                missing = [root for root, _ in revisions if root not in found]
                if not missing:
                    continue
                if self.context.lookup_revisions is None:
                    raise ValueError("local_files_revision_view_unavailable")
                for start in range(0, len(missing), width):
                    # A delete still pending in the view has no revision.
                    roots = missing[start : start + width]
                    live = self.context.lookup_revisions(roots)
                    for root in roots:
                        if live.get(root) is not None:
                            yield from hand(Delete(root_id=root))
        if changes:
            yield batch()

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        yield from self.listing_batches(cursor, (root for root, _ in self._files()), lambda: True)
