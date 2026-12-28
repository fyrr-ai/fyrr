"""Run inside the Onyx 6.0.1 API container. See docs/move-from-onyx.md."""

import json
import logging
import os
import re
import sys
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from ipaddress import ip_address
from pathlib import Path
from shutil import copyfileobj
from tempfile import NamedTemporaryFile, TemporaryDirectory
from urllib.parse import urlsplit

MAX_ROWS = 100_000
MAX_BYTES = 1 << 30
MAX_LINE = 16 << 20


class Refused(Exception):
    """Only fixed messages from this script may reach the console."""


class TableError(Exception):
    """The export cannot account for all table data."""


class Tables:
    def __init__(self, directory):
        self.directory = directory
        self.pending = {}
        self.failed = False

    def stage(self, content, content_type):
        # Onyx may catch a callback error and skip the file. Remember it here.
        try:
            with NamedTemporaryFile(dir=self.directory, delete=False) as file:
                copyfileobj(content, file)
            path = Path(file.name)
            self.pending[path.name] = path
            return path.name
        except Exception as exc:
            self.failed = True
            raise TableError from exc

    def read(self, key):
        try:
            path = self.pending.pop(key)
            if path.stat().st_size > MAX_LINE:
                raise TableError
            text = path.read_bytes().decode()
            path.unlink()
            if not text.strip():
                raise TableError
            return text
        except (KeyError, OSError, UnicodeError) as exc:
            raise TableError from exc


@contextmanager
def check_reads(counts):
    # Onyx 6.0.1 uses this shared logger even in connector worker threads.
    # Some reads only log a failure and continue. Never forward or format a record.
    logger = logging.getLogger("onyx.utils.logger")
    failed = False

    def skipped_read(record):
        # Drupal Wiki and Confluence also use these warnings for empty or unsupported files.
        if record.msg in (
            "Error processing attachment %s: %s",
            "Attachment %s encountered error: %s",
        ):
            match record.args:
                case (_, str() as reason):
                    return reason.startswith("Failed to ")
                case _:
                    return True
        # Inspect only the template. Some connectors report a skip outside an except block.
        if record.msg in (
            "Jira bulk fetch returned %s of %s requested issues; skipped ids: %s",
            "Zoom transcript for session %s occurrence %s has no download URL; skipping",
        ):
            return True
        message = record.msg.casefold() if isinstance(record.msg, str) else ""
        return "skipping" in message and any(
            term in message
            for term in (
                "failed",
                "invalid",
                "unreadable",
                "without id",
                "not found",
                "instead got",
            )
        )

    def inspect_read(record):
        nonlocal failed
        # Optional bucket discovery and parser fallbacks can still succeed.
        if record.funcName == "_detect_bucket_region" or record.msg in (
            "PDFium text extraction failed (%s); falling back to pypdf",
            "Failed to process with Unstructured: %s. Falling back to normal processing.",
        ):
            return False
        if record.levelno >= logging.ERROR or (
            record.levelno >= logging.WARNING
            and (sys.exception() is not None or record.exc_info or skipped_read(record))
        ):
            failed = True
        return False

    previous = logger.level
    handler = logging.NullHandler()
    logger.addHandler(handler)
    logger.addFilter(inspect_read)
    logger.setLevel(logging.WARNING)
    try:
        yield
    finally:
        logger.setLevel(previous)
        logger.removeFilter(inspect_read)
        logger.removeHandler(handler)
        if failed:
            # A single failed read can produce several records.
            counts.failed = max(1, counts.failed)
    if failed:
        raise Refused("Onyx reported a read or extraction failure. No snapshot published.")


def documents(pair_id, access, stage):
    from onyx.configs.constants import DocumentSource
    from onyx.connectors.connector_runner import ConnectorRunner
    from onyx.connectors.factory import instantiate_connector
    from onyx.connectors.models import InputType
    from onyx.db.connector_credential_pair import get_connector_credential_pair_from_id
    from onyx.db.engine.sql_engine import SqlEngine, get_session_with_current_tenant
    from onyx.db.enums import AccessType, ProcessingMode
    from onyx.file_processing import image_utils

    expected = {"public": AccessType.PUBLIC, "private": AccessType.PRIVATE}[access]

    def checked_pair(session):
        pair = get_connector_credential_pair_from_id(session, pair_id)
        if pair is None or pair.access_type is not expected or pair.auto_sync_options is not None:
            raise Refused("Check pair ID and access. Cannot export inherited or personal rights.")
        if not pair.status.is_active() or pair.processing_mode is not ProcessingMode.REGULAR:
            raise Refused("Choose an active connector with regular indexing.")
        return pair

    # Some connectors call the image helper even with image analysis disabled.
    # Keep the section for counting, without storing its bytes in Onyx.
    class DiscardImages:
        def save_file(self, *, file_id, **_):
            return file_id

    image_utils.get_default_file_store = DiscardImages
    SqlEngine.init_engine(pool_size=2, max_overflow=5)
    with get_session_with_current_tenant() as session:
        pair = checked_pair(session)
        source = pair.connector
        if source.source == DocumentSource.INGESTION_API or source.input_type not in (
            InputType.LOAD_STATE,
            InputType.POLL,
        ):
            raise Refused("Choose a connector that can read a complete snapshot.")
        start = source.indexing_start or datetime.fromtimestamp(0, UTC)
        connector = instantiate_connector(
            db_session=session,
            source=source.source,
            input_type=source.input_type,
            connector_specific_config=source.connector_specific_config,
            credential=pair.credential,
            cc_pair_id=pair_id,
            raw_file_callback=stage,
        )
        connector.set_allow_images(False)
        # File can skip a failed extraction before it calls stage.
        files = set()
        if source.source == DocumentSource.FILE:
            files.update(connector.file_locations)
            # Metadata supplies stable IDs. Require it on the actual read.
            read_metadata = connector._load_zip_metadata
            connector._load_zip_metadata = lambda *, strict: read_metadata(strict=True)
        runner = ConnectorRunner(
            connector=connector,
            batch_size=100,
            include_permissions=False,
            time_range=(start.replace(tzinfo=UTC), datetime.now(UTC)),
        )
        checkpoint = connector.build_dummy_checkpoint()
        while checkpoint.has_more:
            current, checkpoint = checkpoint, None
            for batch, _, failure, next_checkpoint in runner.run(current):
                if failure is not None:
                    yield None
                for document in batch or ():
                    files.discard(document.file_id)
                    if source.source == DocumentSource.BRAINTRUST:
                        kind = document.metadata.get("object_type")
                        if kind == "dataset" and not any(
                            section.type == "tabular" for section in document.sections
                        ):
                            raise TableError
                        # Onyx 6.0.1 marks a table at its row limit in the summary.
                        if kind in {"dataset", "experiment"} and any(
                            "Table truncated to the " in (section.text or "")
                            for section in document.sections
                        ):
                            raise TableError
                    yield document
                if next_checkpoint is not None:
                    checkpoint = next_checkpoint
            if checkpoint is None:
                raise Refused("Onyx did not finish the scan.")

        if files:
            raise TableError

    # A long run may outlast the access setting it started with.
    with get_session_with_current_tenant() as session:
        checked_pair(session)


def usable_link(link):
    if (
        not link
        or len(link.encode()) > 4096
        or re.search(r"[\s\x00-\x1f\x7f-\x9f\\]|%(?![0-9a-fA-F]{2})", link)
    ):
        return False
    try:
        url = urlsplit(link)
        if url.scheme not in ("http", "https") or url.username is not None or not url.hostname:
            return False
        _ = url.port
        host = url.hostname.removesuffix(".")
        if url.netloc.startswith("[") or re.fullmatch(r"[0-9]+|0x[0-9a-f]*", host.split(".")[-1]):
            return "%" not in host and bool(ip_address(host))
        return len(host) <= 253 and all(
            re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
            and not label.startswith("xn--")
            and label[2:4] != "--"
            for label in host.split(".")
        )
    except ValueError:
        return False


@dataclass
class Counts:
    written: int = 0
    pictures: int = 0
    empty: int = 0
    failed: int = 0
    parts: int = 0


def encode(document, counts, tables):
    if document.external_access is not None or document.from_ingestion_api:
        raise Refused("Unexpected document permissions or API document.")
    texts = []
    row = {"id": document.id, "title": document.title or document.semantic_identifier}
    for section in document.sections:
        if section.type == "image":
            counts.pictures += 1
            continue
        if section.type == "tabular":
            text = tables.read(section.csv_file_id)
        else:
            text = section.materialize_text()
            if text == "<content-skipped>":
                raise TableError
        if text.strip():
            texts.append(text)
        if "url" not in row and usable_link(section.link):
            row["url"] = section.link
    # Some connectors also stage the original file alongside its CSV sections.
    if any(section.type == "tabular" for section in document.sections):
        original = tables.pending.pop(document.file_id, None)
        if original:
            original.unlink()
    if not texts:
        counts.empty += 1
        return None
    row["text"] = "\n\n".join(texts)
    if document.doc_updated_at is not None:
        updated = document.doc_updated_at
        if updated.utcoffset() is None:
            raise ValueError
        row["updated_at"] = updated.astimezone(UTC).isoformat()
    key = document.id
    if (
        not key
        or key.strip() != key
        or len(key.encode()) > 512
        or re.search(r"[\x00-\x1f\x7f-\x9f]", key)
        or "\0" in row["text"] + row["title"]
    ):
        raise ValueError
    line = json.dumps(row, ensure_ascii=False).encode() + b"\n"
    if len(line) > MAX_LINE:
        raise ValueError
    return line


def snapshot(destination, prefix, load, counts):
    if destination.exists():
        raise Refused("Choose a new output directory.")
    seen = set()
    with TemporaryDirectory(prefix=".onyx-", dir=destination.parent) as temp:
        with TemporaryDirectory(dir=temp) as staging, check_reads(counts), ExitStack() as files:
            tables = Tables(staging)
            rows = 0
            output = None
            for document in load(tables.stage):
                if tables.failed:
                    raise TableError
                if document is None:
                    counts.failed += 1
                    continue
                try:
                    line = encode(document, counts, tables)
                    if document.id in seen:
                        raise ValueError
                    seen.add(document.id)
                    if line is None:
                        continue
                except ValueError:
                    counts.failed += 1
                    continue
                if output is None or rows == MAX_ROWS or output.tell() + len(line) > MAX_BYTES:
                    files.close()
                    counts.parts += 1
                    path = Path(temp) / f"{prefix}-{counts.parts}.partial"
                    output = files.enter_context(path.open("xb"))
                    rows = 0
                output.write(line)
                rows += 1
                counts.written += 1
            if tables.failed or tables.pending:
                raise TableError
        if counts.failed or not counts.written:
            raise Refused("Failed items or no text. No snapshot published.")
        for part in range(1, counts.parts + 1):
            path = Path(temp) / f"{prefix}-{part}.partial"
            path.rename(path.with_suffix(".jsonl"))
        Path(temp).rename(destination)


def main(args, report):
    if (
        len(args) != 3
        or not re.fullmatch("[1-9][0-9]{0,9}", args[0])
        or args[1] not in {"public", "private"}
    ):
        print("Usage: python - PAIR_ID public|private NEW_DIRECTORY", file=report)
        return 2
    number, access, directory = args
    prefix = f"{access}-{number}"
    counts = Counts()
    status = "complete"
    if access == "private":
        print("Private connector: give these files their own group of readers.", file=report)
    try:
        snapshot(
            Path(directory), prefix, lambda stage: documents(int(number), access, stage), counts
        )
    except TableError:
        counts.failed = max(1, counts.failed)
        status = "Incomplete file or table data. No snapshot published."
    except Refused as exc:
        status = str(exc)
    except (ImportError, AttributeError, TypeError):
        status = "Check the connector and its Onyx interfaces. Tested with Onyx 6.0.1."
    except Exception:
        status = "Connector or file operation failed. No snapshot published."
    print(
        f"{prefix} written={counts.written} pictures={counts.pictures} empty={counts.empty} "
        f"failed={counts.failed} parts={counts.parts} {status}",
        file=report,
    )
    return int(status != "complete")


if __name__ == "__main__":
    # Onyx imports, libraries and worker threads can log to either file descriptor.
    with os.fdopen(os.dup(1), "w") as report, open(os.devnull, "w") as quiet:
        os.dup2(quiet.fileno(), 1)
        os.dup2(quiet.fileno(), 2)
        os.umask(0o077)
        sys.exit(main(sys.argv[1:], report))
