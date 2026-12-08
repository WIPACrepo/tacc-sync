#!/usr/bin/env python3

import hashlib
import json
import logging
import os
import socket
import sys
import time
import zipfile
from pathlib import Path


DATA_ROOT = Path(
    "/global/cfs/cdirs/icecubed/tacc-sync/data/exp/IceCube/2023"
)

METADATA_DIR = Path(
    "/global/homes/i/icecubed/tacc-sync/pfraw-2023-metadata"
)

LOGICAL_PREFIX = "/data/exp/IceCube/2023/unbiased/PFRaw/"

BUFFER_SIZE = 8 * 1024 * 1024


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
LOG = logging.getLogger(__name__)


class VerificationError(Exception):
    pass


def format_duration(seconds):
    seconds = int(seconds)

    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)

    return "{:02d}:{:02d}:{:02d}".format(
        hours,
        minutes,
        seconds,
    )


def format_size(size):
    gib = float(size) / (1024 ** 3)

    if gib >= 1.0:
        return "{:.2f} GiB".format(gib)

    mib = float(size) / (1024 ** 2)

    return "{:.2f} MiB".format(mib)


def validate_sha512(value, context):
    if not isinstance(value, str):
        raise VerificationError(
            "{}: SHA-512 checksum is not a string".format(context)
        )

    value = value.lower()

    if len(value) != 128:
        raise VerificationError(
            "{}: invalid SHA-512 length: {}".format(
                context,
                len(value),
            )
        )

    try:
        int(value, 16)
    except ValueError:
        raise VerificationError(
            "{}: SHA-512 contains non-hexadecimal characters".format(
                context
            )
        )

    return value


def load_metadata(metadata_path):
    """
    Load and validate a 2023 PFRaw *.metadata.ndjson file.

    Format:

        line 1:
            bundle summary/header

        line 2+:
            one record per payload file

    Returns:

        bundle_uuid
        mmdd
        expected_files

    where expected_files is:

        {
            "filename.tar.gz": {
                "sha512": "...",
                "size": 12345,
            },
            ...
        }
    """
    records = []

    with metadata_path.open("r") as f:
        for line_number, line in enumerate(f, 1):
            line = line.strip()

            if not line:
                continue

            try:
                record = json.loads(line)
            except ValueError as exc:
                raise VerificationError(
                    "{}:{}: invalid JSON: {}".format(
                        metadata_path.name,
                        line_number,
                        exc,
                    )
                )

            records.append((line_number, record))

    if not records:
        raise VerificationError(
            "{}: metadata file is empty".format(metadata_path.name)
        )

    #
    # First record: bundle header
    #

    header_line, header = records[0]

    if header.get("component") != "bundler":
        raise VerificationError(
            "{}:{}: expected bundler header".format(
                metadata_path.name,
                header_line,
            )
        )

    bundle_uuid = header.get("uuid")

    if not isinstance(bundle_uuid, str) or not bundle_uuid:
        raise VerificationError(
            "{}:{}: header has no valid uuid".format(
                metadata_path.name,
                header_line,
            )
        )

    file_count = header.get("file_count")

    if not isinstance(file_count, int):
        raise VerificationError(
            "{}:{}: header has no valid file_count".format(
                metadata_path.name,
                header_line,
            )
        )

    file_records = records[1:]

    if len(file_records) != file_count:
        raise VerificationError(
            "{}: header says file_count={}, but metadata contains "
            "{} file records".format(
                metadata_path.name,
                file_count,
                len(file_records),
            )
        )

    #
    # Remaining records: payload files
    #

    expected_files = {}
    mmdds = set()

    for line_number, record in file_records:
        context = "{}:{}".format(
            metadata_path.name,
            line_number,
        )

        logical_name = record.get("logical_name")

        if not isinstance(logical_name, str):
            raise VerificationError(
                "{}: missing or invalid logical_name".format(context)
            )

        if not logical_name.startswith(LOGICAL_PREFIX):
            raise VerificationError(
                "{}: unexpected logical_name: {}".format(
                    context,
                    logical_name,
                )
            )

        relative_name = logical_name[len(LOGICAL_PREFIX):]
        parts = relative_name.split("/")

        if len(parts) != 2:
            raise VerificationError(
                "{}: expected logical_name of the form "
                ".../PFRaw/MMDD/filename, got: {}".format(
                    context,
                    logical_name,
                )
            )

        mmdd = parts[0]
        filename = parts[1]

        if (
            len(mmdd) != 4
            or not mmdd.isdigit()
        ):
            raise VerificationError(
                "{}: invalid MMDD directory: {}".format(
                    context,
                    mmdd,
                )
            )

        month = int(mmdd[:2])
        day = int(mmdd[2:])

        if month < 1 or month > 12:
            raise VerificationError(
                "{}: invalid month in MMDD: {}".format(
                    context,
                    mmdd,
                )
            )

        if day < 1 or day > 31:
            raise VerificationError(
                "{}: invalid day in MMDD: {}".format(
                    context,
                    mmdd,
                )
            )

        mmdds.add(mmdd)

        checksum = record.get("checksum")

        if not isinstance(checksum, dict):
            raise VerificationError(
                "{}: missing or invalid checksum object".format(
                    context
                )
            )

        expected_sha512 = validate_sha512(
            checksum.get("sha512"),
            context,
        )

        file_size = record.get("file_size")

        if (
            not isinstance(file_size, int)
            or file_size < 0
        ):
            raise VerificationError(
                "{}: missing or invalid file_size".format(context)
            )

        if not filename:
            raise VerificationError(
                "{}: empty filename".format(context)
            )

        if filename in expected_files:
            raise VerificationError(
                "{}: duplicate filename in metadata: {}".format(
                    context,
                    filename,
                )
            )

        expected_files[filename] = {
            "sha512": expected_sha512,
            "size": file_size,
        }

    #
    # A bundle should belong to exactly one MMDD directory.
    #

    if len(mmdds) != 1:
        raise VerificationError(
            "{}: bundle contains files from multiple MMDD "
            "directories: {}".format(
                metadata_path.name,
                sorted(mmdds),
            )
        )

    mmdd = next(iter(mmdds))

    return bundle_uuid, mmdd, expected_files


def hash_zip_member(zf, info):
    digest = hashlib.sha512()

    start = time.time()

    with zf.open(info, "r") as f:
        while True:
            chunk = f.read(BUFFER_SIZE)

            if not chunk:
                break

            digest.update(chunk)

    elapsed = time.time() - start

    return digest.hexdigest(), elapsed


def write_result_atomic(path, lines):
    """
    Write a terminal result atomically.

    If the verifier is killed while hashing or writing, no final
    .sha512sum/.error file will be left behind.
    """
    hostname = socket.gethostname().split(".")[0]

    tmp_path = Path(
        "{}.tmp.{}.{}".format(
            path,
            hostname,
            os.getpid(),
        )
    )

    try:
        with tmp_path.open("w") as f:
            for line in lines:
                f.write(line)
                f.write("\n")

            f.flush()
            os.fsync(f.fileno())

        os.rename(str(tmp_path), str(path))

    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def get_result_paths(metadata_path):
    """
    foo.metadata.ndjson becomes:

        foo.metadata.sha512sum
        foo.metadata.sha512sum.error
    """
    suffix = ".ndjson"

    if not metadata_path.name.endswith(suffix):
        raise VerificationError(
            "unexpected metadata filename: {}".format(
                metadata_path.name
            )
        )

    base = str(metadata_path)[:-len(suffix)]

    success_path = Path(
        "{}.sha512sum".format(base)
    )

    error_path = Path(
        "{}.sha512sum.error".format(base)
    )

    return success_path, error_path


def verify_bundle(
    metadata_path,
    zip_path,
    expected_files,
):
    success_path, error_path = get_result_paths(
        metadata_path
    )

    #
    # Terminal result already exists: this bundle is complete.
    #

    if success_path.exists():
        LOG.info(
            "%s: already verified",
            metadata_path.name,
        )
        return

    if error_path.exists():
        LOG.info(
            "%s: already has verification error",
            metadata_path.name,
        )
        return

    if not zip_path.is_file():
        message = "ERROR: ZIP file not found: {}".format(
            zip_path
        )

        write_result_atomic(
            error_path,
            [message],
        )

        LOG.error(
            "%s: ZIP file not found: %s",
            metadata_path.name,
            zip_path,
        )

        return

    LOG.info(
        "%s: verifying %s",
        metadata_path.name,
        zip_path,
    )

    errors = []
    successful_results = []

    try:
        with zipfile.ZipFile(str(zip_path), "r") as zf:
            members = {}

            for info in zf.infolist():
                if info.is_dir():
                    continue

                filename = Path(info.filename).name

                #
                # Ignore the metadata file contained in the ZIP.
                #
                if filename.endswith(".metadata.ndjson"):
                    continue

                if filename in members:
                    errors.append(
                        "ERROR: duplicate ZIP member basename: "
                        "{}".format(filename)
                    )
                    continue

                members[filename] = info

            expected_names = set(expected_files.keys())
            actual_names = set(members.keys())

            missing = sorted(
                expected_names - actual_names
            )

            unexpected = sorted(
                actual_names - expected_names
            )

            for filename in missing:
                errors.append(
                    "ERROR: missing ZIP member: {}".format(
                        filename
                    )
                )

            for filename in unexpected:
                errors.append(
                    "ERROR: unexpected ZIP member: {}".format(
                        filename
                    )
                )

            files_to_hash = sorted(
                expected_names & actual_names
            )

            total_files = len(files_to_hash)

            for index, filename in enumerate(
                files_to_hash,
                1,
            ):
                info = members[filename]
                expected = expected_files[filename]

                LOG.info(
                    "%s: hashing file %d/%d: %s (%s)",
                    metadata_path.name,
                    index,
                    total_files,
                    filename,
                    format_size(info.file_size),
                )

                #
                # The ZIP central directory gives us the
                # uncompressed file size, so check it before
                # spending time hashing.
                #
                if info.file_size != expected["size"]:
                    errors.append(
                        "ERROR: size mismatch for {}: "
                        "expected {}, ZIP contains {}".format(
                            filename,
                            expected["size"],
                            info.file_size,
                        )
                    )

                actual_sha512, elapsed = hash_zip_member(
                    zf,
                    info,
                )

                if elapsed > 0:
                    mib_per_second = (
                        float(info.file_size)
                        / (1024 ** 2)
                        / elapsed
                    )
                else:
                    mib_per_second = 0.0

                LOG.info(
                    "%s: hashed %s in %s (%.2f MiB/s)",
                    metadata_path.name,
                    filename,
                    format_duration(elapsed),
                    mib_per_second,
                )

                expected_sha512 = expected["sha512"]

                if actual_sha512 == expected_sha512:
                    successful_results.append(
                        "{}  {}".format(
                            actual_sha512,
                            filename,
                        )
                    )
                else:
                    errors.append(
                        "ERROR: checksum mismatch: {}".format(
                            filename
                        )
                    )
                    errors.append(
                        "EXPECTED: {}  {}".format(
                            expected_sha512,
                            filename,
                        )
                    )
                    errors.append(
                        "ACTUAL:   {}  {}".format(
                            actual_sha512,
                            filename,
                        )
                    )

    except (
        zipfile.BadZipFile,
        zipfile.LargeZipFile,
        OSError,
        RuntimeError,
    ) as exc:
        errors.append(
            "ERROR: unable to read ZIP {}: {}".format(
                zip_path,
                exc,
            )
        )

    if errors:
        output = []

        output.extend(successful_results)
        output.extend(errors)

        write_result_atomic(
            error_path,
            output,
        )

        LOG.error(
            "%s: FAILED (%d errors)",
            metadata_path.name,
            len(errors),
        )

    else:
        write_result_atomic(
            success_path,
            successful_results,
        )

        LOG.info(
            "%s: OK (%d files)",
            metadata_path.name,
            len(successful_results),
        )


def main():
    if len(sys.argv) != 2:
        print(
            "Usage: {} MONTH".format(
                Path(sys.argv[0]).name
            ),
            file=sys.stderr,
        )
        print(
            "MONTH must be 01 through 12",
            file=sys.stderr,
        )
        return 2

    remit = sys.argv[1]

    if (
        len(remit) != 2
        or not remit.isdigit()
        or int(remit) < 1
        or int(remit) > 12
    ):
        LOG.error(
            "MONTH must be 01 through 12, got %r",
            remit,
        )
        return 2

    if not METADATA_DIR.is_dir():
        LOG.error(
            "Metadata directory does not exist: %s",
            METADATA_DIR,
        )
        return 1

    LOG.info(
        "Starting PFRaw 2023 verification"
    )
    LOG.info(
        "Month remit: %s",
        remit,
    )
    LOG.info(
        "Metadata directory: %s",
        METADATA_DIR,
    )

    matched = 0
    completed = 0
    metadata_errors = 0

    metadata_paths = sorted(
        METADATA_DIR.glob("*.metadata.ndjson")
    )

    LOG.info(
        "Found %d metadata files",
        len(metadata_paths),
    )

    for metadata_path in metadata_paths:
        try:
            bundle_uuid, mmdd, expected_files = (
                load_metadata(metadata_path)
            )

            #
            # This is the remit check.
            #
            # 01 handles 0101..0131
            # 02 handles 0201..0229
            # etc.
            #
            if mmdd[:2] != remit:
                continue

            matched += 1

            zip_path = (
                DATA_ROOT
                / "unbiased"
                / "PFRaw"
                / mmdd
                / "{}.zip".format(bundle_uuid)
            )

            LOG.info(
                "%s: bundle=%s date=%s files=%d",
                metadata_path.name,
                bundle_uuid,
                mmdd,
                len(expected_files),
            )

            verify_bundle(
                metadata_path,
                zip_path,
                expected_files,
            )

            completed += 1

        except VerificationError as exc:
            #
            # We don't necessarily know the remit if the metadata
            # itself is malformed. Do not create a permanent
            # .error result for another month's process.
            #
            LOG.error(
                "%s: metadata error: %s",
                metadata_path.name,
                exc,
            )

            metadata_errors += 1

    LOG.info(
        "Finished month %s: "
        "matched=%d completed=%d metadata-errors=%d",
        remit,
        matched,
        completed,
        metadata_errors,
    )

    return 1 if metadata_errors else 0


if __name__ == "__main__":
    sys.exit(main())

