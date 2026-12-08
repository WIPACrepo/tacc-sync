#!/usr/bin/env python3
"""Verify ARA ZIP contents against extracted bundle metadata.

Usage:

    python3 verify_ara_metadata_checksums.py 2018

The positional argument is the worker's "remit".  A worker assigned the
2018 remit will process only metadata describing files beneath:

    /data/exp/ARA/2018/

Metadata is read from:

    /global/homes/i/icecubed/tacc-sync/ara-metadata

Data ZIPs are beneath:

    /global/cfs/cdirs/icecubed/tacc-sync/data/exp/ARA

For an input metadata file such as:

    ff933670183d11ec9ffdc2133a475bc8.metadata.ndjson

successful verification produces:

    ff933670183d11ec9ffdc2133a475bc8.metadata.sha512sum

and a verification failure produces:

    ff933670183d11ec9ffdc2133a475bc8.metadata.sha512sum.error

While processing, output is written to:

    ff933670183d11ec9ffdc2133a475bc8.metadata.sha512sum.<hostname>.tmp

and renamed only after verification has completed.

The checksum output uses GNU sha512sum-compatible lines:

    <sha512>  <basename>

ZIP members are streamed directly through hashlib.sha512().  They are
never extracted to disk.

Compatible with Python 3.6.
"""

import hashlib
import json
import logging
import os
import socket
import sys
import time
import zipfile


METADATA_DIR = "/global/homes/i/icecubed/tacc-sync/ara-metadata"
DATA_ROOT = "/global/cfs/cdirs/icecubed/tacc-sync/data/exp/ARA"
LOG_DIR = "/global/homes/i/icecubed/tacc-sync/work/log"

HASH_CHUNK_SIZE = 16 * 1024 * 1024

METADATA_JSON_SUFFIX = ".metadata.json"
METADATA_NDJSON_SUFFIX = ".metadata.ndjson"

RESULT_SUFFIX = ".metadata.sha512sum"
ERROR_SUFFIX = ".metadata.sha512sum.error"

SHORT_HOSTNAME = socket.gethostname().split(".")[0]

LOG = logging.getLogger("verify_ara_metadata_checksums")


class VerificationError(Exception):
    """Raised when a bundle fails structural validation."""


class Statistics(object):
    """Statistics accumulated over one verifier run."""

    def __init__(self):
        self.metadata_examined = 0
        self.outside_remit = 0
        self.already_complete = 0
        self.bundles_verified = 0
        self.bundles_with_errors = 0
        self.files_hashed = 0
        self.bytes_hashed = 0


def human_bytes(value):
    """Return a human-readable binary byte count."""
    value = float(value)

    units = (
        "B",
        "KiB",
        "MiB",
        "GiB",
        "TiB",
        "PiB",
    )

    for unit in units:
        if value < 1024.0 or unit == units[-1]:
            if unit == "B":
                return "{} {}".format(int(value), unit)

            return "{:.2f} {}".format(value, unit)

        value /= 1024.0

    return "{:.2f} PiB".format(value)


def human_duration(seconds):
    """Return seconds as HH:MM:SS."""
    seconds = int(seconds)

    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)

    return "{:02d}:{:02d}:{:02d}".format(
        hours,
        minutes,
        seconds,
    )


def setup_logging(remit):
    """Configure stdout and logfile logging."""
    if not os.path.isdir(LOG_DIR):
        os.makedirs(LOG_DIR)

    timestamp = int(time.time())

    logfile = os.path.join(
        LOG_DIR,
        "verify-ara-metadata-checksums-{}-{}-{}.log".format(
            SHORT_HOSTNAME,
            remit,
            timestamp,
        ),
    )

    LOG.setLevel(logging.INFO)

    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s %(message)s"
    )

    # stream_handler = logging.StreamHandler(sys.stdout)
    # stream_handler.setFormatter(formatter)
    # LOG.addHandler(stream_handler)

    file_handler = logging.FileHandler(logfile)
    file_handler.setFormatter(formatter)
    LOG.addHandler(file_handler)

    return logfile


def validate_sha512(checksum):
    """Validate and normalize a SHA-512 checksum."""
    if not isinstance(checksum, str):
        raise VerificationError(
            "SHA-512 checksum is not a string"
        )

    checksum = checksum.lower()

    if len(checksum) != 128:
        raise VerificationError(
            "invalid SHA-512 length: {!r}".format(checksum)
        )

    try:
        int(checksum, 16)
    except ValueError:
        raise VerificationError(
            "SHA-512 contains non-hexadecimal characters: {!r}".format(
                checksum
            )
        )

    return checksum


def validate_filename(filename):
    """Ensure filename can safely appear in a sha512sum file."""
    if not filename:
        raise VerificationError("empty filename")

    if "\n" in filename or "\r" in filename:
        raise VerificationError(
            "filename contains newline characters: {!r}".format(
                filename
            )
        )

    if "\\" in filename:
        raise VerificationError(
            "filename contains backslash: {!r}".format(filename)
        )


def checksum_line(checksum, filename):
    """Return one GNU sha512sum-compatible line."""
    validate_filename(filename)

    return "{}  {}\n".format(
        checksum,
        filename,
    )


def bundle_id_from_metadata_filename(filename):
    """Return the bundle identifier represented by a metadata filename."""
    if filename.endswith(METADATA_NDJSON_SUFFIX):
        return filename[:-len(METADATA_NDJSON_SUFFIX)]

    if filename.endswith(METADATA_JSON_SUFFIX):
        return filename[:-len(METADATA_JSON_SUFFIX)]

    raise VerificationError(
        "not a recognized metadata filename: {}".format(filename)
    )


def is_metadata_filename(filename):
    """Return True for metadata inputs we should examine."""
    return (
        filename.endswith(METADATA_JSON_SUFFIX)
        or filename.endswith(METADATA_NDJSON_SUFFIX)
    )


def load_json_metadata(path):
    """Load version-2-style .metadata.json metadata."""
    try:
        with open(path, "r") as metadata_file:
            document = json.load(metadata_file)
    except (OSError, IOError, ValueError) as error:
        raise VerificationError(
            "could not read {}: {}".format(path, error)
        )

    if not isinstance(document, dict):
        raise VerificationError(
            "JSON root is not an object"
        )

    records = document.get("files")

    if not isinstance(records, list):
        raise VerificationError(
            "JSON metadata does not contain a 'files' list"
        )

    return records


def load_ndjson_metadata(path):
    """Load version-3-style .metadata.ndjson metadata."""
    documents = []

    try:
        with open(path, "r") as metadata_file:
            for line_number, line in enumerate(metadata_file, 1):
                line = line.strip()

                if not line:
                    continue

                try:
                    document = json.loads(line)
                except ValueError as error:
                    raise VerificationError(
                        "invalid JSON on line {}: {}".format(
                            line_number,
                            error,
                        )
                    )

                if not isinstance(document, dict):
                    raise VerificationError(
                        "line {} is not a JSON object".format(
                            line_number
                        )
                    )

                documents.append(document)

    except (OSError, IOError) as error:
        raise VerificationError(
            "could not read {}: {}".format(path, error)
        )

    if not documents:
        raise VerificationError(
            "NDJSON metadata file is empty"
        )

    header = documents[0]
    records = documents[1:]

    file_count = header.get("file_count")

    if not isinstance(file_count, int):
        raise VerificationError(
            "NDJSON header does not contain an integer file_count"
        )

    if file_count != len(records):
        raise VerificationError(
            "NDJSON header says file_count={}, but {} records exist"
            .format(
                file_count,
                len(records),
            )
        )

    return records


def load_metadata(path):
    """Load either supported metadata representation."""
    if path.endswith(METADATA_JSON_SUFFIX):
        return load_json_metadata(path)

    if path.endswith(METADATA_NDJSON_SUFFIX):
        return load_ndjson_metadata(path)

    raise VerificationError(
        "unsupported metadata filename: {}".format(path)
    )


def normalize_records(records):
    """Validate and normalize metadata file records.

    Returns an ordered list of dictionaries containing:

        logical_name
        filename
        checksum
        file_size
        year
        relative_directory
    """
    normalized = []
    filenames = set()

    expected_prefix = "/data/exp/ARA/"

    if not records:
        raise VerificationError(
            "metadata contains no file records"
        )

    for index, record in enumerate(records):
        if not isinstance(record, dict):
            raise VerificationError(
                "record {} is not an object".format(index)
            )

        logical_name = record.get("logical_name")

        if not isinstance(logical_name, str):
            raise VerificationError(
                "record {} has no valid logical_name".format(index)
            )

        if not logical_name.startswith(expected_prefix):
            raise VerificationError(
                "record {} logical_name is outside /data/exp/ARA: {}"
                .format(
                    index,
                    logical_name,
                )
            )

        relative_name = logical_name[len(expected_prefix):]

        parts = relative_name.split("/")

        if len(parts) < 2:
            raise VerificationError(
                "record {} has malformed logical_name: {}".format(
                    index,
                    logical_name,
                )
            )

        year = parts[0]
        filename = parts[-1]
        relative_directory = os.path.dirname(relative_name)

        validate_filename(filename)

        if filename in filenames:
            raise VerificationError(
                "duplicate metadata basename: {}".format(filename)
            )

        filenames.add(filename)

        checksum_object = record.get("checksum")

        if not isinstance(checksum_object, dict):
            raise VerificationError(
                "record {} has no checksum object".format(index)
            )

        checksum = validate_sha512(
            checksum_object.get("sha512")
        )

        file_size = record.get("file_size")

        if not isinstance(file_size, int) or file_size < 0:
            raise VerificationError(
                "record {} has invalid file_size".format(index)
            )

        normalized.append({
            "logical_name": logical_name,
            "filename": filename,
            "checksum": checksum,
            "file_size": file_size,
            "year": year,
            "relative_directory": relative_directory,
        })

    return normalized


def validate_bundle_structure(records):
    """Ensure all metadata records describe one coherent bundle.

    All records must belong to the same year and same directory.
    """
    years = set()
    directories = set()

    for record in records:
        years.add(record["year"])
        directories.add(record["relative_directory"])

    if len(years) != 1:
        raise VerificationError(
            "bundle contains files from multiple years: {}".format(
                ", ".join(sorted(years))
            )
        )

    if len(directories) != 1:
        raise VerificationError(
            "bundle contains files from multiple directories: {}".format(
                ", ".join(sorted(directories))
            )
        )

    return (
        next(iter(years)),
        next(iter(directories)),
    )


def inspect_metadata(path):
    """Load enough information to determine bundle remit and structure."""
    records = load_metadata(path)
    records = normalize_records(records)

    year, relative_directory = validate_bundle_structure(records)

    return records, year, relative_directory


def zip_path_for_bundle(bundle_id, relative_directory):
    """Construct the NERSC ZIP path for a bundle."""
    return os.path.join(
        DATA_ROOT,
        relative_directory,
        bundle_id + ".zip",
    )


def inspect_zip(archive):
    """Return the ZIP's metadata members and data members.

    Data members are returned as a dictionary keyed by basename.
    """
    metadata_members = []
    data_members = {}

    for member in archive.infolist():
        # Python 3.6's ZipInfo does not provide is_dir() on all
        # installations, so use the portable trailing-slash test.
        if member.filename.endswith("/"):
            continue

        basename = os.path.basename(member.filename)

        if (
            basename.endswith(METADATA_JSON_SUFFIX)
            or basename.endswith(METADATA_NDJSON_SUFFIX)
        ):
            metadata_members.append(member)
            continue

        validate_filename(basename)

        if basename in data_members:
            raise VerificationError(
                "ZIP contains duplicate data basename: {}".format(
                    basename
                )
            )

        data_members[basename] = member

    return metadata_members, data_members


def hash_member(archive, member, stats):
    """Stream a ZIP member through SHA-512."""
    digest = hashlib.sha512()
    bytes_read = 0

    try:
        with archive.open(member, "r") as source:
            while True:
                chunk = source.read(HASH_CHUNK_SIZE)

                if not chunk:
                    break

                digest.update(chunk)
                bytes_read += len(chunk)

    except Exception as error:
        raise VerificationError(
            "failed while reading ZIP member {}: {}".format(
                member.filename,
                error,
            )
        )

    stats.files_hashed += 1
    stats.bytes_hashed += bytes_read

    return digest.hexdigest(), bytes_read


def result_paths(bundle_id):
    """Return success, error, and temporary result paths."""
    success_path = os.path.join(
        METADATA_DIR,
        bundle_id + RESULT_SUFFIX,
    )

    error_path = os.path.join(
        METADATA_DIR,
        bundle_id + ERROR_SUFFIX,
    )

    temp_path = os.path.join(
        METADATA_DIR,
        "{}{}.{}.tmp".format(
            bundle_id,
            RESULT_SUFFIX,
            SHORT_HOSTNAME,
        ),
    )

    return success_path, error_path, temp_path


def bundle_is_complete(bundle_id):
    """Return True if the bundle already has a terminal result."""
    success_path, error_path, unused = result_paths(bundle_id)

    return (
        os.path.exists(success_path)
        or os.path.exists(error_path)
    )


def remove_stale_temp(bundle_id):
    """Remove this host's stale temporary output, if present."""
    unused_success, unused_error, temp_path = result_paths(bundle_id)

    if not os.path.exists(temp_path):
        return temp_path

    LOG.warning(
        "Removing stale temporary file: %s",
        temp_path,
    )

    try:
        os.unlink(temp_path)
    except OSError as error:
        raise VerificationError(
            "could not remove stale temporary file {}: {}".format(
                temp_path,
                error,
            )
        )

    return temp_path


def write_temp_result(temp_path, lines):
    """Write and fsync the temporary checksum result."""
    try:
        with open(temp_path, "w") as output:
            for line in lines:
                output.write(line)

            output.flush()
            os.fsync(output.fileno())

    except (OSError, IOError) as error:
        raise VerificationError(
            "could not write temporary result {}: {}".format(
                temp_path,
                error,
            )
        )


def publish_result(temp_path, final_path):
    """Atomically rename a completed temporary result."""
    try:
        os.rename(temp_path, final_path)
    except OSError as error:
        raise VerificationError(
            "could not rename {} to {}: {}".format(
                temp_path,
                final_path,
                error,
            )
        )


def write_error_result(bundle_id, lines):
    """Write and publish a .sha512sum.error result."""
    success_path, error_path, temp_path = result_paths(bundle_id)

    # A terminal result should never be replaced.
    if os.path.exists(success_path) or os.path.exists(error_path):
        return

    write_temp_result(temp_path, lines)
    publish_result(temp_path, error_path)


def verify_bundle(bundle_id, records, relative_directory, stats):
    """Verify one metadata bundle.

    Returns True for a fully valid bundle and False for a bundle for which
    a .sha512sum.error file was generated.
    """
    success_path, error_path, temp_path = result_paths(bundle_id)

    zip_path = zip_path_for_bundle(
        bundle_id,
        relative_directory,
    )

    total_expected_size = sum(
        record["file_size"] for record in records
    )

    LOG.info(
        "Processing %s (%d files, %s)",
        bundle_id,
        len(records),
        human_bytes(total_expected_size),
    )

    LOG.info(
        "ZIP: %s",
        zip_path,
    )

    result_lines = []
    had_error = False

    if not os.path.isfile(zip_path):
        LOG.error(
            "ZIP does not exist: %s",
            zip_path,
        )

        # Populate expected checksums so the error result is still useful.
        for record in records:
            result_lines.append(
                checksum_line(
                    record["checksum"],
                    record["filename"],
                )
            )

        write_error_result(bundle_id, result_lines)
        return False

    try:
        archive = zipfile.ZipFile(zip_path, "r")
    except (OSError, IOError, zipfile.BadZipFile) as error:
        LOG.error(
            "Cannot open ZIP %s: %s",
            zip_path,
            error,
        )

        for record in records:
            result_lines.append(
                checksum_line(
                    record["checksum"],
                    record["filename"],
                )
            )

        write_error_result(bundle_id, result_lines)
        return False

    try:
        try:
            metadata_members, data_members = inspect_zip(archive)
        except VerificationError as error:
            LOG.error(
                "ZIP structural error for %s: %s",
                bundle_id,
                error,
            )

            for record in records:
                result_lines.append(
                    checksum_line(
                        record["checksum"],
                        record["filename"],
                    )
                )

            write_error_result(bundle_id, result_lines)
            return False

        #
        # Strict structural validation
        #

        if len(metadata_members) != 1:
            LOG.error(
                "%s: ZIP contains %d metadata files; expected exactly 1",
                bundle_id,
                len(metadata_members),
            )
            had_error = True
        else:
            zip_metadata_basename = os.path.basename(
                metadata_members[0].filename
            )

            expected_json = bundle_id + METADATA_JSON_SUFFIX
            expected_ndjson = bundle_id + METADATA_NDJSON_SUFFIX

            if zip_metadata_basename not in (
                expected_json,
                expected_ndjson,
            ):
                LOG.error(
                    "%s: unexpected metadata member name: %s",
                    bundle_id,
                    zip_metadata_basename,
                )
                had_error = True

        expected_names = set(
            record["filename"] for record in records
        )

        actual_names = set(data_members.keys())

        missing_names = expected_names - actual_names
        unexpected_names = actual_names - expected_names

        for filename in sorted(missing_names):
            LOG.error(
                "%s: expected ZIP member is missing: %s",
                bundle_id,
                filename,
            )
            had_error = True

        for filename in sorted(unexpected_names):
            LOG.error(
                "%s: unexpected ZIP member: %s",
                bundle_id,
                filename,
            )
            had_error = True

        #
        # Hash every expected member.
        #

        bundle_bytes_hashed = 0
        bundle_files_hashed = 0
        bundle_start = time.time()

        for index, record in enumerate(records, 1):
            filename = record["filename"]
            expected_checksum = record["checksum"]
            expected_size = record["file_size"]

            if filename not in data_members:
                # The expected line makes sha512sum --check report the
                # missing file if this result is later used manually.
                result_lines.append(
                    checksum_line(
                        expected_checksum,
                        filename,
                    )
                )
                continue

            member = data_members[filename]

            if member.file_size != expected_size:
                LOG.error(
                    "%s: size mismatch for %s: metadata=%d, ZIP=%d",
                    bundle_id,
                    filename,
                    expected_size,
                    member.file_size,
                )
                had_error = True

            LOG.info(
                "%s: hashing file %d/%d: %s (%s)",
                bundle_id,
                index,
                len(records),
                filename,
                human_bytes(member.file_size),
            )

            file_start = time.time()

            try:
                actual_checksum, bytes_read = hash_member(
                    archive,
                    member,
                    stats,
                )
            except VerificationError as error:
                LOG.error(
                    "%s: %s",
                    bundle_id,
                    error,
                )

                had_error = True

                result_lines.append(
                    checksum_line(
                        expected_checksum,
                        filename,
                    )
                )

                continue

            file_elapsed = time.time() - file_start

            bundle_bytes_hashed += bytes_read
            bundle_files_hashed += 1

            if file_elapsed > 0:
                file_rate = bytes_read / file_elapsed
            else:
                file_rate = 0

            LOG.info(
                "%s: hashed %s in %s (%s/s)",
                bundle_id,
                filename,
                human_duration(file_elapsed),
                human_bytes(file_rate),
            )

            if actual_checksum == expected_checksum:
                result_lines.append(
                    checksum_line(
                        expected_checksum,
                        filename,
                    )
                )

            else:
                LOG.error(
                    "%s: CHECKSUM MISMATCH: %s",
                    bundle_id,
                    filename,
                )
                LOG.error(
                    "%s: expected: %s",
                    bundle_id,
                    expected_checksum,
                )
                LOG.error(
                    "%s: actual:   %s",
                    bundle_id,
                    actual_checksum,
                )

                had_error = True

                # Expected checksum first, computed checksum second.
                #
                # If the bad ZIP is unpacked, sha512sum --check will
                # therefore show:
                #
                #     filename: FAILED
                #     filename: OK
                #
                result_lines.append(
                    checksum_line(
                        expected_checksum,
                        filename,
                    )
                )
                result_lines.append(
                    checksum_line(
                        actual_checksum,
                        filename,
                    )
                )

        #
        # Unexpected members have no metadata checksum.  Since this is
        # already an error, hash them too and include their actual checksum
        # in the diagnostic output.
        #

        for filename in sorted(unexpected_names):
            member = data_members[filename]

            LOG.info(
                "%s: hashing unexpected member: %s (%s)",
                bundle_id,
                filename,
                human_bytes(member.file_size),
            )

            try:
                actual_checksum, bytes_read = hash_member(
                    archive,
                    member,
                    stats,
                )
            except VerificationError as error:
                LOG.error(
                    "%s: %s",
                    bundle_id,
                    error,
                )
                continue

            bundle_bytes_hashed += bytes_read
            bundle_files_hashed += 1

            result_lines.append(
                checksum_line(
                    actual_checksum,
                    filename,
                )
            )

        bundle_elapsed = time.time() - bundle_start

        if bundle_elapsed > 0:
            bundle_rate = bundle_bytes_hashed / bundle_elapsed
        else:
            bundle_rate = 0

        #
        # Publish terminal result.
        #

        write_temp_result(
            temp_path,
            result_lines,
        )

        if had_error:
            publish_result(
                temp_path,
                error_path,
            )

            LOG.error(
                "%s: FAILED verification (%d files hashed, %s, %s/s)",
                bundle_id,
                bundle_files_hashed,
                human_bytes(bundle_bytes_hashed),
                human_bytes(bundle_rate),
            )

            return False

        publish_result(
            temp_path,
            success_path,
        )

        LOG.info(
            "%s: VERIFIED (%d files, %s, %s/s)",
            bundle_id,
            bundle_files_hashed,
            human_bytes(bundle_bytes_hashed),
            human_bytes(bundle_rate),
        )

        return True

    finally:
        archive.close()


def metadata_files():
    """Return all metadata input filenames in deterministic order."""
    filenames = []

    for filename in os.listdir(METADATA_DIR):
        if is_metadata_filename(filename):
            filenames.append(filename)

    filenames.sort()

    return filenames


def main():
    """Program entry point."""
    if len(sys.argv) != 2:
        print(
            "Usage: {} YEAR".format(
                os.path.basename(sys.argv[0])
            ),
            file=sys.stderr,
        )
        print(
            "Example: {} 2018".format(
                os.path.basename(sys.argv[0])
            ),
            file=sys.stderr,
        )
        return 2

    remit = sys.argv[1]

    if (
        len(remit) != 4
        or not remit.isdigit()
    ):
        print(
            "ERROR: remit must be a four-digit year, e.g. 2018",
            file=sys.stderr,
        )
        return 2

    if not os.path.isdir(METADATA_DIR):
        print(
            "ERROR: metadata directory does not exist: {}".format(
                METADATA_DIR
            ),
            file=sys.stderr,
        )
        return 1

    if not os.path.isdir(DATA_ROOT):
        print(
            "ERROR: data root does not exist: {}".format(
                DATA_ROOT
            ),
            file=sys.stderr,
        )
        return 1

    logfile = setup_logging(remit)

    stats = Statistics()
    start_time = time.time()

    LOG.info("Starting ARA metadata checksum verifier")
    LOG.info("Host: %s", SHORT_HOSTNAME)
    LOG.info("Remit: %s", remit)
    LOG.info("Metadata directory: %s", METADATA_DIR)
    LOG.info("Data root: %s", DATA_ROOT)
    LOG.info("Log file: %s", logfile)

    try:
        filenames = metadata_files()
    except OSError as error:
        LOG.error(
            "Cannot list metadata directory: %s",
            error,
        )
        return 1

    LOG.info(
        "Found %d metadata input files",
        len(filenames),
    )

    try:
        for filename in filenames:
            stats.metadata_examined += 1

            metadata_path = os.path.join(
                METADATA_DIR,
                filename,
            )

            try:
                bundle_id = bundle_id_from_metadata_filename(
                    filename
                )

                #
                # Parse and structurally validate the metadata first.
                #
                # This is how we discover its year/remit and the directory
                # in which its ZIP should exist.
                #

                records, bundle_year, relative_directory = (
                    inspect_metadata(metadata_path)
                )

            except VerificationError as error:
                #
                # We cannot safely assign malformed metadata to a remit if
                # its paths cannot be parsed.  Log it prominently, but do
                # not let one malformed metadata file stop hundreds of TB
                # of other work.
                #
                LOG.error(
                    "Cannot inspect metadata %s: %s",
                    filename,
                    error,
                )
                continue

            if bundle_year != remit:
                stats.outside_remit += 1
                continue

            if bundle_is_complete(bundle_id):
                stats.already_complete += 1
                continue

            try:
                remove_stale_temp(bundle_id)

                verified = verify_bundle(
                    bundle_id,
                    records,
                    relative_directory,
                    stats,
                )

                if verified:
                    stats.bundles_verified += 1
                else:
                    stats.bundles_with_errors += 1

            except VerificationError as error:
                stats.bundles_with_errors += 1

                LOG.error(
                    "%s: verification infrastructure error: %s",
                    bundle_id,
                    error,
                )

                #
                # If a temp file was partially written, leave it in place.
                # A subsequent run will explicitly identify and remove it
                # as stale before retrying this bundle.
                #

            except (OSError, IOError) as error:
                stats.bundles_with_errors += 1

                LOG.error(
                    "%s: filesystem error: %s",
                    bundle_id,
                    error,
                )

    except KeyboardInterrupt:
        LOG.warning(
            "Interrupted by user; current temporary output may remain."
        )
        return 130

    finally:
        elapsed = time.time() - start_time

        if elapsed > 0:
            average_rate = stats.bytes_hashed / elapsed
        else:
            average_rate = 0

        LOG.info("--------------------------------------------------")
        LOG.info("Run summary")
        LOG.info("Host: %s", SHORT_HOSTNAME)
        LOG.info("Remit: %s", remit)
        LOG.info(
            "Metadata examined: %d",
            stats.metadata_examined,
        )
        LOG.info(
            "Outside remit: %d",
            stats.outside_remit,
        )
        LOG.info(
            "Already complete: %d",
            stats.already_complete,
        )
        LOG.info(
            "Bundles verified: %d",
            stats.bundles_verified,
        )
        LOG.info(
            "Bundles with errors: %d",
            stats.bundles_with_errors,
        )
        LOG.info(
            "Files hashed: %d",
            stats.files_hashed,
        )
        LOG.info(
            "Data hashed: %s",
            human_bytes(stats.bytes_hashed),
        )
        LOG.info(
            "Runtime: %s",
            human_duration(elapsed),
        )
        LOG.info(
            "Average throughput: %s/s",
            human_bytes(average_rate),
        )
        LOG.info("Log file: %s", logfile)
        LOG.info("--------------------------------------------------")

    return 0


if __name__ == "__main__":
    sys.exit(main())
