#!/usr/bin/env python3
"""Identify ARA metadata bundles containing files from multiple directories.

Scans:

    /global/homes/i/icecubed/tacc-sync/ara-metadata

for:

    *.metadata.json
    *.metadata.ndjson

For each metadata file, examines the logical_name of every file record.

If all records belong to the same directory, the metadata file is left
alone.

If records belong to more than one directory, the metadata file is moved
to:

    /global/homes/i/icecubed/tacc-sync/ara-metadata/multi-dir

Only the top level of ara-metadata is scanned.  The multi-dir directory is
therefore not reprocessed on subsequent runs.

Compatible with Python 3.6.
"""

import json
import os
import shutil
import sys


METADATA_DIR = "/global/homes/i/icecubed/tacc-sync/ara-metadata"
MULTI_DIR = os.path.join(METADATA_DIR, "multi-dir")

JSON_SUFFIX = ".metadata.json"
NDJSON_SUFFIX = ".metadata.ndjson"


class MetadataError(Exception):
    """Raised when a metadata file cannot be interpreted."""


def is_metadata_file(filename):
    """Return True if filename is a metadata input file."""
    return (
        filename.endswith(JSON_SUFFIX)
        or filename.endswith(NDJSON_SUFFIX)
    )


def load_json_metadata(path):
    """Load records from an old-style .metadata.json file."""
    try:
        with open(path, "r") as metadata_file:
            document = json.load(metadata_file)
    except (OSError, IOError, ValueError) as error:
        raise MetadataError(
            "could not read JSON: {}".format(error)
        )

    if not isinstance(document, dict):
        raise MetadataError(
            "JSON root is not an object"
        )

    records = document.get("files")

    if not isinstance(records, list):
        raise MetadataError(
            "JSON metadata does not contain a 'files' list"
        )

    return records


def load_ndjson_metadata(path):
    """Load records from a newer .metadata.ndjson file."""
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
                    raise MetadataError(
                        "invalid JSON on line {}: {}".format(
                            line_number,
                            error,
                        )
                    )

                if not isinstance(document, dict):
                    raise MetadataError(
                        "line {} is not a JSON object".format(
                            line_number
                        )
                    )

                documents.append(document)

    except (OSError, IOError) as error:
        raise MetadataError(
            "could not read NDJSON: {}".format(error)
        )

    if not documents:
        raise MetadataError(
            "NDJSON metadata file is empty"
        )

    # First line is the bundle header.
    header = documents[0]
    records = documents[1:]

    file_count = header.get("file_count")

    if file_count is not None:
        if not isinstance(file_count, int):
            raise MetadataError(
                "file_count is not an integer"
            )

        if file_count != len(records):
            raise MetadataError(
                "file_count={} but found {} file records".format(
                    file_count,
                    len(records),
                )
            )

    return records


def load_metadata(path):
    """Load records from either supported metadata format."""
    if path.endswith(JSON_SUFFIX):
        return load_json_metadata(path)

    if path.endswith(NDJSON_SUFFIX):
        return load_ndjson_metadata(path)

    raise MetadataError(
        "unrecognized metadata filename"
    )


def get_directories(records):
    """Return the unique logical directories represented by records."""
    directories = set()

    if not records:
        raise MetadataError(
            "metadata contains no file records"
        )

    for index, record in enumerate(records):
        if not isinstance(record, dict):
            raise MetadataError(
                "record {} is not an object".format(index)
            )

        logical_name = record.get("logical_name")

        if not isinstance(logical_name, str) or not logical_name:
            raise MetadataError(
                "record {} has no valid logical_name".format(index)
            )

        directory = os.path.dirname(logical_name)

        if not directory:
            raise MetadataError(
                "record {} has no directory in logical_name: {}".format(
                    index,
                    logical_name,
                )
            )

        directories.add(directory)

    return directories


def move_to_multi_dir(path):
    """Move one metadata file into MULTI_DIR."""
    filename = os.path.basename(path)
    destination = os.path.join(MULTI_DIR, filename)

    if os.path.exists(destination):
        raise MetadataError(
            "destination already exists: {}".format(destination)
        )

    shutil.move(path, destination)

    return destination


def main():
    """Program entry point."""
    if not os.path.isdir(METADATA_DIR):
        print(
            "ERROR: metadata directory does not exist: {}".format(
                METADATA_DIR
            ),
            file=sys.stderr,
        )
        return 1

    if not os.path.isdir(MULTI_DIR):
        os.makedirs(MULTI_DIR)

    try:
        filenames = sorted(os.listdir(METADATA_DIR))
    except OSError as error:
        print(
            "ERROR: cannot list {}: {}".format(
                METADATA_DIR,
                error,
            ),
            file=sys.stderr,
        )
        return 1

    metadata_files = [
        filename
        for filename in filenames
        if is_metadata_file(filename)
        and os.path.isfile(os.path.join(METADATA_DIR, filename))
    ]

    examined = 0
    single_directory = 0
    multi_directory = 0
    errors = 0

    for filename in metadata_files:
        path = os.path.join(METADATA_DIR, filename)

        examined += 1

        try:
            records = load_metadata(path)
            directories = get_directories(records)

            if len(directories) == 1:
                single_directory += 1
                continue

            destination = move_to_multi_dir(path)
            multi_directory += 1

            print(
                "MULTI-DIR: {} ({} directories) -> {}".format(
                    filename,
                    len(directories),
                    destination,
                )
            )

        except MetadataError as error:
            errors += 1

            print(
                "ERROR: {}: {}".format(
                    filename,
                    error,
                ),
                file=sys.stderr,
            )

        except (OSError, IOError) as error:
            errors += 1

            print(
                "ERROR: {}: {}".format(
                    filename,
                    error,
                ),
                file=sys.stderr,
            )

    print()
    print("QA complete.")
    print("Metadata files examined: {}".format(examined))
    print("Single-directory bundles: {}".format(single_directory))
    print("Multi-directory bundles moved: {}".format(multi_directory))
    print("Metadata errors: {}".format(errors))
    print("Multi-directory location: {}".format(MULTI_DIR))

    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
