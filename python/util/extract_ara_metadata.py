#!/usr/bin/env python3
"""Extract ARA metadata files from ZIP archives.

Recursively scans:

    /global/cfs/cdirs/icecubed/tacc-sync/data/exp/ARA

For each .zip file, looks for files whose basename matches:

    *.metadata.json
    *.metadata.ndjson

Matching files are extracted into:

    /global/homes/i/icecubed/tacc-sync/ara-metadata

Unexpected non-ZIP files and ZIP archives without metadata are reported
to stderr.

Compatible with Python 3.6.
"""

import os
import shutil
import sys
import zipfile


SOURCE_DIR = "/global/cfs/cdirs/icecubed/tacc-sync/data/exp/ARA"
OUTPUT_DIR = "/global/homes/i/icecubed/tacc-sync/ara-metadata"

METADATA_SUFFIXES = (
    ".metadata.json",
    ".metadata.ndjson",
)


def find_metadata_members(zip_file):
    """Return metadata members contained in a ZipFile."""
    matches = []

    for member in zip_file.infolist():
        # Ignore directories.
        if member.filename.endswith("/"):
            continue

        # The file may live inside a directory in the archive, so only
        # inspect its basename.
        basename = os.path.basename(member.filename)

        if basename.endswith(METADATA_SUFFIXES):
            matches.append(member)

    return matches


def extract_metadata(zip_file, member):
    """Extract one metadata member into OUTPUT_DIR."""
    basename = os.path.basename(member.filename)
    destination = os.path.join(OUTPUT_DIR, basename)

    # Copy the file directly rather than using ZipFile.extract(), since
    # we want all metadata files flattened into OUTPUT_DIR.
    with zip_file.open(member, "r") as source:
        with open(destination, "wb") as target:
            shutil.copyfileobj(source, target)


def main():
    total_files = 0
    zip_files = 0
    zip_files_with_metadata = 0

    if not os.path.isdir(SOURCE_DIR):
        print(
            "ERROR: source directory does not exist: {}".format(SOURCE_DIR),
            file=sys.stderr,
        )
        return 1

    if not os.path.isdir(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)

    for root, dirs, files in os.walk(SOURCE_DIR):
        for filename in files:
            total_files += 1

            path = os.path.join(root, filename)

            if not filename.lower().endswith(".zip"):
                print(
                    "Non-ZIP file encountered: {}".format(path),
                    file=sys.stderr,
                )
                continue

            zip_files += 1

            try:
                with zipfile.ZipFile(path, "r") as archive:
                    metadata_members = find_metadata_members(archive)

                    if not metadata_members:
                        print(
                            "ZIP contains no metadata file: {}".format(path),
                            file=sys.stderr,
                        )
                        continue

                    for member in metadata_members:
                        extract_metadata(archive, member)

                    zip_files_with_metadata += 1

            except zipfile.BadZipFile:
                print(
                    "Invalid or corrupt ZIP file: {}".format(path),
                    file=sys.stderr,
                )

            except (OSError, IOError) as error:
                print(
                    "Error processing {}: {}".format(path, error),
                    file=sys.stderr,
                )

    print("Total files found: {}".format(total_files))
    print("ZIP files found: {}".format(zip_files))
    print(
        "ZIP files containing metadata: {}".format(
            zip_files_with_metadata
        )
    )
    print("Metadata output directory: {}".format(OUTPUT_DIR))

    return 0


if __name__ == "__main__":
    sys.exit(main())
