#!/usr/bin/env python3

import argparse
import json
from pathlib import Path


def load_json_line(metadata_path, line_number, line):
    """Parse one NDJSON line and provide a useful error on failure."""
    try:
        record = json.loads(line)
    except json.JSONDecodeError as e:
        raise RuntimeError(
            "{}:{}: invalid JSON: {}".format(
                metadata_path,
                line_number,
                e,
            )
        )

    if not isinstance(record, dict):
        raise RuntimeError(
            "{}:{}: expected a JSON object".format(
                metadata_path,
                line_number,
            )
        )

    return record


def validate_sha512(metadata_path, line_number, logical_name, record):
    """Extract and validate the SHA-512 checksum from a file record."""
    checksum = record.get("checksum")

    if not isinstance(checksum, dict):
        raise RuntimeError(
            "{}:{}: {} has no valid 'checksum' object".format(
                metadata_path,
                line_number,
                logical_name,
            )
        )

    sha512 = checksum.get("sha512")

    if not isinstance(sha512, str):
        raise RuntimeError(
            "{}:{}: {} has no SHA-512 checksum".format(
                metadata_path,
                line_number,
                logical_name,
            )
        )

    # SHA-512 is 512 bits = 64 bytes = 128 hexadecimal characters.
    if len(sha512) != 128:
        raise RuntimeError(
            "{}:{}: {} has invalid SHA-512 length {}: {!r}".format(
                metadata_path,
                line_number,
                logical_name,
                len(sha512),
                sha512,
            )
        )

    # Normalize hexadecimal case before comparing checksums.
    sha512 = sha512.lower()

    try:
        int(sha512, 16)
    except ValueError:
        raise RuntimeError(
            "{}:{}: {} has a non-hexadecimal SHA-512 checksum: {!r}".format(
                metadata_path,
                line_number,
                logical_name,
                sha512,
            )
        )

    return sha512


def validate_locations(metadata_path, line_number, logical_name, record):
    """
    Validate that the file record has a WIPAC location and that its path
    agrees exactly with logical_name.
    """
    locations = record.get("locations")

    if not isinstance(locations, list) or not locations:
        raise RuntimeError(
            "{}:{}: {} has no valid 'locations' list".format(
                metadata_path,
                line_number,
                logical_name,
            )
        )

    wipac_paths = []

    for location in locations:
        if not isinstance(location, dict):
            raise RuntimeError(
                "{}:{}: {} contains an invalid location entry".format(
                    metadata_path,
                    line_number,
                    logical_name,
                )
            )

        if location.get("site") != "WIPAC":
            continue

        path = location.get("path")

        if not isinstance(path, str) or not path:
            raise RuntimeError(
                "{}:{}: {} has a WIPAC location without a valid path".format(
                    metadata_path,
                    line_number,
                    logical_name,
                )
            )

        wipac_paths.append(path)

    if not wipac_paths:
        raise RuntimeError(
            "{}:{}: {} has no WIPAC location".format(
                metadata_path,
                line_number,
                logical_name,
            )
        )

    # There may theoretically be multiple WIPAC location records.
    # Every one of them must agree with logical_name.
    for wipac_path in wipac_paths:
        if wipac_path != logical_name:
            raise RuntimeError(
                "{}:{}: logical_name does not match WIPAC path:\n"
                "  logical_name: {!r}\n"
                "  WIPAC path:   {!r}".format(
                    metadata_path,
                    line_number,
                    logical_name,
                    wipac_path,
                )
            )


def process_metadata_file(metadata_path):
    """
    Process and validate one .metadata.ndjson file.

    The first nonblank line is expected to be the bundle metadata header.
    All remaining nonblank lines are expected to be file records.

    Returns a list of (logical_name, sha512) tuples.
    """
    with metadata_path.open("r", encoding="utf-8") as f:
        lines = [line.strip() for line in f if line.strip()]

    if not lines:
        raise RuntimeError(
            "{}: metadata file is empty".format(metadata_path)
        )

    #
    # First line: bundle/NDJSON metadata.
    #
    header = load_json_line(
        metadata_path,
        1,
        lines[0],
    )

    if "file_count" not in header:
        raise RuntimeError(
            "{}:1: metadata header has no 'file_count' field".format(
                metadata_path
            )
        )

    file_count = header["file_count"]

    # bool is technically a subclass of int in Python, so explicitly
    # reject it here.
    if not isinstance(file_count, int) or isinstance(file_count, bool):
        raise RuntimeError(
            "{}:1: 'file_count' is not an integer: {!r}".format(
                metadata_path,
                file_count,
            )
        )

    if file_count < 0:
        raise RuntimeError(
            "{}:1: invalid negative file_count: {}".format(
                metadata_path,
                file_count,
            )
        )

    #
    # Verify that the number of file records agrees with the header.
    #
    actual_count = len(lines) - 1

    if actual_count != file_count:
        raise RuntimeError(
            "{}: header says file_count={}, but found {} file records".format(
                metadata_path,
                file_count,
                actual_count,
            )
        )

    files = []

    #
    # Every line after the header describes one file.
    #
    for line_number, line in enumerate(lines[1:], start=2):
        record = load_json_line(
            metadata_path,
            line_number,
            line,
        )

        #
        # logical_name is our canonical pathname.
        #
        logical_name = record.get("logical_name")

        if not isinstance(logical_name, str) or not logical_name:
            raise RuntimeError(
                "{}:{}: record has no valid 'logical_name'".format(
                    metadata_path,
                    line_number,
                )
            )

        #
        # Make sure logical_name agrees with the WIPAC location.
        #
        validate_locations(
            metadata_path,
            line_number,
            logical_name,
            record,
        )

        #
        # Extract and validate the SHA-512 checksum.
        #
        sha512 = validate_sha512(
            metadata_path,
            line_number,
            logical_name,
            record,
        )

        files.append((logical_name, sha512))

    return files


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Generate a validated, sorted PFRaw file inventory "
            "from metadata NDJSON files."
        )
    )

    parser.add_argument(
        "metadata_dir",
        type=Path,
        help="Directory containing *.metadata.ndjson files",
    )

    parser.add_argument(
        "output",
        type=Path,
        nargs="?",
        default=Path("pfraw2023.json"),
        help="Output JSON file (default: pfraw2023.json)",
    )

    args = parser.parse_args()

    #
    # Basic input validation.
    #
    if not args.metadata_dir.is_dir():
        raise RuntimeError(
            "{} is not a directory".format(args.metadata_dir)
        )

    metadata_paths = sorted(
        args.metadata_dir.glob("*.metadata.ndjson")
    )

    if not metadata_paths:
        raise RuntimeError(
            "No *.metadata.ndjson files found in {}".format(
                args.metadata_dir
            )
        )

    #
    # Map:
    #
    #     logical_name -> SHA-512
    #
    # Keeping the checksum here allows duplicate logical names to be
    # accepted if, and only if, their checksums agree.
    #
    all_files = {}

    total_records = 0
    duplicate_records = 0

    for metadata_number, metadata_path in enumerate(
        metadata_paths,
        start=1,
    ):
        files = process_metadata_file(metadata_path)

        for logical_name, sha512 in files:
            if logical_name in all_files:
                existing_sha512 = all_files[logical_name]

                #
                # A duplicate pathname is acceptable if both metadata
                # records describe exactly the same file contents.
                #
                if existing_sha512 != sha512:
                    raise RuntimeError(
                        "{}: duplicate logical_name has DIFFERENT "
                        "SHA-512 checksums:\n"
                        "  logical_name:   {!r}\n"
                        "  first SHA-512:  {}\n"
                        "  second SHA-512: {}".format(
                            metadata_path,
                            logical_name,
                            existing_sha512,
                            sha512,
                        )
                    )

                duplicate_records += 1
                continue

            all_files[logical_name] = sha512

        total_records += len(files)

        print(
            "[{}/{}] {}: {:,} files".format(
                metadata_number,
                len(metadata_paths),
                metadata_path.name,
                len(files),
            )
        )

    #
    # Verify our bookkeeping before producing the final inventory.
    #
    unique_file_count = len(all_files)

    if total_records != unique_file_count + duplicate_records:
        raise RuntimeError(
            "Internal consistency error: {:,} records != "
            "{:,} unique files + {:,} duplicates".format(
                total_records,
                unique_file_count,
                duplicate_records,
            )
        )

    #
    # The requested output format contains only paths. Checksums were
    # used above for validation, but are deliberately not included in
    # pfraw2023.json.
    #
    sorted_files = sorted(all_files.keys())

    output = {
        "files": sorted_files,
    }

    #
    # Do not create the output file until every metadata file has
    # successfully passed validation.
    #
    with args.output.open("w", encoding="utf-8") as f:
        json.dump(output, f, indent=4)
        f.write("\n")

    print()
    print("Successfully validated:")
    print("  Metadata files:    {:,}".format(len(metadata_paths)))
    print("  File records:      {:,}".format(total_records))
    print("  Unique files:      {:,}".format(unique_file_count))
    print("  Duplicate records: {:,}".format(duplicate_records))
    print()
    print("Wrote {}".format(args.output))


if __name__ == "__main__":
    main()
