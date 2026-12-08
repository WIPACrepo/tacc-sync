#!/usr/bin/env python3

import argparse
import json
import sys
import zipfile
from pathlib import Path
from typing import List, Tuple


DEFAULT_VERIFY_QUEUE = Path(
    "/global/homes/i/icecubed/tacc-sync/work/verify_queue"
)

DEFAULT_HPSS_QUEUE = Path(
    "/global/homes/i/icecubed/tacc-sync/work/hpss_queue"
)

HPSS_PREFIX = Path(
    "/home/projects/icecube"
)

CFS_PREFIX = Path(
    "/global/cfs/cdirs/icecubed/tacc-sync"
)


def hpss_to_cfs_path(hpss_path: str) -> Path:
    """
    Convert an HPSS path from an inventory into the corresponding
    Community File System path.

    Example:

        /home/projects/icecube/data/exp/IceCube/2025/...
            ->
        /global/cfs/cdirs/icecubed/tacc-sync/data/exp/IceCube/2025/...
    """
    path = Path(hpss_path)

    try:
        relative_path = path.relative_to(HPSS_PREFIX)
    except ValueError:
        raise ValueError(
            "HPSS path does not begin with expected prefix "
            "{}: {}".format(HPSS_PREFIX, hpss_path)
        )

    return CFS_PREFIX / relative_path


def verify_zip(zip_path: Path, expected_size: int) -> Tuple[bool, str]:
    """
    Verify one ZIP file.

    Checks:
      1. File exists.
      2. File is a regular file.
      3. File size matches the inventory.
      4. ZIP central directory can be read.

    Returns:
        (success, description)
    """
    if not zip_path.exists():
        return False, "file does not exist"

    if not zip_path.is_file():
        return False, "path exists but is not a regular file"

    try:
        actual_size = zip_path.stat().st_size
    except OSError as exc:
        return False, "could not stat file: {!r}".format(exc)

    if actual_size != expected_size:
        return False, (
            "size mismatch: inventory={} bytes, disk={} bytes"
        ).format(expected_size, actual_size)

    try:
        with zipfile.ZipFile(str(zip_path), "r") as archive:
            # Reading infolist() forces Python to parse the ZIP's
            # central directory. We intentionally do not extract
            # or CRC-check every member here.
            archive.infolist()
    except (
        zipfile.BadZipFile,
        zipfile.LargeZipFile,
        OSError,
        EOFError,
        ValueError,
    ) as exc:
        return False, "cannot read ZIP directory: {!r}".format(exc)

    return True, ""


def verify_inventory(
    inventory_path: Path,
) -> List[Tuple[str, Path, str]]:
    """
    Verify all ZIP files listed by one inventory.

    Returns a list of failures:

        (file_name, cfs_path, reason)

    An empty list means the inventory passed completely.
    """
    try:
        with inventory_path.open("r") as f:
            inventory = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        return [
            (
                "<inventory>",
                inventory_path,
                "could not read inventory JSON: {!r}".format(exc),
            )
        ]

    files = inventory.get("files")

    if not isinstance(files, list):
        return [
            (
                "<inventory>",
                inventory_path,
                'inventory does not contain a valid "files" list',
            )
        ]

    failures = []

    for entry in files:
        try:
            file_name = entry["file_name"]
            hpss_path = entry["hpss_path"]
            expected_size = entry["size"]
        except (KeyError, TypeError) as exc:
            failures.append(
                (
                    "<invalid entry>",
                    inventory_path,
                    "malformed file entry: {!r}".format(exc),
                )
            )
            continue

        try:
            zip_path = hpss_to_cfs_path(hpss_path)
        except ValueError as exc:
            failures.append(
                (
                    file_name,
                    Path(hpss_path),
                    str(exc),
                )
            )
            continue

	# TODO: skip tar files
        if zip_path.suffix == ".tar":
            print("Skipping tar file: {}".format(zip_path))
            continue

        good, reason = verify_zip(zip_path, expected_size)

        if not good:
            failures.append(
                (
                    file_name,
                    zip_path,
                    reason,
                )
            )

    return failures


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Verify ZIP bundles referenced by HPSS inventory JSON files."
        )
    )

    parser.add_argument(
        "verify_queue",
        nargs="?",
        type=Path,
        default=DEFAULT_VERIFY_QUEUE,
        help=(
            "directory containing inventory JSON files "
            "(default: {})"
        ).format(DEFAULT_VERIFY_QUEUE),
    )

    parser.add_argument(
        "--hpss-queue",
        type=Path,
        default=DEFAULT_HPSS_QUEUE,
        help=(
            "destination used when generating requeue commands "
            "(default: {})"
        ).format(DEFAULT_HPSS_QUEUE),
    )

    args = parser.parse_args()

    verify_queue = args.verify_queue
    hpss_queue = args.hpss_queue

    if not verify_queue.is_dir():
        print(
            "ERROR: verify queue is not a directory: {}".format(
                verify_queue
            ),
            file=sys.stderr,
        )
        return 1

    broken_inventories = []

    for inventory_path in sorted(verify_queue.glob("*.json")):
        failures = verify_inventory(inventory_path)

        # Successful inventories intentionally produce no output.
        if not failures:
            continue

        broken_inventories.append(inventory_path)

        print()
        print("BROKEN INVENTORY: {}".format(inventory_path.name))

        for file_name, zip_path, reason in failures:
            print("  {}".format(file_name))
            print("    path:   {}".format(zip_path))
            print("    reason: {}".format(reason))

    if broken_inventories:
        print()
        print("=" * 72)
        print("REQUEUE COMMANDS")
        print("=" * 72)

        for inventory_path in broken_inventories:
            destination = hpss_queue / inventory_path.name

            print(
                "mv -v '{}' '{}'".format(
                    inventory_path,
                    destination,
                )
            )

    return 0


if __name__ == "__main__":
    sys.exit(main())
