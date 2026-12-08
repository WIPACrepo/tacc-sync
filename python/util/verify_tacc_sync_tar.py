#!/usr/bin/env python3

import argparse
import json
import sys
import tarfile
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


def is_tar_file(file_name: str) -> bool:
    """
    Return True if the inventory entry appears to be a TAR archive.

    This supplemental verifier intentionally ignores ZIP files and
    other file types.
    """
    name = file_name.lower()

    return (
        name.endswith(".tar")
        or name.endswith(".tar.gz")
        or name.endswith(".tgz")
        or name.endswith(".tar.bz2")
        or name.endswith(".tbz")
        or name.endswith(".tbz2")
        or name.endswith(".tar.xz")
        or name.endswith(".txz")
    )


def verify_tar(
    tar_path: Path,
    expected_size: int,
    check_inventory: bool,
) -> Tuple[bool, str]:
    """
    Verify one TAR file.

    Always checks:
      1. File exists.
      2. File is a regular file.
      3. File size matches the inventory.

    If check_inventory is True:
      4. Open the TAR archive and iterate through every member.

    Returns:
        (success, description)
    """
    if not tar_path.exists():
        return False, "file does not exist"

    if not tar_path.is_file():
        return False, "path exists but is not a regular file"

    try:
        actual_size = tar_path.stat().st_size
    except OSError as exc:
        return False, "could not stat file: {!r}".format(exc)

    if actual_size != expected_size:
        return False, (
            "size mismatch: inventory={} bytes, disk={} bytes"
        ).format(expected_size, actual_size)

    if not check_inventory:
        return True, ""

    try:
        # r:* automatically detects the compression format.
        #
        # Iterating over the TarFile forces tarfile to walk through
        # the archive member-by-member. Unlike ZIP, TAR does not have
        # a central directory that can be checked cheaply.
        with tarfile.open(str(tar_path), mode="r:*") as archive:
            for _member in archive:
                pass

    except (
        tarfile.TarError,
        OSError,
        EOFError,
        ValueError,
    ) as exc:
        return False, "cannot read TAR inventory: {!r}".format(exc)

    return True, ""


def verify_inventory(
    inventory_path: Path,
    check_inventory: bool,
) -> List[Tuple[str, Path, str]]:
    """
    Verify all TAR files listed by one inventory.

    ZIP files and other non-TAR files are ignored.

    Returns a list of failures:

        (file_name, cfs_path, reason)

    An empty list means all applicable TAR files passed.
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

        # This is the TAR supplemental verifier. ZIP files and
        # anything else that isn't recognizably a TAR are ignored.
        if not is_tar_file(file_name):
            continue

        try:
            tar_path = hpss_to_cfs_path(hpss_path)
        except ValueError as exc:
            failures.append(
                (
                    file_name,
                    Path(hpss_path),
                    str(exc),
                )
            )
            continue

        good, reason = verify_tar(
            tar_path,
            expected_size,
            check_inventory,
        )

        if not good:
            failures.append(
                (
                    file_name,
                    tar_path,
                    reason,
                )
            )

    return failures


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Verify TAR bundles referenced by HPSS inventory JSON files."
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

    parser.add_argument(
        "--inventory",
        action="store_true",
        help=(
            "open each TAR archive and iterate through its complete "
            "member inventory; this may require reading very large "
            "archives sequentially"
        ),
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
        failures = verify_inventory(
            inventory_path,
            args.inventory,
        )

        # Successful inventories intentionally produce no output.
        if not failures:
            continue

        broken_inventories.append(inventory_path)

        print()
        print("BROKEN INVENTORY: {}".format(inventory_path.name))

        for file_name, tar_path, reason in failures:
            print("  {}".format(file_name))
            print("    path:   {}".format(tar_path))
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
