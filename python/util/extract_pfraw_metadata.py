#!/usr/bin/env python3

import logging
import shutil
import sys
import zipfile
from pathlib import Path


SOURCE_DIR = Path(
    "/global/cfs/cdirs/icecubed/tacc-sync/data/exp/IceCube/2023"
)

DEST_DIR = Path(
    "/global/homes/i/icecubed/tacc-sync/pfraw-2023-metadata"
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
LOG = logging.getLogger(__name__)


def extract_metadata(zip_path, dest_dir):
    """Extract *.metadata.ndjson files from a ZIP archive."""
    count = 0

    try:
        with zipfile.ZipFile(str(zip_path), "r") as zf:
            for member in zf.infolist():
                if member.is_dir():
                    continue

                if not member.filename.endswith(".metadata.ndjson"):
                    continue

                # We only care about the filename itself, not any directory
                # structure that may exist inside the ZIP.
                filename = Path(member.filename).name
                dest_path = dest_dir / filename

                if dest_path.exists():
                    LOG.warning(
                        "Destination already exists, overwriting: %s",
                        dest_path,
                    )

                LOG.info(
                    "%s: extracting %s",
                    zip_path,
                    member.filename,
                )

                with zf.open(member, "r") as src:
                    with dest_path.open("wb") as dst:
                        shutil.copyfileobj(src, dst)

                count += 1

    except (zipfile.BadZipFile, OSError) as exc:
        LOG.error("Failed to process %s: %s", zip_path, exc)
        return 0

    return count


def main():
    if not SOURCE_DIR.is_dir():
        LOG.error("Source directory does not exist: %s", SOURCE_DIR)
        return 1

    DEST_DIR.mkdir(parents=True, exist_ok=True)

    zip_count = 0
    metadata_count = 0
    error_count = 0

    LOG.info("Searching for ZIP files under %s", SOURCE_DIR)
    LOG.info("Writing metadata to %s", DEST_DIR)

    for zip_path in SOURCE_DIR.rglob("*.zip"):
        zip_count += 1

        LOG.info(
            "Processing ZIP %d: %s",
            zip_count,
            zip_path,
        )

        try:
            count = extract_metadata(zip_path, DEST_DIR)
            metadata_count += count

            if count == 0:
                LOG.warning(
                    "No *.metadata.ndjson files found in %s",
                    zip_path,
                )

        except Exception:
            # Don't let one unexpected problem prevent processing
            # the remaining archives.
            LOG.exception("Unexpected error processing %s", zip_path)
            error_count += 1

    LOG.info("Finished.")
    LOG.info("ZIP files processed: %d", zip_count)
    LOG.info("Metadata files extracted: %d", metadata_count)
    LOG.info("Unexpected errors: %d", error_count)

    return 1 if error_count else 0


if __name__ == "__main__":
    sys.exit(main())
