#!/usr/bin/env python3

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path


def make_request(year):
    return {
        "request_id": str(uuid.uuid4()),
        "date_created": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "NERSC",
        "dest": "TACC",
        "pattern": f"/home/projects/icecube/data/exp/ARA/{year}/*.zip",
    }


def main():
    for year in range(2010, 2027):
        output_path = Path(f"ara{year}.json")
        request = make_request(year)

        with output_path.open("w") as f:
            json.dump(request, f, indent=4)
            f.write("\n")

        print(f"Wrote {output_path}")


if __name__ == "__main__":
    main()
