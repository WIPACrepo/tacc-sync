#!/usr/bin/env python3
# make_checksums_json.py

import os
import json
import re
import sys

# Directory where the JSON files are stored
workspace_dir = "/global/homes/i/icecubed/tacc-sync/work"

# Prefix to replace in hpss_path
old_prefix = "/home/projects/icecube"
new_prefix = "/stornext/ranch_01/ranch/projects/TG-PHY150040"

# Output file name for collated JSON information
output_file = "checksums.json"

# UUID pattern to identify relevant JSON files
uuid_pattern = re.compile(r"^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}\.json$")

def deduplicate_results(results):
    seen = {}
    deduplicated = []

    for entry in results:
        path = entry["path"]
        size = entry["size"]
        checksum = entry["checksum"]

        if path in seen:
            print(f"De-duplicating {path}")
            # Check if size or checksum mismatch
            if seen[path]["size"] != size or seen[path]["checksum"] != checksum:
                print(f"Error: Conflict for path '{path}'. "
                      f"Size/Checksum mismatch: "
                      f"Existing: size={seen[path]['size']}, checksum={seen[path]['checksum']}; "
                      f"New: size={size}, checksum={checksum}")
                sys.exit(1)
        else:
            # Add the entry to both the deduplicated list and the seen dictionary
            seen[path] = entry
            deduplicated.append(entry)

    return deduplicated

def process_json_file(file_path):
    result = []
    print(f"Processing: {file_path}")
    with open(file_path, "r") as json_file:
        data = json.load(json_file)

        for file_entry in data.get("files", []):
            hpss_path = file_entry.get("hpss_path", "")
            sha512_checksum = file_entry.get("checksum", {}).get("sha512", "")
            size = file_entry.get("size", "")

            if not hpss_path.startswith(old_prefix):
                print(f"Error: Unexpected prefix in file path: {hpss_path}")
                return []

            final_path = hpss_path.replace(old_prefix, new_prefix, 1)
            result.append({
                "path": final_path,
                "size": size,
                "checksum": sha512_checksum,
            })

    return result

def main():
    result = []
    if os.path.exists(output_file):
        os.remove(output_file)
    
    for root, _, files in os.walk(workspace_dir):
        for file_name in files:
            if uuid_pattern.match(file_name):
                file_path = os.path.join(root, file_name)
                bundles = process_json_file(file_path)
                result.extend(bundles)

    # Write { "files": result } to `checksums.json`
    result = deduplicate_results(result)
    with open(output_file, "w") as out_file:
        json.dump({"files": result}, out_file, indent=4)

if __name__ == "__main__":
    main()
