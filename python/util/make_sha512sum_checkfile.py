#!/usr/bin/env python3
# make_sha512sum_checkfile.py

import os
import json
import re

# Directory where the JSON files are stored
workspace_dir = "/global/homes/i/icecubed/tacc-sync/work"

# Prefix to replace in hpss_path
old_prefix = "/home/projects/icecube"
new_prefix = "/scoutfs/projects/TG-PHY150040"

# Output file name for sha512sum --check
output_file = "checksums.sha512sum"

# UUID pattern to identify relevant JSON files
uuid_pattern = re.compile(r"^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}\.json$")

def process_json_file(file_path):
    print(f"Processing: {file_path}")
    with open(file_path, "r") as json_file:
        data = json.load(json_file)
        
        for file_entry in data.get("files", []):
            hpss_path = file_entry.get("hpss_path", "")
            sha512_checksum = file_entry.get("checksum", {}).get("sha512", "")
            
            if not hpss_path.startswith(old_prefix):
                print(f"Error: Unexpected prefix in file path: {hpss_path}")
                return False
            
            final_path = hpss_path.replace(old_prefix, new_prefix, 1)
            with open(output_file, "a") as out_file:
                out_file.write(f"{sha512_checksum}  {final_path}\n")
    
    return True

def main():
    if os.path.exists(output_file):
        os.remove(output_file)
    
    for root, _, files in os.walk(workspace_dir):
        for file_name in files:
            if uuid_pattern.match(file_name):
                file_path = os.path.join(root, file_name)
                if not process_json_file(file_path):
                    print(f"Stopped processing due to error in file: {file_path}")
                    return
    
    print(f"Checksums written to {output_file}")

if __name__ == "__main__":
    main()
