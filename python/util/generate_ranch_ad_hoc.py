#!/usr/bin/env python3
# generate_ranch_ad_hoc.py

import os
import json

# Edit this variable to change the destination directory for the JSON files
output_directory = '/global/homes/i/icecubed/tacc-sync/work/ranch_ad_hoc'

# Input files
replace_list_file = 'replace-list-001.txt'
checksum_file = 'checksums.sha512sum'

# Base paths
hpss_root = '/home/projects/icecube'
cfs_root = '/global/cfs/cdirs/icecubed/ranch-ad-hoc'
ranch_root = '/stornext/ranch_01/ranch/projects/TG-PHY150040'

# Read checksums into a dictionary for fast lookup
checksums = {}
with open(checksum_file, 'r') as f:
    for line in f:
        sha512, ranch_path = line.strip().split(maxsplit=1)
        checksums[ranch_path] = sha512

# Process each line in the replace list
with open(replace_list_file, 'r') as f:
    for line in f:
        ranch_path = line.strip()
        
        # Generate the corresponding paths
        relative_path = os.path.relpath(ranch_path, ranch_root)
        hpss_path = os.path.join(hpss_root, relative_path)
        #cfs_path = os.path.join(cfs_root, relative_path)
        base_filename = os.path.basename(ranch_path)
        cfs_path = os.path.join(cfs_root, base_filename)

        # Extract the filename without extension for the JSON filename
        filename = os.path.basename(ranch_path)
        json_filename = os.path.splitext(filename)[0] + '.json'
        
        # Get the checksum from the dictionary
        sha512_checksum = checksums.get(ranch_path, None)
        
        if sha512_checksum is None:
            print(f"Warning: No checksum found for {ranch_path}")
            continue
        
        # Create the JSON structure
        data = {
            "uuid": os.path.splitext(filename)[0],
            "hpss": hpss_path,
            "cfs": cfs_path,
            "ranch": ranch_path,
            "sha512": sha512_checksum
        }
        
        # Write the JSON file
        output_path = os.path.join(output_directory, json_filename)
        with open(output_path, 'w') as json_file:
            json.dump(data, json_file, indent=4)
        
        print(f"Generated JSON: {output_path}")
