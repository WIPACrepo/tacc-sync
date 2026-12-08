#!/usr/bin/env python3
# generate_ranch_ad_hoc_2.py

import os

# Paths
replace_list_file = 'replace-list-001.txt'
hsi_batch_file = 'hsi_batch_script.txt'

# Base paths
hpss_root = '/home/projects/icecube'
cfs_root = '/global/cfs/cdirs/icecubed/ranch-ad-hoc'
ranch_root = '/stornext/ranch_01/ranch/projects/TG-PHY150040'

# Open the batch file for writing
with open(hsi_batch_file, 'w') as batch_file:
    # Process each line in the replace list
    with open(replace_list_file, 'r') as f:
        for line in f:
            ranch_path = line.strip()

            # Generate the relative path from the Ranch root
            relative_path = os.path.relpath(ranch_path, ranch_root)

            # Generate the corresponding HPSS path
            hpss_path = os.path.join(hpss_root, relative_path)

            # Generate the corresponding CFS path
            cfs_path = os.path.join(cfs_root, os.path.basename(ranch_path))

            # Write the command to the hsi batch file
            batch_file.write(f"get -C -P {cfs_path} : {hpss_path}\n")

print(f"hsi batch script generated: {hsi_batch_file}")
