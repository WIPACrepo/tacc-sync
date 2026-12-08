#!/usr/bin/env python3

import os

# Paths
replace_list_file = 'replace-list-001.txt'
checksums_file = 'checksums.sha512sum'
output_checkfile = 'mycheckfile.sha512sum'

# Read the paths from replace-list-001.txt into a set
file_basenames = set()
with open(replace_list_file, 'r') as f:
    for line in f:
        ranch_path = line.strip()
        file_basenames.add(os.path.basename(ranch_path))

# Filter checksums for the relevant files and write to output_checkfile
with open(checksums_file, 'r') as checksums, open(output_checkfile, 'w') as output:
    for line in checksums:
        checksum, abs_path = line.strip().split(maxsplit=1)
        basename = os.path.basename(abs_path)
        if basename in file_basenames:
            output.write(f"{checksum}  {basename}\n")

print(f"Checkfile generated: {output_checkfile}")
