#!/usr/bin/env python3
"""Fix emsdk BUILD file: replace select() with direct mac_arm64 references.

The select() in the emsdk BUILD file is evaluated in the target configuration
(wasm32) instead of the exec configuration (macos_arm64), causing compiler_files
to resolve to the empty filegroup. This script patches the BUILD to use direct
references to the mac_arm64 binaries.

See: https://github.com/emscripten-core/emsdk/issues/984
"""
import re
import sys

with open('BUILD', 'r') as f:
    content = f.read()

for name in ['compiler_files', 'linker_files', 'ar_files']:
    pattern = (
        r'alias\(\s*name = "' + name + r'",\s*'
        r'actual = select\(\{[^}]+\}\),\s*\)'
    )
    replacement = (
        'alias(\n'
        '    name = "' + name + '",\n'
        '    actual = "@emscripten_bin_mac_arm64//:' + name + '",\n'
        ')'
    )
    content, count = re.subn(pattern, replacement, content, flags=re.DOTALL)
    if count == 0:
        print(f"WARNING: Could not patch {name}", file=sys.stderr)

with open('BUILD', 'w') as f:
    f.write(content)

print("Patched emsdk BUILD: replaced select() with direct mac_arm64 references")
