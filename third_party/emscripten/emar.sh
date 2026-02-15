#!/bin/bash

# Find emar: prefer EMAR env var, then PATH, then common install locations.
if [ -z "$EMAR" ]; then
    EMAR=$(command -v emar 2>/dev/null || true)
fi
if [ -z "$EMAR" ]; then
    for candidate in /opt/homebrew/bin/emar /usr/local/bin/emar /usr/bin/emar; do
        if [ -x "$candidate" ]; then
            EMAR="$candidate"
            break
        fi
    done
fi
if [ -z "$EMAR" ]; then
    echo "ERROR: emar not found. Set EMAR env var or install Emscripten." >&2
    exit 1
fi

# Use the emscripten installation's own cache directory by default.
if [ -z "$EM_CACHE" ]; then
    _EMAR_REAL=$(perl -MCwd -e 'print Cwd::realpath($ARGV[0])' "$EMAR" 2>/dev/null)
    _EMAR_DIR=$(dirname "$_EMAR_REAL")
    if [ -d "$_EMAR_DIR/cache" ]; then
        export EM_CACHE="$_EMAR_DIR/cache"
    fi
fi

exec "$EMAR" "$@"
