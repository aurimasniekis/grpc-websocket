#!/bin/bash
# Emscripten compiler/linker wrapper for Bazel.
# For link actions (no -c flag), produces a tar archive containing
# .js, .wasm, .worker.js (matching emsdk's wasm_cc_binary format).

# Find emcc: prefer EMCC env var, then PATH, then common install locations.
if [ -z "$EMCC" ]; then
    EMCC=$(command -v emcc 2>/dev/null || true)
fi
if [ -z "$EMCC" ]; then
    for candidate in /opt/homebrew/bin/emcc /usr/local/bin/emcc /usr/bin/emcc; do
        if [ -x "$candidate" ]; then
            EMCC="$candidate"
            break
        fi
    done
fi
if [ -z "$EMCC" ]; then
    echo "ERROR: emcc not found. Set EMCC env var or install Emscripten." >&2
    exit 1
fi

# Use the emscripten installation's own cache directory by default.
# This avoids a relative-path bug in emcc when EM_CACHE is outside the
# emscripten source tree (e.g. /tmp), which causes cache-building compilations
# to fail with "no such file or directory" on system library sources.
if [ -z "$EM_CACHE" ]; then
    _EMCC_REAL=$(perl -MCwd -e 'print Cwd::realpath($ARGV[0])' "$EMCC" 2>/dev/null)
    _EMCC_DIR=$(dirname "$_EMCC_REAL")
    if [ -d "$_EMCC_DIR/cache" ]; then
        export EM_CACHE="$_EMCC_DIR/cache"
    fi
fi

# Check if arguments come from a response file (@file)
IS_LINK=true
OUTPUT=""
PARAMS_FILE=""

if [[ "$1" == @* ]]; then
    PARAMS_FILE="${1#@}"
    # Check for -c flag and find -o in the params file
    while IFS= read -r line; do
        if [ "$line" = "-c" ]; then
            IS_LINK=false
            break
        fi
    done < "$PARAMS_FILE"

    if [ "$IS_LINK" = true ]; then
        # Find -o and its value (next line)
        found_o=false
        while IFS= read -r line; do
            if [ "$found_o" = true ]; then
                OUTPUT="$line"
                break
            fi
            if [ "$line" = "-o" ]; then
                found_o=true
            fi
        done < "$PARAMS_FILE"
    fi
else
    # Direct arguments (not response file)
    for arg in "$@"; do
        if [ "$arg" = "-c" ]; then
            IS_LINK=false
            break
        fi
    done
    if [ "$IS_LINK" = true ]; then
        prev=""
        for arg in "$@"; do
            if [ "$prev" = "-o" ]; then
                OUTPUT="$arg"
                break
            fi
            prev="$arg"
        done
    fi
fi

# For compile actions or if no output found, just run emcc directly
if [ "$IS_LINK" = false ] || [ -z "$OUTPUT" ]; then
    exec "$EMCC" "$@"
fi

# Link action: rewrite the -o in params to add .js extension, then tar outputs
OUTPUT_DIR=$(dirname "$OUTPUT")
OUTPUT_BASE=$(basename "$OUTPUT")
JS_OUTPUT="${OUTPUT}.js"

if [ -n "$PARAMS_FILE" ]; then
    # Create modified params file with .js output
    MODIFIED_PARAMS=$(mktemp)
    while IFS= read -r line; do
        if [ "$line" = "$OUTPUT" ] && [ "$prev_line" = "-o" ]; then
            echo "$JS_OUTPUT" >> "$MODIFIED_PARAMS"
        else
            echo "$line" >> "$MODIFIED_PARAMS"
        fi
        prev_line="$line"
    done < "$PARAMS_FILE"
    "$EMCC" "@${MODIFIED_PARAMS}"
    RESULT=$?
    rm -f "$MODIFIED_PARAMS"
else
    # Direct arguments: replace -o value
    ARGS=()
    skip_next=false
    for arg in "$@"; do
        if [ "$skip_next" = true ]; then
            ARGS+=("$JS_OUTPUT")
            skip_next=false
            continue
        fi
        if [ "$arg" = "-o" ]; then
            ARGS+=("$arg")
            skip_next=true
        else
            ARGS+=("$arg")
        fi
    done
    "$EMCC" "${ARGS[@]}"
    RESULT=$?
fi

if [ $RESULT -ne 0 ]; then
    exit $RESULT
fi

# Collect all emcc output files
FILES=()
for ext in .js .wasm .worker.js .wasm.map .js.mem .data; do
    if [ -f "${OUTPUT}${ext}" ]; then
        FILES+=("${OUTPUT_BASE}${ext}")
    fi
done

# Create tar archive as the declared output
if [ ${#FILES[@]} -gt 0 ]; then
    (cd "$OUTPUT_DIR" && tar cf "${OUTPUT_BASE}" "${FILES[@]}")
fi
