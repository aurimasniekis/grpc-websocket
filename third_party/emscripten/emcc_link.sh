#!/bin/bash
# Emscripten link wrapper that produces a tar archive of all outputs
# (matching the format expected by emsdk's wasm_cc_binary rule).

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
if [ -z "$EM_CACHE" ]; then
    _EMCC_REAL=$(perl -MCwd -e 'print Cwd::realpath($ARGV[0])' "$EMCC" 2>/dev/null)
    _EMCC_DIR=$(dirname "$_EMCC_REAL")
    if [ -d "$_EMCC_DIR/cache" ]; then
        export EM_CACHE="$_EMCC_DIR/cache"
    fi
fi

# Parse -o flag from arguments to find output path
OUTPUT=""
ARGS=()
for ((i=1; i<=$#; i++)); do
    arg="${!i}"
    if [ "$arg" = "-o" ]; then
        next=$((i+1))
        OUTPUT="${!next}"
        ARGS+=("$arg" "${!next}")
        ((i++))
    else
        ARGS+=("$arg")
    fi
done

if [ -z "$OUTPUT" ]; then
    # No -o flag found; just exec emcc directly
    exec "$EMCC" "$@"
fi

# Get the directory and basename of the output
OUTPUT_DIR=$(dirname "$OUTPUT")
OUTPUT_BASE=$(basename "$OUTPUT")

# Run emcc with .js extension so it produces .wasm and .worker.js alongside
JS_OUTPUT="${OUTPUT}.js"
MODIFIED_ARGS=()
for ((i=0; i<${#ARGS[@]}; i++)); do
    if [ "${ARGS[$i]}" = "-o" ]; then
        MODIFIED_ARGS+=("-o" "$JS_OUTPUT")
        ((i++))
    else
        MODIFIED_ARGS+=("${ARGS[$i]}")
    fi
done

"$EMCC" "${MODIFIED_ARGS[@]}"
RESULT=$?
if [ $RESULT -ne 0 ]; then
    exit $RESULT
fi

# Collect all output files produced by emcc
FILES=()
for ext in .js .wasm .worker.js .wasm.map .js.mem .data; do
    FILE="${OUTPUT}${ext}"
    if [ -f "$FILE" ]; then
        FILES+=("$(basename "$FILE")")
    fi
done

# Create tar archive and replace the declared output
if [ ${#FILES[@]} -gt 0 ]; then
    cd "$OUTPUT_DIR"
    tar cf "${OUTPUT_BASE}" "${FILES[@]}"
fi
