"""Emscripten cc_toolchain_config using locally-installed emcc."""

load("@bazel_tools//tools/build_defs/cc:action_names.bzl", "ACTION_NAMES")
load(
    "@bazel_tools//tools/cpp:cc_toolchain_config_lib.bzl",
    "feature",
    "flag_group",
    "flag_set",
    "tool_path",
)

_EMSCRIPTEN_SYSROOT = "/opt/homebrew/Cellar/emscripten/5.0.0/libexec/cache/sysroot"
_EMSCRIPTEN_CLANG_INCLUDE = "/opt/homebrew/Cellar/emscripten/5.0.0/libexec/llvm/lib/clang/23/include"

_ALL_COMPILE_ACTIONS = [
    ACTION_NAMES.c_compile,
    ACTION_NAMES.cpp_compile,
    ACTION_NAMES.cpp_header_parsing,
    ACTION_NAMES.cpp_module_compile,
    ACTION_NAMES.cpp_module_codegen,
    ACTION_NAMES.linkstamp_compile,
    ACTION_NAMES.assemble,
    ACTION_NAMES.preprocess_assemble,
]

_CPP_COMPILE_ACTIONS = [
    ACTION_NAMES.cpp_compile,
    ACTION_NAMES.cpp_header_parsing,
    ACTION_NAMES.cpp_module_compile,
    ACTION_NAMES.cpp_module_codegen,
    ACTION_NAMES.linkstamp_compile,
]

_ALL_LINK_ACTIONS = [
    ACTION_NAMES.cpp_link_executable,
    ACTION_NAMES.cpp_link_dynamic_library,
    ACTION_NAMES.cpp_link_nodeps_dynamic_library,
]

def _impl(ctx):
    tool_paths = [
        tool_path(name = "gcc", path = "emcc.sh"),
        tool_path(name = "g++", path = "emcc.sh"),
        tool_path(name = "cpp", path = "/bin/false"),
        tool_path(name = "ar", path = "emar.sh"),
        tool_path(name = "ld", path = "emcc_link.sh"),
        tool_path(name = "nm", path = "/bin/false"),
        tool_path(name = "objdump", path = "/bin/false"),
        tool_path(name = "strip", path = "/bin/false"),
        tool_path(name = "gcov", path = "/bin/false"),
    ]

    # Only add compile/link flags. Let Bazel's legacy features handle
    # -c, -o, source files, -MD/-MF, user flags, etc.
    default_compile_flags = feature(
        name = "default_compile_flags",
        enabled = True,
        flag_sets = [
            flag_set(
                actions = _ALL_COMPILE_ACTIONS,
                flag_groups = [
                    flag_group(
                        flags = [
                            "--sysroot=" + _EMSCRIPTEN_SYSROOT,
                            "-pthread",
                            "-fno-exceptions",
                        ],
                    ),
                ],
            ),
            flag_set(
                actions = _CPP_COMPILE_ACTIONS,
                flag_groups = [
                    flag_group(
                        flags = ["-std=c++17"],
                    ),
                ],
            ),
        ],
    )

    default_link_flags = feature(
        name = "default_link_flags",
        enabled = True,
        flag_sets = [
            flag_set(
                actions = _ALL_LINK_ACTIONS,
                flag_groups = [
                    flag_group(
                        flags = [
                            "--sysroot=" + _EMSCRIPTEN_SYSROOT,
                            "-pthread",
                            "-sPROXY_TO_PTHREAD=1",
                            "-sALLOW_MEMORY_GROWTH=1",
                            "-lwebsocket.js",
                        ],
                    ),
                ],
            ),
        ],
    )

    supports_pic = feature(name = "supports_pic", enabled = False)

    features = [
        default_compile_flags,
        default_link_flags,
        supports_pic,
    ]

    return cc_common.create_cc_toolchain_config_info(
        ctx = ctx,
        features = features,
        toolchain_identifier = "local-emscripten-wasm32",
        host_system_name = "local",
        target_system_name = "wasm32-unknown-emscripten",
        target_cpu = "wasm32",
        target_libc = "musl",
        compiler = "emscripten",
        abi_version = "emscripten",
        abi_libc_version = "emscripten",
        tool_paths = tool_paths,
        cxx_builtin_include_directories = [
            _EMSCRIPTEN_SYSROOT + "/include/c++/v1",
            _EMSCRIPTEN_SYSROOT + "/include/compat",
            _EMSCRIPTEN_SYSROOT + "/include",
            _EMSCRIPTEN_CLANG_INCLUDE,
        ],
        builtin_sysroot = _EMSCRIPTEN_SYSROOT,
    )

local_emscripten_cc_toolchain_config = rule(
    implementation = _impl,
    attrs = {},
    provides = [CcToolchainConfigInfo],
)
