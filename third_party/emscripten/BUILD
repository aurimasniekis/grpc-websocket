load(":emscripten_cc_toolchain_config.bzl", "local_emscripten_cc_toolchain_config")

licenses(["notice"])

package(default_visibility = ["//visibility:public"])

exports_files([
    "emsdk_select_fix.patch",
    "emcc.sh",
    "emcc_link.sh",
    "emar.sh",
])

local_emscripten_cc_toolchain_config(
    name = "local_wasm_config",
)

filegroup(
    name = "all_files",
    srcs = [
        "emcc.sh",
        "emcc_link.sh",
        "emar.sh",
    ],
)

cc_toolchain(
    name = "cc-compiler-wasm-local",
    all_files = ":all_files",
    ar_files = ":all_files",
    as_files = ":all_files",
    compiler_files = ":all_files",
    dwp_files = ":all_files",
    linker_files = ":all_files",
    objcopy_files = ":all_files",
    strip_files = ":all_files",
    toolchain_config = ":local_wasm_config",
    toolchain_identifier = "local-emscripten-wasm32",
)

toolchain(
    name = "cc-toolchain-wasm-local",
    target_compatible_with = ["@platforms//cpu:wasm32"],
    toolchain = ":cc-compiler-wasm-local",
    toolchain_type = "@bazel_tools//tools/cpp:toolchain_type",
)
