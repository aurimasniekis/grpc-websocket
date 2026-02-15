"""Rule to assemble WASM site: HTML pages + wasm_cc_binary outputs + server."""

def _wasm_site_impl(ctx):
    out = ctx.actions.declare_directory(ctx.label.name)
    all_inputs = []
    cmd_parts = ["mkdir -p " + out.path]

    # Copy wasm_cc_binary outputs (skip generated index.html / local_server.py).
    for target in ctx.attr.wasm_bins:
        for f in target.files.to_list():
            all_inputs.append(f)
            if f.is_directory:
                cmd_parts.append(
                    "for file in {path}/*; do ".format(path = f.path) +
                    "bn=$(basename \"$file\"); " +
                    "case \"$bn\" in index.html|local_server.py) ;; " +
                    "*) cp \"$file\" {out}/;; esac; ".format(out = out.path) +
                    "done",
                )
            else:
                if f.basename not in ("index.html", "local_server.py"):
                    cmd_parts.append("cp {} {}/".format(f.path, out.path))

    # Copy HTML pages (overwrites any same-named files from wasm outputs).
    for f in ctx.files.htmls:
        all_inputs.append(f)
        cmd_parts.append("cp {} {}/".format(f.path, out.path))

    # Copy server script.
    for f in ctx.files.server:
        all_inputs.append(f)
        cmd_parts.append("cp {} {}/".format(f.path, out.path))

    ctx.actions.run_shell(
        inputs = all_inputs,
        outputs = [out],
        command = "\n".join(cmd_parts),
    )
    return [DefaultInfo(files = depset([out]))]

wasm_site = rule(
    implementation = _wasm_site_impl,
    attrs = {
        "htmls": attr.label_list(allow_files = [".html"]),
        "wasm_bins": attr.label_list(),
        "server": attr.label_list(allow_files = [".py"]),
    },
)
