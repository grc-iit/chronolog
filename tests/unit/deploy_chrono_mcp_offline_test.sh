#!/usr/bin/env bash
# Offline checks for the chronolog-mcp install hook. No package download.
# A stub uv fails the test if the default path calls it, and returns a
# controlled error for --with-mcp. The real PyPI download stays in
# deploy_chrono_mcp_install_test.sh.
set -uo pipefail

repo_root=${1:?repository root required}
installer="$repo_root/tools/deploy/install_chrono_mcp.sh"
source_dir="$repo_root/plugins/chrono-mcp"
standalone="$repo_root/tests/unit/deploy_chrono_mcp_install_test.sh"
fixture=$(mktemp -d "${TMPDIR:-/tmp}/chronolog-mcp-offline.XXXXXX") || exit 1
trap 'rm -rf -- "$fixture"' EXIT

failures=0
passes=0
pass() {
    echo "PASS: $1"
    passes=$((passes + 1))
}
fail() {
    echo "FAIL: $1" >&2
    failures=$((failures + 1))
}

if [[ ! -x "$installer" ]]; then
    fail "missing installer $installer"
    echo "deploy_chrono_mcp_offline_test: ${passes} passed, ${failures} failed"
    exit 1
fi

unset CHRONOLOG_MCP

# Interpreter stub so this offline test does not depend on any host Python.
python_log="$fixture/python-invocations.log"
: >"$python_log"
python_stub="$fixture/python-stub.sh"
cat > "$python_stub" << EOF
#!/bin/bash
printf '%s\n' "\$*" >> $(printf '%q' "$python_log")
if [[ "\${1:-}" == "-c" ]]; then
    printf '%s\n' "\$0"
fi
exit 0
EOF
chmod 755 "$python_stub"

# --- the download test exits immediately when mktemp fails -----------------------
# Print a path inside $fixture while exiting 1, and shadow uv (plus HOME so
# ~/.local/bin/uv cannot be found). If a regression ignores mktemp's failure,
# it stays inside $fixture and cannot write under / or reach PyPI.
mktemp_bin="$fixture/mktemp-bin"
mktemp_leak="$fixture/mktemp-leak"
mktemp_home="$fixture/mktemp-home"
mktemp_uv_log="$fixture/mktemp-uv.log"
mkdir -p "$mktemp_bin" "$mktemp_home"
: >"$mktemp_uv_log"
cat > "$mktemp_bin/mktemp" << EOF
#!/bin/bash
echo "mktemp-stub-failed" >&2
printf '%s\n' $(printf '%q' "$mktemp_leak")
exit 1
EOF
chmod 755 "$mktemp_bin/mktemp"
cat > "$mktemp_bin/uv" << EOF
#!/bin/bash
printf '%s\n' "\$*" >> $(printf '%q' "$mktemp_uv_log")
echo "uv-stub-blocked" >&2
exit 23
EOF
chmod 755 "$mktemp_bin/uv"
mktemp_out="$fixture/mktemp.out"
mktemp_code=0
HOME="$mktemp_home" \
    PATH="$mktemp_bin:$PATH" \
    UV_OFFLINE=1 \
    UV_CACHE_DIR="$fixture/mktemp-empty-uv-cache" \
    CHRONOLOG_MCP_TEST_PYTHON="$python_stub" \
    bash "$standalone" "$repo_root" >"$mktemp_out" 2>&1 || mktemp_code=$?
if [[ "$mktemp_code" -ne 0 ]] && ! grep -q '^PASS:' "$mktemp_out"; then
    pass "download test exits immediately when mktemp fails"
else
    fail "download test continued after mktemp failed (exit ${mktemp_code})"
    cat "$mktemp_out" >&2
fi
if [[ -e "$mktemp_leak" || -s "$mktemp_uv_log" ]]; then
    fail "failed mktemp continued into fixture or invoked uv"
    cat "$mktemp_uv_log" >&2
else
    pass "failed mktemp wrote nothing and did not invoke uv"
fi

# --- launcher-only install does not need or run Python ---------------------------
nospack="$fixture/nospack"
mkdir -p "$nospack/tools/deploy" "$fixture/nospack-prefix/lib" "$fixture/nospack-prefix/conf"
cp "$installer" "$nospack/tools/deploy/install_chrono_mcp.sh"
chmod 755 "$nospack/tools/deploy/install_chrono_mcp.sh"
nospack_log="$fixture/nospack.log"
if bash "$nospack/tools/deploy/install_chrono_mcp.sh" \
    --prefix "$fixture/nospack-prefix" \
    --source "$source_dir" \
    >"$nospack_log" 2>&1
then
    pass "launcher-only install succeeds without a Spack view Python"
else
    fail "launcher-only install required a Spack view Python"
    cat "$nospack_log" >&2
fi
if [[ -x "$fixture/nospack-prefix/bin/chronolog-mcp" && ! -d "$fixture/nospack-prefix/venv" ]]; then
    pass "launcher-only install wrote the launcher and no venv"
else
    fail "launcher-only install did not write only the launcher"
fi
if [[ ! -s "$python_log" ]]; then
    pass "launcher-only install did not run Python"
else
    fail "launcher-only install ran Python"
    cat "$python_log" >&2
fi

nospack_opt_log="$fixture/nospack-opt.log"
nospack_opt_code=0
bash "$nospack/tools/deploy/install_chrono_mcp.sh" \
    --prefix "$fixture/nospack-opt" \
    --source "$source_dir" \
    --with-mcp \
    >"$nospack_opt_log" 2>&1 || nospack_opt_code=$?
if [[ "$nospack_opt_code" -ne 0 ]] && grep -q "Spack view Python is missing" "$nospack_opt_log"; then
    pass "opt-in install still requires the Spack view Python"
else
    fail "opt-in install did not report a missing Spack view Python"
    cat "$nospack_opt_log" >&2
fi

# --- relative --python is anchored to install-time cwd without running it --------
rel_cwd="$fixture/rel-cwd"
rel_prefix="$fixture/rel-prefix/chronolog"
mkdir -p "$rel_cwd" "$rel_prefix/lib" "$rel_prefix/conf"
rel_install_log="$fixture/rel-install.log"
if (
    cd "$rel_cwd"
    bash "$installer" \
        --prefix "$rel_prefix" \
        --source "$source_dir" \
        --python "missing-view/bin/python3"
) >"$rel_install_log" 2>&1
then
    pass "launcher-only install accepts a non-existent relative --python"
else
    fail "launcher-only install rejected a non-existent relative --python"
    cat "$rel_install_log" >&2
fi

mkdir -p "$rel_cwd/missing-view/bin" "$rel_prefix/venv/bin"
printf 'complete\n' > "$rel_prefix/venv/.chronolog-mcp-complete"
cat > "$rel_prefix/venv/bin/python" << EOF
#!/bin/bash
echo "$rel_prefix/venv/site"
EOF
chmod 755 "$rel_prefix/venv/bin/python"
rel_py_log="$fixture/rel-py.log"
: >"$rel_py_log"
cat > "$rel_cwd/missing-view/bin/python3" << EOF
#!/bin/bash
printf '%s\n' "\$*" "work-dir=\${CHRONOLOG_WORK_DIR:-}" >> $(printf '%q' "$rel_py_log")
exit 0
EOF
chmod 755 "$rel_cwd/missing-view/bin/python3"

rel_run_log="$fixture/rel-run.log"
rel_run_code=0
(
    cd "$rel_prefix"
    bash bin/chronolog-mcp --help
) >"$rel_run_log" 2>&1 || rel_run_code=$?
if [[ "$rel_run_code" -eq 0 ]] && grep -q -- "-m chronomcp.server --help" "$rel_py_log"; then
    pass "launcher with relative --python runs from a different working directory"
else
    fail "launcher with relative --python failed from install prefix (exit ${rel_run_code})"
    cat "$rel_run_log" >&2
    cat "$rel_py_log" >&2
fi

# --- instance_control acts on the launcher's own install tree unless told otherwise
if grep -Fxq "work-dir=${rel_prefix}" "$rel_py_log"; then
    pass "launcher passes its prefix as CHRONOLOG_WORK_DIR"
else
    fail "launcher did not pass its prefix as CHRONOLOG_WORK_DIR"
    cat "$rel_py_log" >&2
fi
: >"$rel_py_log"
CHRONOLOG_WORK_DIR=/elsewhere bash "$rel_prefix/bin/chronolog-mcp" --help >/dev/null 2>&1
if grep -Fxq "work-dir=/elsewhere" "$rel_py_log"; then
    pass "launcher keeps a CHRONOLOG_WORK_DIR from the environment"
else
    fail "launcher replaced CHRONOLOG_WORK_DIR"
    cat "$rel_py_log" >&2
fi

# --- symlinked component + '..' in --python must not be collapsed lexically ------
sym_real="$fixture/sym-real"
sym_link="$fixture/sym-link"
mkdir -p "$sym_real/sub" "$sym_real/bin" "$sym_link"
ln -s "$sym_real/sub" "$sym_link/entry"
sym_py_log="$fixture/sym-py.log"
: >"$sym_py_log"
cat > "$sym_real/bin/python3" << EOF
#!/bin/bash
printf '%s\n' "\$*" >> $(printf '%q' "$sym_py_log")
exit 0
EOF
chmod 755 "$sym_real/bin/python3"

sym_abs_prefix="$fixture/sym-abs-prefix/chronolog"
mkdir -p "$sym_abs_prefix/lib" "$sym_abs_prefix/conf" "$sym_abs_prefix/venv/bin"
printf 'complete\n' > "$sym_abs_prefix/venv/.chronolog-mcp-complete"
cat > "$sym_abs_prefix/venv/bin/python" << EOF
#!/bin/bash
echo "$sym_abs_prefix/venv/site"
EOF
chmod 755 "$sym_abs_prefix/venv/bin/python"
bash "$installer" \
    --prefix "$sym_abs_prefix" \
    --source "$source_dir" \
    --python "$sym_link/entry/../bin/python3" \
    >"$fixture/sym-abs-install.log" 2>&1
sym_abs_run_code=0
(
    cd "$sym_abs_prefix"
    bash bin/chronolog-mcp --abs-check
) >"$fixture/sym-abs-run.log" 2>&1 || sym_abs_run_code=$?
if [[ "$sym_abs_run_code" -eq 0 ]] && grep -q -- "--abs-check" "$sym_py_log"; then
    pass "absolute --python with symlink and '..' is preserved verbatim"
else
    fail "absolute --python with symlink and '..' broke (exit ${sym_abs_run_code})"
    cat "$fixture/sym-abs-run.log" >&2
fi

sym_rel_prefix="$fixture/sym-rel-prefix/chronolog"
mkdir -p "$sym_rel_prefix/lib" "$sym_rel_prefix/conf" "$sym_rel_prefix/venv/bin"
printf 'complete\n' > "$sym_rel_prefix/venv/.chronolog-mcp-complete"
cat > "$sym_rel_prefix/venv/bin/python" << EOF
#!/bin/bash
echo "$sym_rel_prefix/venv/site"
EOF
chmod 755 "$sym_rel_prefix/venv/bin/python"
(
    cd "$sym_link"
    bash "$installer" \
        --prefix "$sym_rel_prefix" \
        --source "$source_dir" \
        --python "entry/../bin/python3"
) >"$fixture/sym-rel-install.log" 2>&1
sym_rel_run_code=0
(
    cd "$sym_rel_prefix"
    bash bin/chronolog-mcp --rel-check
) >"$fixture/sym-rel-run.log" 2>&1 || sym_rel_run_code=$?
if [[ "$sym_rel_run_code" -eq 0 ]] && grep -q -- "--rel-check" "$sym_py_log"; then
    pass "relative --python with symlink and '..' is anchored without lexical collapse"
else
    fail "relative --python with symlink and '..' broke (exit ${sym_rel_run_code})"
    cat "$fixture/sym-rel-run.log" >&2
fi

# --- CDPATH must not break directory discovery -----------------------------------
cdpath_deploy_out="$fixture/cdpath-deploy-help.txt"
(
    cd "$repo_root"
    CDPATH=. bash tools/deploy/local_single_user_deploy.sh --help
) >"$cdpath_deploy_out" 2>&1 || true
if ! grep -q "realpath:" "$cdpath_deploy_out" && grep -q -- "--with-mcp" "$cdpath_deploy_out"; then
    pass "local_single_user_deploy.sh discovers repo root with CDPATH set"
else
    fail "local_single_user_deploy.sh failed repo discovery with CDPATH set"
    cat "$cdpath_deploy_out" >&2
fi

cdpath_install_out="$fixture/cdpath-install-help.txt"
(
    cd "$repo_root"
    CDPATH=. bash tools/deploy/install.sh --help
) >"$cdpath_install_out" 2>&1 || true
if ! grep -q "realpath:" "$cdpath_install_out" && grep -q -- "--with-mcp" "$cdpath_install_out"; then
    pass "install.sh discovers repo root with CDPATH set"
else
    fail "install.sh failed repo discovery with CDPATH set"
    cat "$cdpath_install_out" >&2
fi

cdpath_prefix="$fixture/cdpath/chronolog"
mkdir -p "$cdpath_prefix/lib" "$cdpath_prefix/conf"
cdpath_log="$fixture/cdpath-install.log"
if (
    cd "$repo_root"
    CDPATH=. bash tools/deploy/install_chrono_mcp.sh \
        --prefix "$cdpath_prefix" \
        --source "plugins/chrono-mcp" \
        --python "$python_stub"
) >"$cdpath_log" 2>&1
then
    pass "installer discovers its directory with CDPATH set"
else
    fail "installer failed with CDPATH set"
    cat "$cdpath_log" >&2
fi
if [[ -s "$python_log" ]]; then
    fail "launcher-only install with CDPATH ran Python"
    cat "$python_log" >&2
else
    pass "launcher-only install with CDPATH did not run Python"
fi

mkdir -p "$cdpath_prefix/venv/bin"
printf 'complete\n' > "$cdpath_prefix/venv/.chronolog-mcp-complete"
site_log="$fixture/site-invocations.log"
: >"$site_log"
cat > "$cdpath_prefix/venv/bin/python" << EOF
#!/bin/bash
printf '%s\n' "\$*" >> $(printf '%q' "$site_log")
echo "$cdpath_prefix/venv/site"
EOF
chmod 755 "$cdpath_prefix/venv/bin/python"
cdpath_msg="$fixture/cdpath-launcher.txt"
cdpath_code=0
(
    cd "$cdpath_prefix"
    CDPATH=. bash bin/chronolog-mcp --help
) >"$cdpath_msg" 2>&1 || cdpath_code=$?
if grep -q "MCP dependencies are not installed" "$cdpath_msg"; then
    fail "CDPATH made a complete install look unfinished"
    cat "$cdpath_msg" >&2
elif [[ "$cdpath_code" -eq 0 ]] && grep -q -- "-c" "$site_log"; then
    pass "launcher discovers its prefix with CDPATH set"
else
    fail "launcher with CDPATH did not reach the venv Python (exit ${cdpath_code})"
    cat "$cdpath_msg" >&2
    cat "$site_log" >&2
fi

# --- stub uv: default must not call it; opt-in gets a controlled error ----------
stub_bin="$fixture/stub-bin"
mkdir -p "$stub_bin"
uv_log="$fixture/uv-invocations.log"
: >"$uv_log"
cat > "$stub_bin/uv" << EOF
#!/bin/bash
printf '%s\n' "\$*" >> $(printf '%q' "$uv_log")
if [[ -n "\${UV_PROJECT_ENVIRONMENT:-}" ]]; then
    mkdir -p "\${UV_PROJECT_ENVIRONMENT}/bin"
    cat > "\${UV_PROJECT_ENVIRONMENT}/bin/python" << 'PY'
#!/bin/bash
echo STUB_PYTHON_RAN >&2
exit 99
PY
    chmod 755 "\${UV_PROJECT_ENVIRONMENT}/bin/python"
fi
exit 23
EOF
chmod 755 "$stub_bin/uv"

stub_prefix="$fixture/stub/chronolog"
mkdir -p "$stub_prefix/lib" "$stub_prefix/conf"
stub_default_log="$fixture/stub-default.log"
if PATH="$stub_bin:$PATH" bash "$installer" \
    --prefix "$stub_prefix" \
    --source "$source_dir" \
    --python "$python_stub" \
    >"$stub_default_log" 2>&1
then
    pass "default install exits 0 with a stub uv on PATH"
else
    fail "default install failed with a stub uv on PATH"
    cat "$stub_default_log" >&2
fi
if [[ ! -s "$uv_log" ]]; then
    pass "default install did not call uv"
else
    fail "default install called uv"
    cat "$uv_log" >&2
fi

stub_opt_log="$fixture/stub-opt.log"
stub_opt_code=0
PATH="$stub_bin:$PATH" bash "$installer" \
    --prefix "$stub_prefix" \
    --source "$source_dir" \
    --python "$python_stub" \
    --with-mcp \
    >"$stub_opt_log" 2>&1 || stub_opt_code=$?
if [[ "$stub_opt_code" -ne 0 ]] && grep -q '^sync ' "$uv_log"; then
    pass "opt-in install calls uv and returns its error"
else
    fail "opt-in install did not surface the stub uv error (exit ${stub_opt_code})"
    cat "$uv_log" >&2
    cat "$stub_opt_log" >&2
fi
if grep -q "needs network access to PyPI" "$stub_opt_log" \
    && grep -q "does not skip this" "$stub_opt_log"
then
    pass "opt-in stub uv failure prints the network message"
else
    fail "opt-in stub uv failure missed the network message"
    cat "$stub_opt_log" >&2
fi
if [[ -f "$stub_prefix/venv/.chronolog-mcp-complete" ]]; then
    fail "failed opt-in install wrote the completion marker"
else
    pass "failed opt-in install left no completion marker"
fi
if [[ -x "$stub_prefix/venv/bin/python" ]]; then
    pass "failed opt-in install left the partial venv python"
else
    fail "stub uv did not leave a partial venv python"
fi
stub_msg="$fixture/stub-launcher.txt"
stub_code=0
env -u CHRONOLOG_CLIENT_CONF "$stub_prefix/bin/chronolog-mcp" --help >"$stub_msg" 2>&1 || stub_code=$?
stub_lines=$(grep -c . "$stub_msg" || true)
if [[ "$stub_code" -ne 0 && "$stub_lines" -eq 1 ]] \
    && grep -q -- "--with-mcp" "$stub_msg" \
    && ! grep -q "STUB_PYTHON_RAN" "$stub_msg"
then
    pass "launcher with a partial venv prints one reinstall line"
else
    fail "launcher with a partial venv printed ${stub_lines} lines, exit ${stub_code}"
    cat "$stub_msg" >&2
fi

fresh_opt="$fixture/fresh-opt/chronolog"
mkdir -p "$fresh_opt"
fresh_log="$fixture/fresh-opt.log"
fresh_code=0
PATH="$stub_bin:$PATH" bash "$installer" \
    --prefix "$fresh_opt" \
    --source "$source_dir" \
    --python "$python_stub" \
    --with-mcp \
    >"$fresh_log" 2>&1 || fresh_code=$?
if [[ "$fresh_code" -ne 0 && ! -e "$fresh_opt/bin/chronolog-mcp" ]]; then
    pass "failed opt-in install on a fresh prefix writes no launcher"
else
    fail "failed opt-in install on a fresh prefix wrote a launcher (exit ${fresh_code})"
fi

echo "deploy_chrono_mcp_offline_test: ${passes} passed, ${failures} failed"
if [[ "$failures" -ne 0 ]]; then
    exit 1
fi
