#!/bin/bash
# Install the ChronoLog MCP server into an install prefix.
#
# py_chronolog_client is the pybind module CMake installs into <prefix>/lib.
# The mcp package is not in the Spack environment. This step always writes
# <prefix>/bin/chronolog-mcp. It creates <prefix>/venv from
# plugins/chrono-mcp/uv.lock only with --with-mcp or
# CHRONOLOG_MCP=1. That download needs network access. A failed download
# exits non-zero and does not write the launcher. Without the flag the
# launcher is still installed, Python is not required, and no network call
# is made.
#
# An opt-in install reinstalls the chronolog-mcp package itself. uv's wheel
# cache does not notice edits to existing Python sources when the project
# version is unchanged, so a later install would otherwise keep the old
# server. The completion marker venv/.chronolog-mcp-complete is removed
# before that sync and written after the launcher, so a partial venv is not
# treated as a finished install.
#
# The launcher execs the Spack view Python (or --python), puts <prefix>/lib
# and the venv site-packages on PYTHONPATH, and puts <prefix>/lib on
# LD_LIBRARY_PATH. When CHRONOLOG_CLIENT_CONF is unset it defaults to
# <prefix>/conf/default-chrono-client-conf.json.

set -euo pipefail
# cd prints a CDPATH match on stdout, which would corrupt command substitutions.
CDPATH=

repo_root="$(realpath "$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null && pwd)/../../")"
prefix=""
source_dir=""
python_arg=""
with_mcp=false
complete_name=".chronolog-mcp-complete"
expected_mcp_version="2.3.0"

usage() {
    echo "Usage: $0 --prefix <chronolog-root> --source <plugins/chrono-mcp> [--python <interpreter>] [--with-mcp]" >&2
    echo "CHRONOLOG_MCP=1 also installs MCP dependencies." >&2
    exit 2
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --prefix)
            prefix=$(realpath -m "$2")
            shift 2
            ;;
        --source)
            source_dir=$(realpath "$2")
            shift 2
            ;;
        --python)
            python_arg=$2
            shift 2
            ;;
        --with-mcp)
            with_mcp=true
            shift
            ;;
        -h|--help)
            usage
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage
            ;;
    esac
done

if [[ -z "$prefix" || -z "$source_dir" ]]; then
    usage
fi
if [[ "${CHRONOLOG_MCP:-}" == "1" ]]; then
    with_mcp=true
fi
if [[ "$with_mcp" == true ]]; then
    if [[ ! -f "$source_dir/pyproject.toml" || ! -f "$source_dir/uv.lock" ]]; then
        echo "chronolog-mcp was not installed: ${source_dir} has no pyproject.toml and uv.lock. The install step does not skip this." >&2
        exit 1
    fi
fi

# Record the interpreter the launcher will exec. Keep an absolute --python as
# given and anchor a relative one to the physical install-time working
# directory without collapsing '..' lexically, requiring Python to exist,
# resolving symlinks, or running it unless building the venv.
if [[ -n "$python_arg" ]]; then
    if [[ "$python_arg" == /* ]]; then
        PYTHON=$python_arg
    else
        cwd=$(pwd -P)
        PYTHON="${cwd%/}/${python_arg}"
    fi
else
    PYTHON="${repo_root}/.spack-env/view/bin/python3"
fi

if [[ "$with_mcp" == true ]]; then
    if [[ ! -x "$PYTHON" ]]; then
        if [[ -n "$python_arg" ]]; then
            echo "chronolog-mcp was not installed: Python interpreter is not executable: ${python_arg}. The install step does not skip this." >&2
        else
            echo "chronolog-mcp was not installed: the Spack view Python is missing at ${PYTHON}. The install step does not skip this." >&2
        fi
        exit 1
    fi
    PYTHON=$(realpath "$PYTHON")
    resolved=$("$PYTHON" -c 'import os, sys; print(os.path.realpath(sys.executable))')
    case "$resolved" in
        *miniconda*|*anaconda*|*"/conda/"*)
            echo "chronolog-mcp was not installed: Spack view Python resolved to Conda (${resolved}). The install step does not skip this." >&2
            exit 1
            ;;
    esac

    uv_bin=""
    if command -v uv >/dev/null 2>&1; then
        uv_bin=$(command -v uv)
    elif [[ -x "${HOME}/.local/bin/uv" ]]; then
        uv_bin="${HOME}/.local/bin/uv"
    else
        echo "chronolog-mcp was not installed: uv is required to install mcp ${expected_mcp_version} from plugins/chrono-mcp/uv.lock and was not found on PATH or in ${HOME}/.local/bin. The install step does not skip this." >&2
        exit 1
    fi

    mkdir -p "$prefix"
    export UV_PROJECT_ENVIRONMENT="${prefix}/venv"
    # Copy packages into the prefix. A hardlink into the uv cache would break
    # the install tree if that cache is removed.
    export UV_LINK_MODE=copy
    # Drop the marker before sync. A failed sync can leave venv/bin/python
    # behind; the launcher must not treat that as a finished install.
    rm -f "${prefix}/venv/${complete_name}"

    if ! "$uv_bin" sync \
        --project "$source_dir" \
        --frozen \
        --no-dev \
        --no-editable \
        --python "$PYTHON" \
        --no-managed-python \
        --reinstall-package chronolog-mcp \
        --refresh-package chronolog-mcp
    then
        echo "chronolog-mcp was not installed: downloading the locked packages (mcp ${expected_mcp_version} from plugins/chrono-mcp/uv.lock) needs network access to PyPI. The install step does not skip this." >&2
        exit 1
    fi

    mcp_version=$("${prefix}/venv/bin/python" -c 'import importlib.metadata as metadata; print(metadata.version("mcp"))')
    if [[ "$mcp_version" != "$expected_mcp_version" ]]; then
        echo "chronolog-mcp was not installed: plugins/chrono-mcp/uv.lock should pin mcp ${expected_mcp_version} but the venv has ${mcp_version}. The install step does not skip this." >&2
        exit 1
    fi
fi

mkdir -p "${prefix}/bin"
cat > "${prefix}/bin/chronolog-mcp" << EOF
#!/bin/bash
# Launch the ChronoLog MCP server with the install tree's client module.
# Generated by tools/deploy/install_chrono_mcp.sh. No network access.
set -euo pipefail
# cd prints a CDPATH match on stdout and would corrupt root.
CDPATH=
root="\$(cd "\$(dirname "\${BASH_SOURCE[0]}")/.." >/dev/null && pwd)"
PYTHON=$(printf '%q' "$PYTHON")
if [[ ! -f "\${root}/venv/${complete_name}" ]]; then
    echo "chronolog-mcp: MCP dependencies are not installed. Reinstall with local_single_user_deploy.sh --install --with-mcp" >&2
    exit 1
fi
site=\$("\${root}/venv/bin/python" -c 'import sysconfig; print(sysconfig.get_path("purelib"))')
export PYTHONPATH="\${root}/lib:\${site}\${PYTHONPATH:+:\$PYTHONPATH}"
export LD_LIBRARY_PATH="\${root}/lib\${LD_LIBRARY_PATH:+:\$LD_LIBRARY_PATH}"
if [[ -z "\${CHRONOLOG_CLIENT_CONF:-}" ]]; then
    export CHRONOLOG_CLIENT_CONF="\${root}/conf/default-chrono-client-conf.json"
fi
# The deployment instance_control acts on: this install tree, not another one.
if [[ -z "\${CHRONOLOG_WORK_DIR:-}" ]]; then
    export CHRONOLOG_WORK_DIR="\${root}"
fi
exec "\$PYTHON" -m chronomcp.server "\$@"
EOF
chmod 755 "${prefix}/bin/chronolog-mcp"

if [[ "$with_mcp" == true ]]; then
    # Written last, after the launcher. The launcher treats this file as the
    # proof that uv sync and the version check finished.
    printf 'mcp %s\n' "$mcp_version" > "${prefix}/venv/${complete_name}"
    echo "Installed chronolog-mcp into ${prefix} (mcp ${mcp_version}, python ${PYTHON})."
else
    echo "Installed chronolog-mcp launcher into ${prefix} without MCP dependencies."
fi
