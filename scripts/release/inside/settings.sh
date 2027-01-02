# Sourced by the scripts of candidate.sh that work in a container: uv keeps everything in the folder /work.
export HOME=/work/home TMPDIR=/work/tmp PATH=/tools:$PATH
export UV_CACHE_DIR=/work/uv-cache UV_PYTHON_INSTALL_DIR=/work/pythons UV_NO_PROGRESS=1
mkdir -p "$HOME" "$TMPDIR"
