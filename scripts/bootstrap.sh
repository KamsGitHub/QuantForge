#!/usr/bin/env bash
# Bootstrap a self-contained local toolchain without sudo:
#   .tools/bin/uv     pinned uv binary (dependency manager / lockfile)
#   .tools/jre        pinned Temurin 17 JRE (required by PySpark local mode)
#   .venv             Python environment synced from uv.lock
#   Delta Lake jars   installed into the venv's pyspark/jars directory
#
# Every download is verified against a pinned SHA-256 checksum.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TOOLS="${ROOT}/.tools"
mkdir -p "${TOOLS}/bin" "${TOOLS}/downloads"

UV_VERSION="0.13.10"
UV_SHA256="bf65ac1a0af10f92c522d91ac096c7c0a39657647b155577e7836c2cbbb4526c"
UV_URL="https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/uv-x86_64-unknown-linux-gnu.tar.gz"

JRE_RELEASE="jdk-17.0.21.1+2"
JRE_SHA256="5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009"
JRE_URL="https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz"

if [[ "$(uname -s)-$(uname -m)" != "Linux-x86_64" ]]; then
  echo "bootstrap.sh currently pins Linux x86_64 artifacts only; install Java 17 and uv manually." >&2
  exit 1
fi

fetch() {  # fetch <url> <dest> <sha256>
  local url="$1" dest="$2" sha="$3"
  if [[ ! -f "${dest}" ]] || ! echo "${sha}  ${dest}" | sha256sum -c --quiet - 2>/dev/null; then
    echo "Downloading ${url}"
    curl -fsSL "${url}" -o "${dest}.part"
    echo "${sha}  ${dest}.part" | sha256sum -c --quiet -
    mv "${dest}.part" "${dest}"
  fi
}

# --- uv ---------------------------------------------------------------------
if [[ ! -x "${TOOLS}/bin/uv" ]] || [[ "$("${TOOLS}/bin/uv" --version | awk '{print $2}')" != "${UV_VERSION}" ]]; then
  fetch "${UV_URL}" "${TOOLS}/downloads/uv.tar.gz" "${UV_SHA256}"
  tar -xzf "${TOOLS}/downloads/uv.tar.gz" -C "${TOOLS}/downloads"
  install -m 0755 "${TOOLS}/downloads/uv-x86_64-unknown-linux-gnu/uv" "${TOOLS}/bin/uv"
fi

# --- Java runtime -------------------------------------------------------------
if [[ ! -f "${TOOLS}/jre/RELEASE" ]] || ! grep -q "JAVA_RUNTIME_VERSION=\"17.0.21.1+2\"" "${TOOLS}/jre/RELEASE"; then
  fetch "${JRE_URL}" "${TOOLS}/downloads/jre.tar.gz" "${JRE_SHA256}"
  rm -rf "${TOOLS}/jre" && mkdir -p "${TOOLS}/jre"
  tar -xzf "${TOOLS}/downloads/jre.tar.gz" -C "${TOOLS}/jre" --strip-components=1
fi
echo "Java: $("${TOOLS}/jre/bin/java" -version 2>&1 | head -1) (${JRE_RELEASE})"

# --- Python environment -------------------------------------------------------
cd "${ROOT}"
"${TOOLS}/bin/uv" sync --frozen --all-groups

# --- Delta Lake jars ------------------------------------------------------------
JAVA_HOME="${TOOLS}/jre" "${ROOT}/.venv/bin/python" "${ROOT}/scripts/install_delta_jars.py"

echo
echo "Bootstrap complete. Activate the toolchain with:  source scripts/env.sh"
