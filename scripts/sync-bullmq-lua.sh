#!/usr/bin/env bash
set -euo pipefail

# Synchronizes official unmodified open-source BullMQ Lua scripts (commands + includes)
# into oxmq-core/src/main/resources/lua/ while keeping OxMQ's Apache 2.0 extension scripts
# cleanly isolated in oxmq-core/src/main/resources/lua/extensions/.
#
# Usage:
#   ./scripts/sync-bullmq-lua.sh [bullmq-version]   # e.g. 6.7.16
#   ./scripts/sync-bullmq-lua.sh --verify           # verify local files match BULLMQ_VERSION byte-for-byte

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
LUA_DIR="${REPO_ROOT}/oxmq-core/src/main/resources/lua"
VERSION_FILE="${LUA_DIR}/BULLMQ_VERSION"

VERIFY_ONLY=false
if [[ "${1:-}" == "--verify" ]]; then
  VERIFY_ONLY=true
  BULLMQ_VERSION="$(tr -d '[:space:]' < "${VERSION_FILE}")"
else
  BULLMQ_VERSION="${1:-$(tr -d '[:space:]' < "${VERSION_FILE}")}"
fi

if [[ -z "${BULLMQ_VERSION}" ]]; then
  echo "ERROR: BullMQ version could not be determined." >&2
  exit 1
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

TARBALL_URL="https://registry.npmjs.org/bullmq/-/bullmq-${BULLMQ_VERSION}.tgz"
echo "Fetching official bullmq@${BULLMQ_VERSION} from ${TARBALL_URL} ..."
curl -fsSL "${TARBALL_URL}" | tar -xz -C "${TMP_DIR}"

UPSTREAM_DIR="${TMP_DIR}/package/dist/cjs/commands"
if [[ ! -d "${UPSTREAM_DIR}" ]]; then
  echo "ERROR: Expected directory ${UPSTREAM_DIR} not found in bullmq@${BULLMQ_VERSION}." >&2
  exit 1
fi

if [[ "${VERIFY_ONLY}" == true ]]; then
  echo "Verifying local Lua scripts against bullmq@${BULLMQ_VERSION} (byte-for-byte)..."
  FAILED=0
  for src in "${UPSTREAM_DIR}"/*.lua; do
    name="$(basename "${src}")"
    dst="${LUA_DIR}/${name}"
    if [[ ! -f "${dst}" ]]; then
      echo "MISSING: ${name}" >&2
      FAILED=1
    elif ! cmp -s "${src}" "${dst}"; then
      echo "MODIFIED: ${name}" >&2
      FAILED=1
    fi
  done
  for src in "${UPSTREAM_DIR}"/includes/*.lua; do
    name="$(basename "${src}")"
    dst="${LUA_DIR}/includes/${name}"
    if [[ ! -f "${dst}" ]]; then
      echo "MISSING: includes/${name}" >&2
      FAILED=1
    elif ! cmp -s "${src}" "${dst}"; then
      echo "MODIFIED: includes/${name}" >&2
      FAILED=1
    fi
  done
  for dst in "${LUA_DIR}"/*.lua; do
    name="$(basename "${dst}")"
    if [[ ! -f "${UPSTREAM_DIR}/${name}" ]]; then
      echo "EXTRA UPSTREAM-ROOT FILE: ${name}" >&2
      FAILED=1
    fi
  done
  for dst in "${LUA_DIR}"/includes/*.lua; do
    name="$(basename "${dst}")"
    if [[ ! -f "${UPSTREAM_DIR}/includes/${name}" ]]; then
      echo "EXTRA INCLUDE FILE: includes/${name}" >&2
      FAILED=1
    fi
  done
  if [[ "${FAILED}" -ne 0 ]]; then
    echo "FAIL: Upstream BullMQ Lua verification failed." >&2
    exit 1
  fi
  CMD_COUNT=$(find "${LUA_DIR}" -maxdepth 1 -name '*.lua' | wc -l | tr -d ' ')
  INC_COUNT=$(find "${LUA_DIR}/includes" -maxdepth 1 -name '*.lua' | wc -l | tr -d ' ')
  echo "PASS: ${CMD_COUNT} command scripts and ${INC_COUNT} include scripts match bullmq@${BULLMQ_VERSION} byte-for-byte."
  exit 0
fi

# Clean previous upstream command & include scripts (never touch extensions/)
rm -f "${LUA_DIR}"/*.lua
rm -rf "${LUA_DIR}/includes"
mkdir -p "${LUA_DIR}/includes"

cp "${UPSTREAM_DIR}"/*.lua "${LUA_DIR}/"
cp "${UPSTREAM_DIR}"/includes/*.lua "${LUA_DIR}/includes/"
printf '%s\n' "${BULLMQ_VERSION}" > "${VERSION_FILE}"

# Record SHA-256 manifest for offline integrity verification in tests
if command -v sha256sum >/dev/null 2>&1; then
  SHA256_CMD=(sha256sum)
else
  SHA256_CMD=(shasum -a 256)
fi

(
  cd "${LUA_DIR}"
  LC_ALL=C find . -maxdepth 2 -not -path './extensions/*' \( -path './*.lua' -o -path './includes/*.lua' \) -print \
    | sed 's|^\./||' | sort | xargs "${SHA256_CMD[@]}"
) > "${LUA_DIR}/BULLMQ_LUA_SHA256SUMS"

CMD_COUNT=$(find "${LUA_DIR}" -maxdepth 1 -name '*.lua' | wc -l | tr -d ' ')
INC_COUNT=$(find "${LUA_DIR}/includes" -maxdepth 1 -name '*.lua' | wc -l | tr -d ' ')
echo "Synced ${CMD_COUNT} unmodified command scripts and ${INC_COUNT} include scripts from bullmq@${BULLMQ_VERSION}."
