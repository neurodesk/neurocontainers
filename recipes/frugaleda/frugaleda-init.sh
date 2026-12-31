#!/usr/bin/env bash
# First-run per-user bootstrap for FrugalEDA inside a read-only container.
# Seeds ~/.config/FrugalEDA/FrugalEDA.ini, ~/.config/LibrePCB/LibrePCB.ini,
# and ~/LibrePCB-Workspace (with SuperLibre) without overwriting existing files.
set -euo pipefail

FE_ROOT="/opt/frugaleda"
FE_VERSION="1.0.0"
JSIM_VERSION="v2.1"
JOSIM_VERSION="v2.7"

case "$(uname -m)" in
    aarch64|arm64) FE_PLATFORM="ubuntu2404-arm64" ;;
    *)             FE_PLATFORM="ubuntu2404-x64" ;;
esac

[ -n "${HOME:-}" ] && [ -w "${HOME}" ] || exit 0

FE_CONF_DIR="${HOME}/.config/FrugalEDA"
FE_INI="${FE_CONF_DIR}/FrugalEDA.ini"
LP_CONF_DIR="${HOME}/.config/LibrePCB"
LP_INI="${LP_CONF_DIR}/LibrePCB.ini"
WS="${HOME}/LibrePCB-Workspace"
SUPERLIBRE_DEST="${WS}/data/libraries/local/Superconductors.lplib"

if [ ! -f "${LP_INI}" ]; then
    mkdir -p "${LP_CONF_DIR}"
    cat > "${LP_INI}" <<EOF
[workspaces]
most_recently_used=${WS}
EOF
fi

if [ ! -f "${WS}/.librepcb-workspace" ]; then
    mkdir -p "${WS}/data/libraries/local"
    printf '2\n' > "${WS}/data/.librepcb-data"
    touch "${WS}/.librepcb-workspace"
fi

if [ ! -d "${SUPERLIBRE_DEST}" ] && [ -d "${FE_ROOT}/library/Superconductors.lplib" ]; then
    mkdir -p "${WS}/data/libraries/local"
    cp -a "${FE_ROOT}/library/Superconductors.lplib" "${SUPERLIBRE_DEST}"
fi

if [ ! -f "${FE_INI}" ]; then
    mkdir -p "${FE_CONF_DIR}"
    cat > "${FE_INI}" <<EOF
[frugaleda]
root=${FE_ROOT}
version=${FE_VERSION}
platform=${FE_PLATFORM}

[simulators]
jsim=${FE_ROOT}/simulators/JSIM/jsim_n
josim=${FE_ROOT}/simulators/JoSIM/josim-cli
jsim_version=${JSIM_VERSION}
josim_version=${JOSIM_VERSION}

[librepcb]
workspace=${WS}
library=${SUPERLIBRE_DEST}
EOF
fi
