#!/usr/bin/env bash
# Build native Linux aarch64 C++ helper binaries required by Spinal Cord Toolbox:
#   - isct_antsRegistration, isct_antsApplyTransforms,
#     isct_antsSliceRegularizedRegistration, isct_ComposeMultiTransform (ANTs)
#   - isct_dice_coefficient (spinalcordtoolbox-dev)
set -euo pipefail

SCT_DIR="${1:?SCT_DIR required}"
ANTS_TARBALL="${2:?ANTS_TARBALL required}"
SCT_DEV_TARBALL="${3:?SCT_DEV_TARBALL required}"
BUILD_JOBS="${4:-2}"

CXX_ENV="${SCT_DIR}/cxx_env"
BIN_DIR="${SCT_DIR}/bin"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

"${SCT_DIR}/python/bin/conda" create -y -p "${CXX_ENV}" -c conda-forge libitk-devel

ITK_DIR="$(dirname "$(find "${CXX_ENV}" -name ITKConfig.cmake | head -n 1)")"
RPATH="${CXX_ENV}/lib"
LINKER_FLAGS="-Wl,-rpath,${RPATH} -Wl,--disable-new-dtags"

mkdir -p "${BIN_DIR}"

# 1. Extract spinalcordtoolbox-dev and build isct_dice_coefficient
mkdir -p "${WORK_DIR}/sct-dev"
tar -xzf "${SCT_DEV_TARBALL}" --strip-components=1 -C "${WORK_DIR}/sct-dev"

cat > "${WORK_DIR}/sct-dev/dev/isct_dice_coefficient/CMakeLists.txt" <<'EOF'
cmake_minimum_required(VERSION 3.16)
project(isct_dice_coefficient)
set(CMAKE_CXX_STANDARD 17)
find_package(ITK REQUIRED)
include(${ITK_USE_FILE})
add_executable(isct_dice_coefficient main.cpp)
target_link_libraries(isct_dice_coefficient ${ITK_LIBRARIES})
EOF

cmake -S "${WORK_DIR}/sct-dev/dev/isct_dice_coefficient" -B "${WORK_DIR}/build-dice" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH="${CXX_ENV}" \
  -DITK_DIR="${ITK_DIR}" \
  -DCMAKE_INSTALL_RPATH="${RPATH}" \
  -DCMAKE_BUILD_WITH_INSTALL_RPATH=ON \
  -DCMAKE_EXE_LINKER_FLAGS="${LINKER_FLAGS}"
cmake --build "${WORK_DIR}/build-dice" --parallel "${BUILD_JOBS}"
install -m 755 "${WORK_DIR}/build-dice/isct_dice_coefficient" "${BIN_DIR}/isct_dice_coefficient"

# 2. Extract ANTs and build only the 4 executables SCT invokes
mkdir -p "${WORK_DIR}/ants"
tar -xzf "${ANTS_TARBALL}" --strip-components=1 -C "${WORK_DIR}/ants"

cmake -S "${WORK_DIR}/ants" -B "${WORK_DIR}/build-ants" -G Ninja \
  -DANTS_SUPERBUILD=OFF \
  -DUSE_SYSTEM_ITK=ON \
  -DCMAKE_PREFIX_PATH="${CXX_ENV}" \
  -DCMAKE_INSTALL_PREFIX="${CXX_ENV}" \
  -DCMAKE_INSTALL_LIBDIR=lib \
  -DITK_DIR="${ITK_DIR}" \
  -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_TESTING=OFF \
  -DBUILD_SHARED_LIBS=OFF \
  -DBUILD_ALL_ANTS_APPS=OFF \
  -DANTS_BUILD_ComposeMultiTransform=ON \
  -DANTS_BUILD_antsSliceRegularizedRegistration=ON \
  -DCMAKE_INSTALL_RPATH="${RPATH}" \
  -DCMAKE_BUILD_WITH_INSTALL_RPATH=ON \
  -DCMAKE_EXE_LINKER_FLAGS="${LINKER_FLAGS}"
cmake --build "${WORK_DIR}/build-ants" \
  --target antsRegistration antsApplyTransforms antsSliceRegularizedRegistration ComposeMultiTransform \
  --parallel "${BUILD_JOBS}"

for tool in antsRegistration antsApplyTransforms antsSliceRegularizedRegistration ComposeMultiTransform; do
  install -m 755 "${WORK_DIR}/build-ants/Examples/${tool}" "${BIN_DIR}/isct_${tool}"
done

# Drop build-only headers and CMake files from the runtime library prefix.
rm -rf "${CXX_ENV}/include" "${CXX_ENV}/lib/cmake" "${SCT_DIR}/python/pkgs"

# Verify all compiled binaries resolve their shared libraries via RPATH.
for bin in isct_dice_coefficient isct_antsRegistration isct_antsApplyTransforms isct_antsSliceRegularizedRegistration isct_ComposeMultiTransform; do
  if ldd "${BIN_DIR}/${bin}" | grep -q "not found"; then
    echo "Missing shared library in ${BIN_DIR}/${bin}:" >&2
    ldd "${BIN_DIR}/${bin}" >&2
    exit 1
  fi
done
"${BIN_DIR}/isct_antsRegistration" --version
"${BIN_DIR}/isct_antsApplyTransforms" --help >/dev/null
"${BIN_DIR}/isct_antsSliceRegularizedRegistration" --help >/dev/null
("${BIN_DIR}/isct_ComposeMultiTransform" 2>&1 || true) | grep -qi "Usage"
("${BIN_DIR}/isct_dice_coefficient" 2>&1 || true) | grep -qi "Usage"
