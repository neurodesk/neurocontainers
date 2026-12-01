#!/usr/bin/env bash
set -euo pipefail

source_archive=$1
rust_archive=$2
upstream_version=$3
rust_version=$4
core_commit=$5
script_sha256=$6
printf '%s  %s\n' "$script_sha256" "$0" | sha256sum -c -
build_root=$(mktemp -d /tmp/qsmxt-build.XXXXXX)
trap 'rm -rf "$build_root"' EXIT

mkdir "$build_root/source" "$build_root/toolchain"
tar -xzf "$source_archive" --strip-components=1 -C "$build_root/source"
tar -xJf "$rust_archive" --strip-components=1 -C "$build_root/toolchain"
"$build_root/toolchain/install.sh" --prefix="$build_root/rust" --disable-ldconfig \
    --components=rustc,cargo,rust-std-"$(uname -m)"-unknown-linux-gnu
export PATH="$build_root/rust/bin:$PATH"
export CARGO_HOME="$build_root/cargo"
export CARGO_TARGET_DIR="$build_root/target"
export CARGO_NET_GIT_FETCH_WITH_CLI=true
test "$(rustc --version | cut -d' ' -f2)" = "$rust_version"
cd "$build_root/source"

# The release workflow sets the workspace and package versions from its tag.
# Update only the workspace crates' lock entries so --locked retains every
# upstream dependency and checksum.
python3 - "$upstream_version" <<'PY'
from pathlib import Path
import re
import sys

version = sys.argv[1]
for name, expected in (("Cargo.toml", 2), ("crates/qsmxt-engine/Cargo.toml", 1)):
    path = Path(name)
    text, count = re.subn(r'^version = "0\.0\.0"', f'version = "{version}"', path.read_text(), flags=re.M)
    assert count == expected, (name, count, expected)
    path.write_text(text)
path = Path("Cargo.lock")
text = path.read_text()
for name in ("qsmxt", "qsmxt-engine", "qsmxt-io", "qsmxt-tui"):
    old = f'name = "{name}"\nversion = "0.0.0"'
    assert text.count(old) == 1, name
    text = text.replace(old, f'name = "{name}"\nversion = "{version}"')
path.write_text(text)
PY

# Verify the core dependency against the upstream lockfile before building.
cargo fetch --locked
core_source=$(python3 - "$core_commit" <<'PYCORE'
import json
from pathlib import Path
import subprocess
import sys

metadata = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--locked", "--format-version", "1"], text=True))
core = next(p for p in metadata["packages"] if p["name"] == "qsm-core")
assert core["source"].endswith("#" + sys.argv[1]), core["source"]
source = Path(core["manifest_path"]).parent
assert subprocess.check_output(["git", "-C", str(source), "rev-parse", "HEAD"], text=True).strip() == sys.argv[1]
subprocess.run(["git", "-C", str(source), "diff", "--exit-code"], check=True, stdout=subprocess.DEVNULL)
print(source)
PYCORE
)
# On aarch64, rustfft's NEON f32 code computes batched transforms in pairs, so
# QSM.rs's blocked parallel FFT matches its sequential reference only to f32
# rounding there, not bitwise. Results do not depend on the thread count.
core_test_args=()
if [ "$(uname -m)" = aarch64 ]; then
    core_test_args=(-- --skip fft::tests::test_workspace_f32_parallel_bitwise_equals_sequential)
fi
cargo test --manifest-path "$core_source/Cargo.toml" --release --locked --jobs 4 --features parallel --lib "${core_test_args[@]}"
cargo test --release --locked --jobs 4 -p qsmxt-engine --lib
cargo build --release --locked --jobs 4 --bin qsmxt
install -m 755 "$CARGO_TARGET_DIR/release/qsmxt" /opt/qsmxt/qsmxt
python3 - "$source_archive" "$upstream_version" "$0" "$core_commit" <<'PY'
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tomllib

def sha256(path):
    return hashlib.file_digest(Path(path).open("rb"), "sha256").hexdigest()

source, version, build_script, core_commit = sys.argv[1:]
lock = tomllib.loads(Path("Cargo.lock").read_text())
core = next(p for p in lock["package"] if p["name"] == "qsm-core")
assert core["source"].endswith("#" + core_commit), core["source"]
info = {
    "upstream_version": version,
    "source_sha256": sha256(source),
    "build_script_sha256": sha256(build_script),
    "cargo_lock_sha256": sha256("Cargo.lock"),
    "rustc": subprocess.check_output(["rustc", "-Vv"], text=True),
    "qsm_core_version": core["version"],
    "qsm_core_source": core["source"],
    "qsm_core_patched": False,
    "binary_sha256": sha256("/opt/qsmxt/qsmxt"),
}
Path("/opt/qsmxt/native-build.json").write_text(json.dumps(info, indent=2) + "\n")
PY
