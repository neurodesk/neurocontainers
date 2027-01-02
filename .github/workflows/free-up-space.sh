#!/bin/bash
# Reclaim disk space on a CI runner before a large image conversion.
#
# This is best effort: runners differ in what they preinstall, so a missing
# path or package must never fail the job that asked for more space.

set -uo pipefail

# Free disk space docker and swap (about 4GB)
sudo swapoff -a || true
sudo rm -f /swapfile || true
sudo apt-get clean || true
docker image ls -aq | xargs -r docker rmi || true

df -h || true
sudo du -sh /opt || true
if [[ -n "${AGENT_TOOLSDIRECTORY:-}" ]]; then
    du -sh "$AGENT_TOOLSDIRECTORY" || true
fi

# Toolchains that hosted images unpack outside the package manager.
sudo rm -rf /tmp/* || true
for path in \
    /opt/az \
    /opt/ghc \
    /opt/google \
    /opt/hhvm \
    /opt/hostedtoolcache \
    /opt/microsoft \
    /opt/mssql-tools \
    /opt/mssql-tools18 \
    /opt/python-aws-sam-cli \
    /opt/runner \
    /usr/local/.ghcup \
    /usr/local/lib/android \
    /usr/local/share/boost \
    /usr/local/share/chromium \
    /usr/local/share/powershell \
    /usr/share/dotnet \
    /usr/share/swift; do
    sudo rm -rf "$path" || true
done
ls -la /opt || true

# Packages preinstalled on Ubuntu 22.04 and 24.04 images. apt-get rejects the
# whole request when one name is unknown, so only pass it installed packages.
package_patterns=(
    'ant' 'ant-optional' 'aspnetcore-*' 'azure-cli' 'clang-[0-9]*'
    'clang-format-[0-9]*' 'clang-tidy-[0-9]*' 'dotnet-*' 'firefox'
    'google-chrome-stable' 'google-cloud-cli' 'kubectl' 'lld-[0-9]*'
    'lldb-[0-9]*' 'llvm-[0-9]*' 'microsoft-edge-stable' 'mono-*' 'msbuild'
    'mssql-tools*' 'mysql-server*' 'php-*' 'php8.*' 'postgresql-[0-9]*'
    'powershell' 'r-base*' 'ruby-full' 'sphinxsearch'
    'temurin-*-jdk'
)
mapfile -t installed_packages < <(
    # shellcheck disable=SC2016 # dpkg-query expands these fields itself.
    dpkg-query --show --showformat='${db:Status-Abbrev} ${Package}\n' \
        "${package_patterns[@]}" 2>/dev/null |
        awk '$1 == "ii" { print $2 }' | sort -u
)
if ((${#installed_packages[@]} > 0)); then
    sudo DEBIAN_FRONTEND=noninteractive apt-get remove -yq "${installed_packages[@]}" || true
fi
sudo apt-get autoremove -yq || true
sudo apt-get autoclean -yq || true

df -h || true
