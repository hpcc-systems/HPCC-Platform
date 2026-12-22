#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
SOURCE_DIR="$(cd -- "${SCRIPT_DIR}/../.." >/dev/null 2>&1 && pwd)"
export ENV_FILE="${ENV_FILE:-/dev/null}"
source "${SOURCE_DIR}/dockerfiles/chainguard/container-engine.sh"

usage() {
    echo "Usage: $0 --package-dir <dir> --distro <ubuntu:22.04|ubuntu:24.04|rockylinux:9|rockylinux:10> --arch <amd64|arm64>" >&2
}

PACKAGE_DIR=""
DISTRO=""
ARCH=""
while (($#)); do
    case "$1" in
        --package-dir) PACKAGE_DIR="${2:?missing package directory}"; shift 2 ;;
        --distro) DISTRO="${2:?missing distro}"; shift 2 ;;
        --arch) ARCH="${2:?missing architecture}"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) usage; exit 2 ;;
    esac
done

[[ -d "$PACKAGE_DIR" ]] || { echo "Package directory does not exist: $PACKAGE_DIR" >&2; exit 2; }
[[ "$ARCH" == amd64 || "$ARCH" == arm64 ]] || { echo "Unsupported architecture: $ARCH" >&2; exit 2; }

case "$DISTRO" in
    ubuntu:22.04|ubuntu:24.04)
        package_pattern='*.deb'
        install_command='apt-get update -qq && apt-get install -y -qq /packages/*.deb'
        ;;
    rockylinux:9|rockylinux:10)
        package_pattern='*.rpm'
        install_command='dnf install -y -q /packages/*.rpm'
        ;;
    *)
        echo "Unsupported verification distro: $DISTRO" >&2
        exit 2
        ;;
esac

compgen -G "$PACKAGE_DIR/$package_pattern" >/dev/null || {
    echo "No $package_pattern package found in $PACKAGE_DIR" >&2
    exit 1
}

container_run --rm --platform "linux/$ARCH" \
    --mount "type=bind,source=$PACKAGE_DIR,target=/packages,readonly" \
    "$DISTRO" bash -ec "
      $install_command
      printf 'OUTPUT(42);\\n' >/tmp/ci-smoke.ecl
      /opt/HPCCSystems/bin/eclcc -syntax /tmp/ci-smoke.ecl
      if ! ldd -r /opt/HPCCSystems/bin/eclcc >/tmp/eclcc-ldd.log 2>&1; then
        cat /tmp/eclcc-ldd.log
        exit 1
      fi
      if grep -E 'not found|undefined symbol' /tmp/eclcc-ldd.log; then
        cat /tmp/eclcc-ldd.log
        exit 1
      fi
    "
echo "Package install and smoke checks passed on $DISTRO ($ARCH)"
