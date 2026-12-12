#!/usr/bin/env bash
set -e

# Script to build standalone binaries for remote-cli, remote-cli-server, and client.
#
# Usage:
#   ./build.sh                 Build host (glibc) binaries (default)
#   ./build.sh host            Same as default
#   ./build.sh musl            Build a musl-libc client binary (standalone/static preferred)
#   ./build.sh all             Build host binaries + musl client binary
#   ./build.sh --help          Show this help
#
# The musl build runs inside a Docker container (python:3.12-alpine) so it does
# not depend on host musl toolchains. It prefers a fully static, standalone
# binary via staticx; if staticx cannot be produced it falls back to a
# musl-linked PyInstaller binary.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

usage() {
    sed -n '3,16p' "$0"
}

have_pyinstaller() {
    command -v pyinstaller &> /dev/null || python3 -m PyInstaller --version &> /dev/null
}

pyinstaller_cmd() {
    if command -v pyinstaller &> /dev/null; then
        echo "pyinstaller"
    else
        echo "python3 -m PyInstaller"
    fi
}

build_host() {
    echo "=== Building host binaries ==="

    if ! have_pyinstaller; then
        echo "PyInstaller not found. Installing pyinstaller..."
        python3 -m pip install pyinstaller
    fi

    local PYI
    PYI="$(pyinstaller_cmd)"

    echo "Building remote-cli (from manager.py)..."
    $PYI --clean --onefile --name remote-cli manager.py

    echo "Building remote-cli-server (from server.py)..."
    $PYI --clean --onefile --name remote-cli-server server.py

    echo "Building client (from client.py)..."
    $PYI --clean --onefile --name client client.py

    echo "Copying host binaries to repository root..."
    cp dist/remote-cli ./remote-cli
    cp dist/remote-cli-server ./remote-cli-server
    cp dist/client ./client

    echo "Host binaries:"
    echo "  1. ./remote-cli (also in ./dist/remote-cli)"
    echo "  2. ./remote-cli-server (also in ./dist/remote-cli-server)"
    echo "  3. ./client (also in ./dist/client)"
}

build_musl_client() {
    echo "=== Building musl client binary (standalone/static preferred) ==="

    if ! command -v docker &> /dev/null; then
        echo "Error: docker is required to build the musl client binary." >&2
        echo "Install Docker, or run this on a system with Docker available." >&2
        exit 1
    fi

    local ARCH
    ARCH="$(uname -m)"
    local IMAGE="${MUSL_PYTHON_IMAGE:-python:3.12-alpine}"
    local OUT_NAME="client-musl"
    local OUT_NAME_ARCH="client-musl-${ARCH}"
    local TMPDIR
    TMPDIR="$(mktemp -d "${TMPDIR:-/tmp}/remote-cli-musl-build.XXXXXX")"

    cleanup() {
        # Docker may leave root-owned files in the mounted build dir.
        if [ -d "$TMPDIR/src" ]; then
            docker run --rm -v "$TMPDIR/src:/src" -w /src "$IMAGE" \
                sh -c 'chmod -R a+rwX /src 2>/dev/null || true' >/dev/null 2>&1 || true
        fi
        rm -rf "$TMPDIR" >/dev/null 2>&1 || true
    }
    trap cleanup RETURN

    echo "Build context: arch=${ARCH} image=${IMAGE}"
    mkdir -p "$TMPDIR/src"
    cp client.py protocol.py "$TMPDIR/src/"

    # Build inside an Alpine (musl) container. PyInstaller produces a musl-linked
    # binary; staticx then attempts to wrap it into a fully standalone static
    # executable (preferred). If staticx is unavailable/fails, we keep the
    # musl-linked binary as a fallback.
    docker run --rm \
        -v "$TMPDIR/src:/src" \
        -w /src \
        -e OUT_NAME="$OUT_NAME" \
        "$IMAGE" \
        sh -ec '
            apk add --no-cache binutils >/dev/null

            python -m pip install --no-cache-dir --upgrade pip >/dev/null
            python -m pip install --no-cache-dir pyinstaller websockets >/dev/null

            pyinstaller --clean --onefile --name "$OUT_NAME" client.py

            # Prefer a fully standalone static build via staticx.
            STATIC_OK=0
            if apk add --no-cache build-base scons patchelf >/dev/null 2>&1 \
               && python -m pip install --no-cache-dir staticx >/dev/null 2>&1; then
                if staticx "dist/$OUT_NAME" "dist/${OUT_NAME}.static"; then
                    mv "dist/${OUT_NAME}.static" "dist/$OUT_NAME"
                    STATIC_OK=1
                fi
            fi

            if [ "$STATIC_OK" = "1" ]; then
                echo "STATIC_BUILD=yes" > dist/.build_meta
            else
                echo "STATIC_BUILD=no" > dist/.build_meta
            fi

            chmod 755 "dist/$OUT_NAME"
            # Ensure host user can clean up the mounted workdir.
            chmod -R a+rwX /src 2>/dev/null || true
            ls -lh "dist/$OUT_NAME"
        '

    mkdir -p dist
    cp "$TMPDIR/src/dist/$OUT_NAME" "dist/$OUT_NAME"
    cp "$TMPDIR/src/dist/$OUT_NAME" "./$OUT_NAME"
    # Also publish an arch-suffixed name for multi-arch artifact collections.
    cp "dist/$OUT_NAME" "dist/$OUT_NAME_ARCH"

    local STATIC_BUILD="unknown"
    if [ -f "$TMPDIR/src/dist/.build_meta" ]; then
        STATIC_BUILD="$(sed -n 's/^STATIC_BUILD=//p' "$TMPDIR/src/dist/.build_meta" | head -n1)"
    fi

    echo "Musl client binary:"
    echo "  1. ./client-musl (also in ./dist/client-musl)"
    echo "  2. ./dist/${OUT_NAME_ARCH} (arch-suffixed copy)"
    echo "  staticx standalone static: ${STATIC_BUILD}"
    if [ "$STATIC_BUILD" != "yes" ]; then
        echo "  Note: staticx packaging was not available; produced a musl-linked binary." >&2
        echo "        It runs on musl-based systems (e.g. Alpine) for ${ARCH}." >&2
    fi
}

TARGET="${1:-host}"
case "$TARGET" in
    host|glibc|"")
        build_host
        ;;
    musl|musl-client|client-musl|--musl)
        build_musl_client
        ;;
    all)
        build_host
        echo
        build_musl_client
        ;;
    -h|--help|help)
        usage
        exit 0
        ;;
    *)
        echo "Unknown target: $TARGET" >&2
        echo >&2
        usage >&2
        exit 2
        ;;
esac

echo "=== Build Complete ==="
