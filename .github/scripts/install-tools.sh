#!/usr/bin/env bash
# Installs dist and cargo-about from the releases of their projects into the directory $1.
# A file with another checksum than the one below is refused.
set -euo pipefail

bin=$1
dist=0.34.0 # also in dist-workspace.toml
about=0.9.3

case "$(uname -sm)" in
"Darwin arm64")
    dist_target=aarch64-apple-darwin
    dist_sha=d1eec30e63eed23e5a5bd48fe96eae314799811bffca254ec1d2264638ba1890
    about_target=aarch64-apple-darwin
    about_sha=45520df8680978a6e7c4023ace0e3f311c73efc208cd68e5a7f4ed4822fa0349
    ;;
"Linux x86_64")
    dist_target=x86_64-unknown-linux-musl
    dist_sha=f274b9889e93333a52cdcab86b93ab04b875b8ef4eebc7f8589514e0aff827e6
    about_target=x86_64-unknown-linux-musl
    about_sha=3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4
    ;;
"Linux aarch64")
    dist_target=aarch64-unknown-linux-musl
    dist_sha=aac7d48901f5283b53e136dd0498782c88a3350dfa4a5e88f4c3e0ba7e486eea
    about_target=aarch64-unknown-linux-musl
    about_sha=eb4d9ff6ebd2518152a8308729431a04b3836e71d2bd5ead7aea69f91a71162e
    ;;
*)
    echo "no tools for $(uname -sm)" >&2
    exit 1
    ;;
esac

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# get URL SHA256 PROGRAM
get() {
    curl --proto '=https' --tlsv1.2 -fsSL --retry 3 -o "$work/archive" "$1"
    echo "$2  $work/archive" | shasum -a 256 -c - >/dev/null
    rm -rf "$work/files"
    mkdir "$work/files"
    tar -xf "$work/archive" -C "$work/files" --strip-components 1
    install -m 755 "$work/files/$3" "$bin/$3"
}

mkdir -p "$bin"
get "https://github.com/axodotdev/cargo-dist/releases/download/v$dist/cargo-dist-$dist_target.tar.xz" \
    "$dist_sha" dist
get "https://github.com/EmbarkStudios/cargo-about/releases/download/$about/cargo-about-$about-$about_target.tar.gz" \
    "$about_sha" cargo-about
