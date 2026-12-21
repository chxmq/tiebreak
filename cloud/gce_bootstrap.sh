#!/bin/bash
# Prepare Ubuntu 24.04 on either GCE platform. Run as the user who will run gce_run.sh.
# Native binaries go under build/, with the unqualified store commands on build/path.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD

die() { printf 'error: %s\n' "$*" >&2; exit 1; }

arch=$(dpkg --print-architecture)
go_version=go1.27.4
garage_version=v2.5.0
# Go checksums are from https://go.dev/dl/. The Garage hashes match the static
# downloads at https://garagehq.deuxfleurs.fr/_releases.html and the binaries in dxflrs/garage:v2.5.0.
case "$arch" in
  arm64)
    go_sha=3392582988a273a87ab5043ee1b2c9c17a2c3c00580bf9326c47a2e0aaaeac92
    garage_target=aarch64-unknown-linux-musl
    garage_sha=69b6040cef428b993500c17dd0d0c1240acf2f3f667b9b05ceba4b9660db4e8c
    ;;
  amd64)
    go_sha=7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840
    garage_target=x86_64-unknown-linux-musl
    garage_sha=2ff667286217cd73ebcb1c03af993822365000441dfe31a80cb64c5189a9dea8
    ;;
  *) die "unsupported Ubuntu architecture: $arch" ;;
esac

sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
  acl build-essential ca-certificates curl docker.io git lsof python3.12-venv
sudo systemctl start docker
# Give the harness user access to the running daemon in this login session.
sudo setfacl -m "u:$(id -un):rw" /var/run/docker.sock

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
fetch_checked() {
  local url=$1 sha=$2 dest=$3
  curl --fail --silent --show-error --location --retry 3 "$url" -o "$dest"
  printf '%s  %s\n' "$sha" "$dest" | sha256sum --check
}

if [[ $(/usr/local/go/bin/go version 2>/dev/null || true) != "go version $go_version linux/$arch" ]]; then
  fetch_checked "https://go.dev/dl/$go_version.linux-$arch.tar.gz" "$go_sha" "$tmp/go.tar.gz"
  sudo rm -rf /usr/local/go
  sudo tar -C /usr/local -xzf "$tmp/go.tar.gz"
fi
export PATH="/usr/local/go/bin:$PATH"
export GOTOOLCHAIN=local
unset GOOS GOARCH

python3.12 -m venv "$HOME/venv"
py="$HOME/venv/bin/python"
"$py" -m pip install -q -r requirements.lock

mkdir -p build/path build/plain-seaweedfs-4.53
bash scripts/build_prefix_stores.sh 4.51 153ab668c99731a6d29492bf6c61d0b4fa701101
bash scripts/build_prefix_stores.sh 4.53 4ab66fb76da83700739f5839e62fcaf15fb7d02a
# Expose 4.53 as the plain store, outside the versioned SeaweedFS registry glob.
mv -f build/bin-seaweedfs-4.53/weed build/plain-seaweedfs-4.53/weed
ln -sfn ../plain-seaweedfs-4.53/weed build/path/weed
bash scripts/build_prefix_stores.sh 4.54 5ef99c1d8dbbeb4a035c055e3b464620506aefac
bash scripts/build_prefix_stores.sh 4.59 60e76eee9075655a9020b59f1251431b2241f40a
bash scripts/build_prefix_stores.sh fix-versioned-conditional-delete 3694c5c43cbcc714b3cd3ffaf6710ed4f65f7383
bash scripts/build_prefix_stores.sh fix-latest 814baf7dc4508fb07aed9958c82ee1b5f64d05ef

checkout_tag() {
  local repo=$1 tag=$2 commit=$3 src=$4
  if [[ ! -d "$src" ]]; then
    git clone -q --depth 1 --branch "$tag" "$repo" "$src"
  fi
  [[ $(git -C "$src" rev-parse HEAD) == "$commit" ]] || die "$src is not $tag at $commit"
  [[ -z $(git -C "$src" status --porcelain) ]] || die "$src has local changes"
}

build_versity() {
  local version=$1 commit=$2 dest=$3
  local src="build/src-versitygw-$version"
  checkout_tag https://github.com/versity/versitygw "v$version" "$commit" "$src"
  mkdir -p "$(dirname "$dest")"
  (cd "$src" && go build -trimpath -ldflags "-X main.Version=$version -X main.Build=${commit:0:8}" \
    -o "$root/$dest" ./cmd/versitygw)
  printf '%s\n' "$commit" > "build/versitygw-$version.sha"
}
build_versity 1.11.0 e42ae7ab8107201e64e52ee024824e8cab3683b3 build/plain-versitygw-1.11.0/versitygw
ln -sfn ../plain-versitygw-1.11.0/versitygw build/path/versitygw
build_versity 1.12.0 830eaa9e09dc69ac2c9305d27bc1682d264f83c9 build/bin-versitygw-1.12.0/versitygw

minio_tag=RELEASE.2025-10-15T17-29-55Z
minio_sha=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
checkout_tag https://github.com/minio/minio "$minio_tag" "$minio_sha" build/src-minio
# Match the version stamps used for the original Homebrew build.
(cd build/src-minio && go build -trimpath -ldflags "-s -w -X github.com/minio/minio/cmd.Version=2025-10-15T17:29:55Z \
  -X github.com/minio/minio/cmd.ReleaseTag=$minio_tag -X github.com/minio/minio/cmd.CommitID=$minio_sha" \
  -o "$root/build/path/minio")

fetch_checked "https://garagehq.deuxfleurs.fr/_releases/$garage_version/$garage_target/garage" "$garage_sha" "$tmp/garage"
install -m 0755 "$tmp/garage" build/path/garage

pull_image() {
  local tag=$1 ref
  ref=$("$py" -c 'import json, sys; print(json.load(open("pins.json"))["images"][sys.argv[1]]["repo_digests"][0])' "$tag")
  docker pull --quiet --platform "linux/$arch" "$ref"
  [[ $(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$ref") == "linux/$arch" ]] \
    || die "$ref did not resolve to linux/$arch"
  docker tag "$ref" "$tag"
}
for tag in rustfs/rustfs:1.0.4 rustfs/rustfs:1.0.5 quay.io/ceph/ceph:v21.2.0 quay.io/ceph/ceph:v21.2.1; do
  pull_image "$tag"
done
if [[ "$arch" == amd64 ]]; then
  pull_image ghcr.io/scality/cloudserver:9.5.5
fi

# Creates the s3-tests and MSST-S3 virtualenvs and caches the Go modules for the offline practitioner test.
PY="$py" bash scripts/fetch_suites.sh
printf 'Bootstrap complete for linux/%s\n' "$arch"
