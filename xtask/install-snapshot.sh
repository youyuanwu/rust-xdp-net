#!/bin/sh
# Run explicitly as an administrator from a trusted rust-xdp-net checkout.
set -eu
PATH=/usr/sbin:/usr/bin:/sbin:/bin
export PATH
umask 022

if [ "$(id -u)" != 0 ] || [ "$#" != 2 ]; then
    echo 'Usage: sudo -A sh xtask/install-snapshot.sh PATH_TO_XTASK PATH_TO_CARGO_NEXTEST' >&2
    exit 1
fi

base=/usr/local/libexec/xdp-net-tests
for dir in /usr/local /usr/local/libexec "$base"; do
    if [ ! -e "$dir" ]; then
        mkdir -m 0755 "$dir"
    fi
    if [ -z "$(find "$dir" -maxdepth 0 -type d -user root ! -perm /022 -print)" ]; then
        echo "Require a root-owned directory without group/other write access: $dir" >&2
        exit 1
    fi
done

# Publish only complete generations. Never overwrite a running test's inputs.
snapshot=$(mktemp -d "$base/snapshot.XXXXXXXX")
echo "Installing approved test snapshot in $snapshot"
install -m 0755 -- "$1" "$snapshot/xtask"
install -m 0755 -- "$2" "$snapshot/cargo-nextest"
install -m 0644 target/network-tests.tar.zst Cargo.toml "$snapshot/"
install -d "$snapshot/.config" "$snapshot/crates/xdp-net-test"
install -m 0644 .config/nextest.toml "$snapshot/.config/"
cd "$snapshot"
sha256sum xtask cargo-nextest network-tests.tar.zst Cargo.toml .config/nextest.toml > SHA256SUMS
env -i PATH="$PATH" HOME="$snapshot" ./cargo-nextest nextest list \
    --archive-file "$snapshot/network-tests.tar.zst" --workspace-remap "$snapshot" > tests.txt
test -s tests.txt
chmod 0755 "$snapshot"
ln -s "$snapshot" selected
mv -Tf selected "$base/current"
echo "Installed $(wc -l < tests.txt) tests. No sudo policy was changed."
