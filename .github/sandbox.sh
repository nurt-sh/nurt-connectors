#!/bin/sh
# Makes the sandbox nurt ships available on a GitHub Ubuntu runner, so that the tests that need
# one run, and, with NURT_REQUIRE_SANDBOX set, fail rather than skip where it cannot be made: the
# engine's own .github/sandbox.sh, less the Python it installs for its Python connectors.
#
# Each command and each download is printed as it runs, so a step that stalls shows where; the
# steps that run this give it the minutes Ubuntu's archive mirror can take, and no more.
set -eux

# Bubblewrap from Ubuntu's signed archive, at /usr/bin/bwrap, where the host looks for it. The
# update reads Ubuntu's sources alone: the runner image lists others of its own, and one that
# refuses, as packages.microsoft.com can, fails an update of them all.
ubuntu=/etc/apt/sources.list.d/ubuntu.sources
test -f "$ubuntu"
sudo apt-get update -q -o Dir::Etc::SourceList="$ubuntu" -o Dir::Etc::SourceParts=-
sudo apt-get install -y -q --no-install-recommends bubblewrap

# Ubuntu 24.04 lets a program make an unprivileged user namespace only where an AppArmor
# profile names it. This profile names bubblewrap alone, and grants it that and nothing more:
# narrower than turning the restriction off for every program.
if [ -e /proc/sys/kernel/apparmor_restrict_unprivileged_userns ]; then
  sudo tee /etc/apparmor.d/nurt-bwrap > /dev/null << 'EOF'
abi <abi/4.0>,
include <tunables/global>

profile nurt-bwrap /usr/bin/bwrap flags=(unconfined) {
  userns,
}
EOF
  sudo apparmor_parser -r /etc/apparmor.d/nurt-bwrap
fi

# A sandbox as the host makes one: its own user namespace, in which it may make none.
bwrap --unshare-all --unshare-user --disable-userns --die-with-parent --new-session \
  --ro-bind /usr /usr --symlink usr/lib /lib --symlink usr/lib64 /lib64 --symlink usr/bin /bin \
  --proc /proc --dev /dev -- /usr/bin/true
