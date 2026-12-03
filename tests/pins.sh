# shellcheck shell=bash
# shellcheck disable=SC2034 # read by the scripts that source this file
# Every upstream pin used by the end-to-end suites and scripts/deny. Commits
# are full SHAs. Downloads are checked against the digests here before they
# enter tests/.cache; overriding a version that has no digest here fails
# unless AXE_ALLOW_UNPINNED=1 (see pinned_digest in tests/lib/upstream.sh).

AGENT_SANDBOX_URL=https://github.com/kubernetes-sigs/agent-sandbox.git
AGENT_SANDBOX_COMMIT=36756fec635f943e578436665c225c748f4de0c1

AGENT_SUBSTRATE_ENV_URL=https://github.com/agent-substrate/env.git
AGENT_SUBSTRATE_ENV_COMMIT=28041b5fc1946acf6b532ab2e4030dcd0ac7f478 # update to substrate 1.0 (#129)

# Digests match the .sha512 files gVisor publishes next to each bundle.
GVISOR_RELEASE_PINNED=20261123.2
GVISOR_SHA512_x86_64=bd0c27a0ad9489d5df82bce740512311db01755e2bc5be66564bbdf8febddf8eec46881a1d02fc79f7b2d167b6a320dc7596259df4d20f2e8dcf36db2273e967
GVISOR_SHA512_aarch64=d2dc0e7456f80d47e52fdc6f84b820fb50f3c44c137e9e48b37ed692680b6dddc3335e8cbf65b5bc5851aa75e9da410b7b1cd21a5be402714456a23d070bd757

# Digests match the .sha256.txt files on the GitHub release.
FIRECRACKER_VERSION_PINNED=v1.18.0
FIRECRACKER_SHA256_x86_64=1ac8eec866dd5eea14efecf6323e22b23eea24054545338a5b34bc5bca6623cd
FIRECRACKER_SHA256_aarch64=2a6130ff0338901ff9d7fbd73ce046c6b1c6123889dc84a34d678aa53bd0c0c2

# A key under Firecracker's CI bucket (s3.amazonaws.com/spec.ccfc.min), with
# ARCH in place of the architecture. Firecracker publishes no digest for
# these; ours were taken from the files on 2026-11-29.
GUEST_KERNEL_PINNED=firecracker-ci/v1.15/ARCH/vmlinux-6.1.155
GUEST_KERNEL_SHA256_x86_64=e20e46d0c36c55c0d1014eb20576171b3f3d922260d9f792017aeff53af3d4f2
GUEST_KERNEL_SHA256_aarch64=e3544b10603acbf3db492cb52e000d22ba202cb4b63b9add027565683e11c591

# Digests match the .sha256 files on the GitHub release.
CARGO_DENY_VERSION=0.21.0
CARGO_DENY_SHA256_x86_64=a2170b854ff697e79e39c4c538981c9c1bdd803addbae6719a4cb66b4585a903
CARGO_DENY_SHA256_aarch64=47cc5d88d43cd568028080fece02d729f56f0ff8e6c168563ce6589e3c0f4738
