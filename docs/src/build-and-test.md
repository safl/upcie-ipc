# Building and testing

upcie-ipc builds with Meson and takes uPCIe through `dependency('upcie')`.
Meson finds an installed uPCIe through `upcie.pc`, or falls back to the uPCIe
that `subprojects/upcie.wrap` names. The top-level Makefile wraps the Meson
commands:

```bash
make config        # meson setup builddir
make build         # meson compile -C builddir
```

`meson test -C builddir` runs the tests that need no device. The guest-based
tests below run `test_upcie_server_nvme`, the test of a server that drives an
NVMe controller.

## From a Meson project

`dependency('upcie-ipc')` finds an installed upcie-ipc through
`upcie-ipc.pc`, which requires `upcie.pc`, or falls back to the wrap file
`subprojects/upcie-ipc.wrap` of the project:

```ini
[wrap-git]
url = https://github.com/safl/upcie-ipc.git
revision = <a commit or tag>
depth = 1

[provide]
dependency_names = upcie-ipc
```

The wrapped upcie-ipc takes uPCIe through upcie-ipc's own
`subprojects/upcie.wrap` unless the project provides `upcie` first. As a
subproject, upcie-ipc builds neither the tests nor the tools of upcie-ipc. The
subproject installs the upcie-ipc headers and `upcie-ipc.pc` into the
project's prefix. A project that builds against upcie-ipc without shipping
upcie-ipc sets `-Dupcie-ipc:skip-install=true -Dupcie:skip-install=true`.
`tests/meson/check.sh` builds a consumer against an installed upcie-ipc and
against a wrapped upcie-ipc, and CI runs `tests/meson/check.sh`.

## Guest-based testing

The integration tests build, install, and run upcie-ipc on a *target* machine.
cijoe drives the integration tests, as cijoe drives those of xNVMe. A cijoe
configuration describes the target. The `cijoe.targets` section says how to
reach the target over SSH. For a QEMU guest, `system_imaging.toml` and the
release config's `oras.url` name the image that the guest boots, the `qemu`
section of the guest config says how QEMU boots the guest, and a rig in
`cijoe/rigs/` gives the guest's devices.

The rig scripts of [systems-devenv](https://github.com/refenv/systems-devenv)
boot the guest. The host container of systems-devenv contains QEMU, cijoe and
the rig scripts, and CI runs the guest jobs in that container. A rig is a
cijoe config giving the guest's PCIe topology and devices. upcie-ipc has one
rig, `upcie-nvme`, with the one NVMe controller that the tests drive, at
`0000:01:00.0`. The rigs of systems-devenv, under `/opt/systems-devenv/rigs`
in the container, add PCIe switches, an emulated GPU, an emulated NIC, and more
controllers. The default guest image is a
[nosi](https://github.com/refenv/nosi) build, which contains the `devbind`,
`hugepages`, and `iommu` tools that the test-suite uses.

`make guest` brings the guest up, `make deploy` builds and installs upcie-ipc
on the guest, and `make test` runs the test-suite. `make verify` runs the three
targets once with the IOMMU disabled and once with the IOMMU enabled.
`make guest` needs the rig scripts, so `make guest` runs in the host container.
`make devenv-verify` starts the container and runs `make verify` in the
container:

```bash
make devenv-verify           # verify, in systems-devenv's host container
make devenv-run CMD="..."    # any command in the container, e.g. make guest
make devenv-down             # remove the container; its guests stay in .devenv

make guest                   # in the container: bring up the QEMU guest
make deploy                  # build and install upcie-ipc on the target
make test                    # run the test-suite against the target
make verify                  # guest, deploy, and test across both IOMMU modes
make verify-iommu-disabled   # just the IOMMU-off path (uio_pci_generic)
make verify-iommu-enabled    # just the IOMMU-on path (vfio-pci)
```

The two IOMMU modes differ in the QEMU machine, so `make verify` brings up,
deploys to and tests a separate guest for each mode, instead of testing one
guest twice. CI runs both modes on every push and pull request. `CIJOE_CONFIG`
selects the config for the `guest`, `deploy` and `test` targets when one of
them is run on its own, `RIG` selects the rig, and `RELEASE` selects the Ubuntu
release that the guest runs.

Provisioning pulls a multi-gigabyte guest image and requires `/dev/kvm` and
docker or podman (`DEVENV_ENGINE=podman`) on the host.

## Retargeting

The bring-up of the guest is a separate task from the deploy.
`guest_setup.yaml` is specific to QEMU: the task depends on the qemu and
system-imaging config. `deploy.yaml` and `test.yaml` run on the configured
target, whether the target is a QEMU guest or a real machine. To run the two
tasks on a real machine, point a config's default target at the machine (see
`configs/hw-example.toml`), skip `make guest`, and run

```bash
make deploy test CIJOE_CONFIG=configs/hw-example.toml
```

The deploy builds and installs upcie-ipc on the target, loads the drivers and
sets up the hugepages. The test-suite then runs on the target.
