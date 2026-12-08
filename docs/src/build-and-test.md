# Building and testing

upcie-ipc builds with Meson. It takes uPCIe through `dependency('upcie')`: an
installed uPCIe through its `upcie.pc`, or the one `subprojects/upcie.wrap`
names. The top-level Makefile wraps the Meson commands:

```bash
make config        # meson setup builddir
make build         # meson compile -C builddir
```

`meson test -C builddir` runs the tests that need no device. The test of a
server driving an NVMe controller, `test_upcie_server_nvme`, is run by the
guest-based tests below.

## From a Meson project

`dependency('upcie-ipc')` finds an installed upcie-ipc through its
`upcie-ipc.pc`, which requires `upcie.pc`, or falls back to a wrap in the
project's `subprojects/upcie-ipc.wrap`:

```ini
[wrap-git]
url = https://github.com/safl/upcie-ipc.git
revision = <a commit or tag>
depth = 1

[provide]
dependency_names = upcie-ipc
```

The wrapped upcie-ipc takes uPCIe through its own `subprojects/upcie.wrap`
unless the project provides `upcie` first. As a subproject upcie-ipc builds
neither its tests nor its tools. It installs its headers and `upcie-ipc.pc`
into the project's prefix; a project that builds against it without shipping
it sets `-Dupcie-ipc:skip-install=true -Dupcie:skip-install=true`.
`tests/meson/check.sh` builds a consumer both ways, and CI runs it.

## Guest-based testing

The integration tests build, install, and run upcie-ipc on a *target* machine,
following the same cijoe-driven model as xNVMe. The target is described entirely
by a cijoe configuration: how to reach it over SSH (the `cijoe.targets`
section), and, for a QEMU guest, which image it boots (`system_imaging.toml` and
the release config's `oras.url`), how (the `qemu` section of the guest config),
and with which devices (a rig in `cijoe/rigs/`).

The guest is booted by the rig scripts of
[systems-devenv](https://github.com/refenv/systems-devenv), whose host container
carries QEMU, cijoe and those scripts; CI runs the guest jobs in it. A rig is a
cijoe config giving the guest's PCIe topology and devices. upcie-ipc's own,
`upcie-nvme`, has the one NVMe controller the tests drive, at `0000:01:00.0`;
systems-devenv's, under `/opt/systems-devenv/rigs` in the container, add PCIe
switches, an emulated GPU and NIC, and more controllers. The default guest image
is a [nosi](https://github.com/refenv/nosi) build, which already ships the
`devbind`, `hugepages`, and `iommu` tools the test-suite uses.

`make guest` brings the guest up, `make deploy` builds and installs upcie-ipc on it,
and `make test` runs the suite. `make verify` chains all three across both IOMMU
modes. `make guest` needs the rig scripts, so it runs in the host container;
`make devenv-verify` starts the container and runs `make verify` in it:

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

The two modes differ in the QEMU machine, so each is a full cycle rather than two
passes against one guest. CI runs both on every push and pull request.
`CIJOE_CONFIG` selects the config for the bare guest, deploy, and test targets,
`RIG` the rig, and `RELEASE` the Ubuntu release the guest runs.

Provisioning pulls a multi-gigabyte guest image and requires `/dev/kvm` and
docker or podman (`DEVENV_ENGINE=podman`) on the host.

## Retargeting

The bring-up is deliberately a separate task from the deploy. `guest_setup.yaml`
is QEMU-specific (it depends on the qemu and system-imaging config), while
`deploy.yaml` and `test.yaml` run on the configured target and do not care
what is on the other end. So they retarget to a real machine unchanged: point a
config's default target at it (see `configs/hw-example.toml`) and run

```bash
make deploy test CIJOE_CONFIG=configs/hw-example.toml
```

skipping `make guest` entirely. The deploy builds and installs upcie-ipc on the
target and loads the drivers and hugepages, then the test-suite runs there.
