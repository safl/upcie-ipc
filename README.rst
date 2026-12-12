.. image:: upcie.png
   :alt: uPCIe
   :align: center


upcie-ipc: the uPCIe device server protocol
===========================================

upcie-ipc is a protocol and a set of header-only C libraries. A device server
is a process that owns PCIe devices. The protocol specifies how the device
server lets other processes, the clients, drive the devices. The libraries
implement the protocol on top of `uPCIe <https://github.com/safl/upcie>`_. A
client attaches to a device, maps the client's memory into the device's IOMMU
address space, and drives the device directly or through channels. The server
keeps the device open, checks that each request names a device the client is
attached to and memory the client mapped, and releases what a client held when
the client disconnects or dies.

upcie-ipc installs its headers into ``include/upcie/``, beside uPCIe's headers:
``upcie_ring.h``, ``upcie_ipc_msg.h``, ``upcie_ipc.h``, ``upcie_ipc_mem.h``,
``upcie_server.h``, ``upcie_ipc_conform.h`` and ``upcie_ipc_all.h``.
``upcie_ipc_all.h`` includes uPCIe's umbrella header and then the other six
headers. The programs
``upcie-conform`` and ``upcie-ipc-perf`` install on the exec path of uPCIe's
``upcie`` command, which runs them as ``upcie conform`` and ``upcie ipc-perf``.

The protocol is specified in ``docs/src/upcie_ipc.md``. The protocol is a draft
at version 0.1. While the major version is 0, each minor version may change
the protocol.

Building
--------

upcie-ipc builds with Meson and takes uPCIe through ``dependency('upcie')``.
Meson finds an installed uPCIe, or falls back to the uPCIe that
``subprojects/upcie.wrap`` names::

    meson setup builddir
    meson compile -C builddir
    meson test -C builddir

A Meson project takes upcie-ipc with ``dependency('upcie-ipc')``. That
dependency includes the uPCIe dependency.

Documentation
-------------

The documentation is published at https://safl.dk/upcie-ipc. The sources live
under ``docs/`` and build locally with::

    make -C docs deps
    make -C docs html      # output in docs/_build/html
