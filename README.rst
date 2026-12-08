.. image:: upcie.png
   :alt: uPCIe
   :align: center


upcie-ipc: the uPCIe device server protocol
===========================================

upcie-ipc is the protocol by which a process that owns PCIe devices, a device
server, lets other processes drive them, and a set of header-only C libraries
that implement it on top of `uPCIe <https://github.com/safl/upcie>`_. A client
attaches to a device, maps its memory into the device's IOMMU address space,
and gets the device's queues; the server keeps the device open, keeps clients
apart, and recovers what a client leaves behind when it goes away.

The headers install into ``include/upcie/`` beside uPCIe's own:
``upcie_ring.h``, ``upcie_ipc_msg.h``, ``upcie_ipc.h``, ``upcie_ipc_mem.h``,
``upcie_server.h`` and ``upcie_ipc_conform.h``, and ``upcie_ipc_all.h``, which
includes uPCIe's umbrella header and then all of them. The programs
``upcie-conform`` and ``upcie-ipc-perf`` install on the exec path of uPCIe's
``upcie`` command, which runs them as ``upcie conform`` and ``upcie ipc-perf``.

The protocol is specified in ``docs/src/upcie_ipc.md``. It is a draft at
version 0.1, and each minor version may change it while the major version is
0.

Building
--------

upcie-ipc builds with Meson and takes uPCIe through ``dependency('upcie')``,
installed or from ``subprojects/upcie.wrap``::

    meson setup builddir
    meson compile -C builddir
    meson test -C builddir

A Meson project takes upcie-ipc with ``dependency('upcie-ipc')``, which brings
uPCIe along.

Documentation
-------------

The documentation is published at https://safl.dk/upcie-ipc. The sources live
under ``docs/`` and build locally with::

    make -C docs deps
    make -C docs html      # output in docs/_build/html
