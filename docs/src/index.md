# upcie-ipc: the uPCIe device server protocol

```{only} html
[![verify](https://github.com/safl/upcie-ipc/actions/workflows/verify.yml/badge.svg)](https://github.com/safl/upcie-ipc/actions/workflows/verify.yml)
[![docs](https://github.com/safl/upcie-ipc/actions/workflows/docs.yml/badge.svg)](https://safl.dk/upcie-ipc)
[![license](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](https://github.com/safl/upcie-ipc/blob/main/LICENSE)
```

upcie-ipc is the protocol by which a process that owns PCIe devices, a device
server, lets other processes drive them, and a set of header-only C libraries
that implement it on top of [uPCIe](https://github.com/safl/upcie). A client
attaches to a device, maps its memory into the device's IOMMU address space,
and gets the device's queues; the server keeps the device open, keeps clients
apart, and recovers what a client leaves behind when it goes away.

The headers install into `include/upcie/` beside uPCIe's own:

`upcie_ring.h`
: The layout of a ring shared by a producer and a consumer, which may be a
  device or a GPU kernel.

`upcie_ipc_msg.h`
: The messages of the protocol, with their layout asserted offset by offset.

`upcie_ipc.h`
: The client: connect, attach to a device, map memory, allocate queue pairs.

`upcie_ipc_mem.h`
: The client's view of the server's heap and of the memory it maps.

`upcie_server.h`
: A server base that answers the protocol and calls a driver of the device
  class for what is particular to it.

`upcie_ipc_conform.h`
: Checks of a server against the requirements of the protocol that a client
  can observe.

`upcie_ipc_all.h` includes uPCIe's umbrella header and then all of the above.
A Meson project takes upcie-ipc with `dependency('upcie-ipc')`, which brings
uPCIe along; see {doc}`build-and-test`.

```{toctree}
:maxdepth: 2
:caption: Reference

upcie_ipc
tools
api
build-and-test
```
