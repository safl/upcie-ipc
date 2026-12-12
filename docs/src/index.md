# upcie-ipc: the uPCIe device server protocol

```{only} html
[![verify](https://github.com/safl/upcie-ipc/actions/workflows/verify.yml/badge.svg)](https://github.com/safl/upcie-ipc/actions/workflows/verify.yml)
[![docs](https://github.com/safl/upcie-ipc/actions/workflows/docs.yml/badge.svg)](https://safl.dk/upcie-ipc)
[![license](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](https://github.com/safl/upcie-ipc/blob/main/LICENSE)
```

upcie-ipc is a protocol and a set of header-only C libraries. A device server
is a process that owns PCIe devices. The protocol specifies how the device
server lets other processes, the clients, drive the devices. The libraries
implement the protocol on top of [uPCIe](https://github.com/safl/upcie). A
client attaches to a device, maps the client's memory into the device's IOMMU
address space, and gets the device's queues. The server keeps the device open,
keeps clients apart, and releases what a client held when the client
disconnects or dies.

upcie-ipc installs its headers into `include/upcie/`, beside uPCIe's headers:

`upcie_ring.h`
: The layout of a ring shared by one producer and one consumer. Either party
  may be a CPU thread, a GPU kernel or a device.

`upcie_ipc_msg.h`
: The messages of the protocol, with their layout asserted offset by offset.

`upcie_ipc.h`
: The client: connect, attach to a device, map memory, allocate queue pairs.

`upcie_ipc_mem.h`
: The client's view of the server's heap and of the memory the client maps.

`upcie_server.h`
: A server base that answers the protocol and calls a driver of the device
  class for what is particular to the device class.

`upcie_ipc_conform.h`
: Checks of a server against those requirements of the protocol that a
  client can observe.

`upcie_ipc_all.h` includes uPCIe's umbrella header and then the six headers
above. A Meson project takes upcie-ipc with `dependency('upcie-ipc')`. That
dependency includes the uPCIe dependency; see {doc}`build-and-test`.

```{toctree}
:maxdepth: 2
:caption: Reference

upcie_ipc
tools
api
build-and-test
```
