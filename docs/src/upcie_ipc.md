# uPCIe device server protocol

Status: version 0.1, a draft. The protocol is in no upcie-ipc release. While the
major version is 0, each minor version may change operations and layouts, as
section 12 says.

## Abstract

This document specifies the uPCIe device server protocol, the protocol
between a device server and its clients. The protocol's C definitions carry
the prefix `upcie_ipc`. A device server is a process that holds PCIe devices,
bound to `vfio-pci` or `uio_pci_generic`, and the IOMMU's address space the
devices are in. Client processes on the same host use the devices through the
device server. The protocol covers what every such server does around its
device: version negotiation, admission, device and region information, DMA
memory, the ownership of mappings, status, and the release of what a client
held. Everything specific to a class of device travels in one operation whose
payload the protocol does not define.

## 1. Introduction

Three classes of server use the protocol. An NVMe server gives a client the
BAR and the address space, and the client submits its own I/O. A GPU server
gives a client nothing of the device, and every operation passes through the
server. A NIC server gives a client part of the device. The protocol serves
all three because the protocol does not model the device. The server's domain
models the device.

The protocol uses the layout of vfio-user's messages where the two protocols
do the same work, so that a vfio-user server can forward a guest's memory to a
device server unchanged in layout. The protocol is not vfio-user. In vfio-user
the server emulates a device for one client, and that client holds the memory
and the IOMMU. In this protocol the server holds physical devices and the
IOMMU, and serves more than one client.

The structures, enumerations and constants in this document are included
from `include/upcie/upcie_ipc_msg.h` in the upcie-ipc repository. That header
asserts the size of every structure and the offset of every field.
`include/upcie/upcie_ipc.h` implements the client, and
`include/upcie/upcie_server.h` implements the server.
`include/upcie/upcie_ipc_conform.h` checks a server against the requirements
of sections 3 to 7 that a client can observe without a device or a domain: how
the server settles the version, the states of a connection, malformed and
posted messages, and the statuses of commands that are short, of an unknown
operation, or about a device that the server does not have or that the client
is not attached to. `include/upcie/upcie_ipc_conform.h` also checks that
`UPCIE_IPC_OP_DEVICE_MEM_FREE` and `UPCIE_IPC_OP_DEVICE_MEM_EXPORT` of a
region the client does not have fail, and that `UPCIE_IPC_OP_DEVICE_MEM_ALLOC`
with arguments that no allocation satisfies fails, on device 0 when the server
attaches the client to device 0. `include/upcie/upcie_ipc_conform.h` checks no
other operation on a device the client is attached to, nor the notices of
section 7, nor a domain's commands. `upcie conform <socket>` runs the checks of
`include/upcie/upcie_ipc_conform.h` against the server listening at the
socket.

## 2. Conventions and terminology

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT", "SHOULD",
"SHOULD NOT", "RECOMMENDED", "NOT RECOMMENDED", "MAY", and "OPTIONAL" in this
document are to be interpreted as described in BCP 14 (RFC 2119, RFC 8174)
when, and only when, they appear in all capitals, as shown here.

Server
: The process that holds the devices and the devices' address spaces, and
  listens on a unix socket.

Client
: A process connected to the server, admitted with full access.

Observer
: A process connected to the server, admitted to read status only.

Domain
: The part of a server that is specific to its class of device, such as NVMe
  queues or GPU contexts. A server serves one domain.

Command, reply, notice
: A command asks for a reply. A reply answers the command with the same
  `msg_id`. A notice is a command from the server to which the client sends no
  reply.

Address space
: The addresses at which a device reaches memory: an iommufd IOAS, a vfio
  type1 container, physical memory without an IOMMU, or a device's own
  addresses, such as a GPU's virtual addresses of a context. A server holds
  one or more address spaces. Each client's attachment to a device is in one
  address space: the device's address space, or an address space the server
  gives that attachment alone, such as a GPU context per client.

Heap
: DMA memory the server allocated and shares with its clients, as one
  descriptor, in the address spaces that hold the heap.

Channel
: A pair of rings in memory the server shares with one client. The rings carry
  the requests of the server's domain and the completions of those requests,
  as section 11 describes.

Region
: Memory of a client's that the server names by a handle, as section 11
  describes.

All integers are in the host's byte order, since both ends run on one host.
Offsets and sizes are in bytes.

A field named `_rsvd` MUST be zero when sent and MUST be ignored when
received.

A structure marks each field that only one direction uses with "Command:"
or "Reply:". A receiver MUST ignore the fields of the other direction,
whatever they hold, and the rules below apply to the fields of the message's
own direction only.

A field that holds a value of an enumeration, such as `kind`,
`aspace_kind`, `iova_policy` or `backend`, MUST hold a value the agreed minor
version defines. A server MUST fail a command that holds another value with
`EINVAL`, except in `op`, for which section 6 gives `ENOSYS`. A client MUST
treat a reply that holds another value in a field the client acts on, such as
`aspace_kind` and `iova_policy` in the reply to `UPCIE_IPC_OP_ATTACH`, as
malformed, and MUST NOT use what the reply passes. The status of section 9 is
for display, and a reader of the status MUST NOT reject the status for such a
value.

A `char` array, such as `bdf`, `domain_name` or `name`, holds a string of at
most the array's length minus one bytes, with every byte after the string NUL.
A receiver MUST treat a message with such an array that holds no NUL as
malformed, except in the status of section 9, where the reader takes the
whole array.

The heap, a device's BARs, memory mapped with `UPCIE_IPC_OP_DMA_MAP` and a
channel's memory are shared memory: devices, the server and other clients
write shared memory while a process reads it. An implementation MUST access
shared memory by volatile or atomic accesses, or by copying the memory out,
and MUST NOT assume that two reads of the same shared memory give the same
value. In Rust this requirement rules out a reference, `&` or `&mut`, to a
type in shared memory that is not atomic; a reference to an atomic type, such
as the reference `AtomicU64::from_ptr()` returns, is how Rust makes an atomic
access. A server that checks what a client wrote in shared memory MUST copy
the data out first and check the copy.

## 3. Transport

Messages travel on a unix socket of type `SOCK_SEQPACKET`, one message per
packet. A message and the descriptors it carries, passed as `SCM_RIGHTS`,
arrive together or not at all.

A client in the server's own process speaks the protocol as any other client
does, on one end of a socket pair whose other end the server serves. The
server MUST admit that client by the client's credentials and MUST release
what the client holds when the client's connection closes, as for a client in
another process. A process that has no thread for the server steps the server
while the process's client waits for a reply.

A receiver MUST receive with `MSG_CMSG_CLOEXEC`, so that no descriptor reaches
a child process before the receiver has taken the descriptor. A receiver MUST
treat as malformed a message whose data or descriptors were cut (`MSG_TRUNC`,
`MSG_CTRUNC`), which is shorter than the header, whose length differs from
`nbytes`, which carries a number of descriptors other than `nfds`, or which is
longer or carries more descriptors than the limits in force, as below. The
receiver MUST close every descriptor that arrived with the malformed message.
A server MUST end the connection. A client ends the connection. A receive of
zero bytes means that the peer closed the connection. A command whose
operation carries no descriptor, and that comes with descriptors within the
limits, is not malformed: the server MUST close those descriptors and MUST
answer the command as the server answers the same command without descriptors.

A server MUST decide whether to admit a connection, by the peer's credentials
(`SO_PEERCRED`), before the server reads from the connection. A server that
holds as many connections as the server serves MUST close a new connection
without reading from the new connection. The client cannot tell that close
from the close of a connection the server does not admit. A server SHOULD
admit, by default, only peers of its own user id. A server that does not admit
a peer MUST either close the connection without reading from the connection,
or read only the peer's `UPCIE_IPC_OP_VERSION`, answer that command with
`EACCES` and a reason text, as section 4 describes, not wait for the peer's
socket to take the reply, and close the connection.

A client MUST check the server's credentials before the client sends
`UPCIE_IPC_OP_VERSION`, and MUST NOT send `UPCIE_IPC_OP_VERSION` to a server
that runs as neither root nor the client's own user, unless the client is told
to trust another user. The server's socket can be in a directory that other
users can write, and the client maps memory that the server passes to the
client.

Before `UPCIE_IPC_OP_VERSION` has been answered, a message MUST NOT be longer
than `UPCIE_IPC_MSG_NBYTES_BASE` nor carry more than `UPCIE_IPC_FDS_BASE`
descriptors. After the answer, an end MUST NOT send a message that exceeds the
agreed limits.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** The longest message before VERSION */"
:end-at: "#define UPCIE_IPC_DOMAIN_NAME_NBYTES "
```

## 4. The message header

Every message starts with this header.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_hdr {"
:end-at: "};"
```

The type of the message is in bits 0 to 3 of `flags`, and the flags are in the
bits above bit 3.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** Bits 0 to 3 of flags: the message's type */"
:end-at: "#define UPCIE_IPC_HDR_FLAG_ERROR "
```

`nbytes` MUST be the length of the whole message, this header included, and
`nfds` MUST be the number of descriptors the message carries. `_rsvd` MUST be
zero.

A client MUST choose `msg_id` for each command, and the server MUST return
that `msg_id` in the reply, with the command's `op` and `dev_index`. A reply
MUST have `UPCIE_IPC_HDR_TYPE_REPLY`, and the reply's `error` MUST be zero
unless the reply has `UPCIE_IPC_HDR_FLAG_ERROR`. A client MUST fail the
request with `EPROTO` when the reply's `msg_id` or `op` differs from the
command's, or when the reply's `error` and `UPCIE_IPC_HDR_FLAG_ERROR`
disagree.

A receiver MUST treat as malformed a message of a type other than
`UPCIE_IPC_HDR_TYPE_COMMAND` and `UPCIE_IPC_HDR_TYPE_REPLY`, a command with
`UPCIE_IPC_HDR_FLAG_ERROR`, and a reply with `UPCIE_IPC_HDR_FLAG_NO_REPLY`. A
server MUST answer a malformed message with `EPROTO` and close the connection,
as section 5 says for a message that is not a command. A client that receives
a malformed message MUST fail the request the client waits for with `EPROTO`.

The successful reply to `UPCIE_IPC_OP_DEVICE_RESET`, `UPCIE_IPC_OP_DETACH`,
`UPCIE_IPC_OP_DMA_UNMAP`, `UPCIE_IPC_OP_HEAP_FREE`,
`UPCIE_IPC_OP_CHANNEL_DESTROY` and `UPCIE_IPC_OP_DEVICE_MEM_FREE` is the
header alone. The successful reply to
`UPCIE_IPC_OP_STATUS` and `UPCIE_IPC_OP_DOMAIN` is as long as its content. The
successful reply to `UPCIE_IPC_OP_DEVICE_GET_INFO` and
`UPCIE_IPC_OP_DEVICE_GET_REGION_INFO` is the operation's structure and the
information after the structure, up to `argsz`. The successful reply to
`UPCIE_IPC_OP_CHANNEL_CREATE` is the operation's structure and MAY carry a
payload of the domain's after the structure. The successful reply to every
other operation is exactly the operation's structure. A client MUST fail the
request with `EPROTO` when a successful reply is shorter than this paragraph
gives for the reply's operation, or longer than the room the client made for
the reply.

A server MUST answer a failed command with `UPCIE_IPC_HDR_FLAG_ERROR` and a
positive errno in `error`. A failed command's reply MUST NOT carry a payload,
unless the section on the command's operation says that the failed reply
carries one; `UPCIE_IPC_OP_VERSION` is the only operation whose failed reply
carries a payload. After that payload, a failed reply MAY carry a
NUL-terminated reason text for a person to read, of at most
`UPCIE_IPC_ERROR_TEXT_NBYTES` bytes, the NUL included. A client MUST NOT act
on the text, MUST take the errno as the outcome, and MUST accept a failed
reply up to `UPCIE_IPC_ERROR_TEXT_NBYTES` bytes longer than the reply the
client expects. A client that receives a text without a NUL, or a text longer
than `UPCIE_IPC_ERROR_TEXT_NBYTES` bytes, MUST cut the text to
`UPCIE_IPC_ERROR_TEXT_NBYTES` bytes, the NUL included, and the errno stands.

A server MUST answer a connection's commands in the order the server received
them. The server MAY take as long as it needs to answer one command, and MUST
NOT read the connection's next command until the server has answered. A client
therefore cannot cancel a command with another command; a client that stops
waiting for a reply closes the connection.

`dev_index` names one of the server's devices, counted from zero. A server
MUST answer an operation about a device with `ENODEV` when no device has the
index in `dev_index`.

## 5. The connection

A connection is in one of these states.

```{mermaid}
stateDiagram-v2
    [*] --> Admitted: admitted
    Admitted --> Client: VERSION
    Admitted --> Observer: VERSION, as observer
    Admitted --> Closed: other, EPROTO
    Client --> Client: any operation
    Observer --> Observer: observable operation
    Client --> Closed: not a command, EPROTO
    Observer --> Closed: not a command, EPROTO
    Closed --> [*]
```

Either end MAY close the connection in any state.

| State | Entered when | The connection MAY send |
|---|---|---|
| Admitted | the server accepts and admits the connection | `UPCIE_IPC_OP_VERSION` only |
| Client | the server answers `VERSION` without `UPCIE_IPC_VERSION_FLAG_OBSERVER` | every operation |
| Observer | the server answers `VERSION` with `UPCIE_IPC_VERSION_FLAG_OBSERVER`, because the server admitted the peer as an observer or the peer asked to be an observer | the observable operations of section 6 |
| Closed | either end closes the connection, or the server ends the connection | nothing |

A server MUST answer a command other than `UPCIE_IPC_OP_VERSION` in the
Admitted state with `EPROTO` and close the connection, and MUST do the same
for a `VERSION` in any other state. A server MUST answer a message that is not
a command with `EPROTO` and close the connection. When an observer sends an
operation that an observer MUST NOT send, the server MUST answer with `EPERM`.

A client is attached to a device after `UPCIE_IPC_OP_ATTACH` for that device
succeeds. The first `UPCIE_IPC_OP_ATTACH` that succeeds gives the client its
arrangement and the IOVA policy. A server MUST answer
`UPCIE_IPC_OP_HEAP_ALLOC` with `EPERM` before the client's first
`UPCIE_IPC_OP_ATTACH` that succeeds, and
`UPCIE_IPC_OP_DEVICE_GET_REGION_INFO`, `UPCIE_IPC_OP_DEVICE_REGION_EXPORT`,
`UPCIE_IPC_OP_DEVICE_RESET`, `UPCIE_IPC_OP_DMA_MAP`,
`UPCIE_IPC_OP_MAP_REPORT`, `UPCIE_IPC_OP_CHANNEL_CREATE`,
`UPCIE_IPC_OP_DEVICE_MEM_ALLOC` and `UPCIE_IPC_OP_DETACH` with `EPERM` for a
device the client is not attached to,
except `UPCIE_IPC_OP_DEVICE_RESET` of a device marked
`UPCIE_IPC_DEV_FLAG_FAILED`, as the section on `UPCIE_IPC_OP_DEVICE_RESET`
says. The client stays attached until `UPCIE_IPC_OP_DETACH` for the
device succeeds, or the connection closes.

When the connection closes, the server MUST release what the client held, as
section 10 describes.

### Devices that come and go

A server MAY add a device, and MAY remove one, at any time, for example when a
device is plugged in or unplugged. The server MUST add a device at the lowest
free index and MUST send every connected client an `UPCIE_IPC_OP_DEVICE_EVENT`
notice with `UPCIE_IPC_DEVICE_EVENT_ADDED`, as section 7 says.

Before the server removes a device that is still present, the server MUST stop
the device's DMA. The server's domain fails what the device held of each
client, and lets go of the regions that the failed requests held, as section
11 says. The server MUST then mark the device `UPCIE_IPC_DEV_FLAG_REMOVED` in
the status, and MUST send every connected client an
`UPCIE_IPC_OP_DEVICE_EVENT` notice with `UPCIE_IPC_DEVICE_EVENT_REMOVED`. From
then on the server MUST answer every operation that names the device with
`ENODEV`, except `UPCIE_IPC_OP_DETACH` and `UPCIE_IPC_OP_CHANNEL_DESTROY`, and
MUST answer `UPCIE_IPC_OP_DEVICE_MEM_EXPORT` of the device's memory with
`ENODEV`. The server MUST serve `UPCIE_IPC_OP_DEVICE_MEM_FREE` of the device's
memory.

A removed device's index is free once no client is attached to the removed
device, no client holds a mapping made with a command that named the removed
device, and no reset of the removed device is in progress. Until then, the
server MUST NOT give the index to another device, so that an index never names
two devices to one client. A client attached to a removed device destroys the
client's channels on that device, frees the client's memory of that device and
detaches from the device, or closes the connection.

### Devices that fail

A server MUST mark a device `UPCIE_IPC_DEV_FLAG_FAILED` when the device
reports an error, such as an error that AER reports, when the server finds the
device broken, or when the server stops the device's DMA in a release, as
section 10 says. The server MUST then answer the operations that section 10
lists for the device with `EIO` until a reset succeeds that the server began
after the server last marked the device, or until the server sets the device
up again and clears the flag. When the server marks a device
that was not marked `UPCIE_IPC_DEV_FLAG_FAILED` before, the server MUST send
every connected client an `UPCIE_IPC_OP_DEVICE_EVENT` notice with
`UPCIE_IPC_DEVICE_EVENT_FAILED`. A client MAY then reset the device, as the
section on `UPCIE_IPC_OP_DEVICE_RESET` says.

## 6. Operations

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "enum upcie_ipc_op {"
:end-at: "};"
```

An observer MAY send `UPCIE_IPC_OP_DEVICE_GET_INFO` and `UPCIE_IPC_OP_STATUS`,
and the `UPCIE_IPC_OP_DOMAIN` commands that the server's domain defines as
open to an observer, such as a subscription to the domain's notices, and MUST
NOT send any other operation. A server MUST answer `UPCIE_IPC_OP_STATUS` with
`EPERM` to an observer that the server would give
`UPCIE_IPC_ARRANGEMENT_MEDIATED`, as the section on `UPCIE_IPC_OP_STATUS`
says. `upcie_ipc_op_observable()` returns 1 for
`UPCIE_IPC_OP_DEVICE_GET_INFO`, `UPCIE_IPC_OP_STATUS` and
`UPCIE_IPC_OP_VERSION`. A connection sends `UPCIE_IPC_OP_VERSION` once, before
the connection becomes an observer, as section 5 says. An observer posts no
command.

A command MUST be at least as long as the structure of the command's
operation, given below. `upcie_ipc_op_cmd_nbytes()` returns that length.

```{doxygenfunction} upcie_ipc_op_observable
```

```{doxygenfunction} upcie_ipc_op_cmd_nbytes
```

### Statuses

A server MUST answer a failed command with an errno in `error`, as section 4
says. A server MUST answer with the statuses in the table below, and with the
statuses that the section on each operation lists, under the conditions given.
The statuses in this table apply to every operation, and the section on each
operation lists only the statuses specific to that operation. NVMe separates
its generic command statuses from the statuses of each command in the same
way. The "Closes" column says whether the server closes the connection after
the reply; after a status that is not in this table the server MUST NOT close
the connection, unless the section on the operation says that the server does.

| errno | Closes | When |
|---|---|---|
| `EPROTO` | yes | the message is not a command, the command comes before `VERSION`, or a `VERSION` comes after it |
| `EINVAL` | no | the command is shorter than its operation's structure |
| `ENODEV` | no | `DEVICE_GET_INFO`, `DEVICE_GET_REGION_INFO`, `DEVICE_REGION_EXPORT`, `DEVICE_RESET`, `ATTACH`, `DETACH`, `DMA_MAP`, `MAP_REPORT`, `CHANNEL_CREATE`, `DEVICE_MEM_ALLOC`, or a `DOMAIN` command that acts on a device, names no device with `dev_index`; for each of these but `DETACH`, also when `dev_index` names a device marked `UPCIE_IPC_DEV_FLAG_REMOVED`; and `DEVICE_MEM_EXPORT` names memory of a device marked `UPCIE_IPC_DEV_FLAG_REMOVED` |
| `EIO` | no | `DEVICE_GET_REGION_INFO`, `DEVICE_REGION_EXPORT`, `ATTACH`, `DMA_MAP`, `CHANNEL_CREATE`, `DEVICE_MEM_ALLOC`, or a `DOMAIN` command that acts on a device, names a device marked `UPCIE_IPC_DEV_FLAG_FAILED`, or `DEVICE_MEM_EXPORT` names memory of such a device, as section 10 says |
| `EPERM` | no | an observer sends an operation that an observer MUST NOT send, or a client sends an operation that requires an attachment, as section 5 says, and the client does not have that attachment |
| `ENOSYS` | no | the server does not know the operation |
| `EMSGSIZE` | no | the reply would be longer, or carry more descriptors, than agreed |

A server that knows an operation and does not serve the operation, such as
`UPCIE_IPC_OP_DMA_MAP` in a server that maps no passed memory, MUST answer the
operation with the status that the section on the operation lists for that
case, in a failed reply, and MUST NOT close the connection. `ENOSYS` in this
table is for an operation the server does not know.

Where more than one status applies, a server SHOULD answer the first
applicable status in this order: `EPROTO`; `EPERM` for an observer; `ENOSYS`;
`EINVAL` for a short command; `ENODEV`; `EPERM` for a device the client is not
attached to; `EIO`; then the operation's own. `UPCIE_IPC_OP_DEVICE_MEM_EXPORT`
names the device through the command's `region`, so for that operation a
server SHOULD answer `ENODEV` and `EIO` after the operation's `EOPNOTSUPP`,
after `EINVAL` for `flags` or a zero `nbytes`, and after `ENOENT`, and MUST
answer `ENOENT` before `EACCES` and `ERANGE`. A client MUST NOT depend on
which of the applicable statuses the server answers.

When a posted command fails, the server MUST close the connection, whatever
the status, unless the server's domain reports the failure in a notice, as
section 7 says. A server MAY answer an errno that neither this table nor the
section on the operation lists, such as an errno of a domain; a client MUST
treat that errno as the command's failure.

### UPCIE_IPC_OP_VERSION

A client MUST send this operation first, with the client's major and minor
version and the client's limits. The layout of the message is the same in
every version. Neither the command nor the reply carries a descriptor.

The server MUST answer with the same major version, a minor version no higher
than the proposed one, the proposed minor version itself while the major
version is 0, the server's own limits, the page sizes of the server's IOMMU in
`pgsizes`, and the name and version of the server's domain in `domain_name`,
NUL-terminated. Both ends MUST then use the smaller of each limit. A client
MUST fail with `EPROTO`, and close the connection, on a reply whose limits are
below `UPCIE_IPC_MSG_NBYTES_BASE` or `UPCIE_IPC_FDS_BASE`. The reply to a
failed `VERSION` is the only failed reply that carries a payload: the whole
`struct upcie_ipc_version`, with the server's major and minor version and
limits, and zeros elsewhere. The server MUST close the connection after
sending that reply.

A client that sets `UPCIE_IPC_VERSION_FLAG_OBSERVER` in `flags` asks to be an
observer, for example a process that only queries the status and MUST NOT
become a client. The server MUST then make the connection an observer and set
`UPCIE_IPC_VERSION_FLAG_OBSERVER` in the reply's `flags`, and a client that
asked and receives a reply without that flag MUST close the connection. A
client MUST check `domain_name` before the client sends `UPCIE_IPC_OP_DOMAIN`.

A `pgsizes` of zero lists no page sizes: the server has no IOMMU, or
maps no passed memory. A client MUST accept a zero `pgsizes`,
and learns whether the server maps the client's memory from the reply to
`UPCIE_IPC_OP_DMA_MAP`.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_version {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** Command: the client asks to be an observer; reply: the connection is one */"
:end-at: "#define UPCIE_IPC_VERSION_FLAG_OBSERVER "
```

Statuses specific to this operation:

* `EINVAL`: the command is shorter than `struct upcie_ipc_version`, or
  proposes limits below `UPCIE_IPC_MSG_NBYTES_BASE` or `UPCIE_IPC_FDS_BASE`;
  the server closes the connection.
* `EPROTONOSUPPORT`: the server does not speak the proposed major version, or,
  while the major version is 0, the proposed minor version; the reply carries
  the version the server speaks, and the server closes the connection.
* `EACCES`: the server does not admit the peer, as section 3 says; the server
  closes the connection.

### UPCIE_IPC_OP_DEVICE_GET_INFO

The payload has the layout of `struct vfio_device_info` of `<linux/vfio.h>`,
and capabilities follow that structure, at `info.cap_offset` from the start of
`info`, sized by `argsz` as for `UPCIE_IPC_OP_DEVICE_GET_REGION_INFO`. The
operation is about the device that `dev_index` names, and the server MUST
answer the operation whether the client is attached to the device or not.
Neither the command nor the reply carries a descriptor.

Statuses specific to this operation:

* `EINVAL`: `info.argsz` is smaller than `struct vfio_device_info`.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_device_info {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_vfio_device_info {"
:end-at: "};"
```

Each capability starts with `struct upcie_ipc_info_cap_hdr`, which has the
layout of `struct vfio_info_cap_header`. Each capability is 8-byte aligned and
at a larger offset than the capability before it. Capability IDs from
`UPCIE_IPC_INFO_CAP_ID_BASE` upwards are the protocol's, and a server MUST NOT
pass a kernel capability with such an ID. A client MUST skip a capability it
does not know.

A server MUST give `UPCIE_IPC_DEVICE_INFO_CAP_PROPS`, the properties that a
device has whatever the server's domain is. A server MAY give
`UPCIE_IPC_DEVICE_INFO_CAP_DOMAIN`, whose `version` is the domain's major
version and whose payload after the header the domain defines.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_info_cap_hdr {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_device_props {"
:end-at: "};"
```

### UPCIE_IPC_OP_DEVICE_GET_REGION_INFO

The payload has the layout of `struct vfio_region_info`, and capabilities MAY
follow that structure, at `info.cap_offset` from the start of `info`. The
client MUST set `info.argsz` to the room the client has. When the information
does not fit, the server MUST answer with the `argsz` that the information
needs and no capabilities, and the client MAY ask again. Both ends MUST size
the payload by `argsz`, not by the size of the structure. The client MUST be
attached to the device that `dev_index` names.

When `info.flags` has `VFIO_REGION_INFO_FLAG_MMAP`, the reply carries one
descriptor, and the region is at `info.offset` in that descriptor. A
`VFIO_REGION_INFO_CAP_SPARSE_MMAP` capability names the parts of the region a
client MAY map, all in that one descriptor. Under vfio-pci the descriptor is
the vfio device's own descriptor, through which a process also reaches the
device's other regions, the device's interrupts and the device's reset; a
server MUST NOT pass that descriptor to a client that the server does not
trust with the whole device.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_region_info {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_vfio_region_info {"
:end-at: "};"
```

Statuses specific to this operation:

* `EINVAL`: `info.argsz` is smaller than `struct upcie_ipc_vfio_region_info`.
* `ENOSYS`: the server gives no region information.

### UPCIE_IPC_OP_DEVICE_RESET

The command and the reply are the header alone. The client MUST be attached to
the device that `dev_index` names, unless the device is marked
`UPCIE_IPC_DEV_FLAG_FAILED`, since no client can attach to a device marked so; a
client in `UPCIE_IPC_ARRANGEMENT_MEDIATED` MUST NOT reset a device, whether the
device is marked `UPCIE_IPC_DEV_FLAG_FAILED` or not. A server MUST NOT reset a
device that another client is attached to, unless the device is marked
`UPCIE_IPC_DEV_FLAG_FAILED` and so serves no client. A server MUST NOT begin a
reset of a device before another reset of the device that the server began has
succeeded or failed, whether or not the client that sent the other reset is
still connected. A server MUST NOT answer a reset with success while the device
holds a queue or other DMA state that was set up before the reset, apart from
the device's access to memory of the device, which the server restores as the
section on `UPCIE_IPC_OP_DEVICE_MEM_ALLOC` says. A reset that succeeds MUST
clear `UPCIE_IPC_DEV_FLAG_FAILED`, unless the server marked the device
`UPCIE_IPC_DEV_FLAG_FAILED` after the reset began. A client learns from
`UPCIE_IPC_OP_STATUS` whether a reset that succeeded cleared the flag, and MAY
reset the device again when the flag is still set.

Statuses specific to this operation:

* `EBUSY`: another client is attached to the device, and the device is not
  marked `UPCIE_IPC_DEV_FLAG_FAILED`; or another reset of the device is in
  progress. A client answered `EBUSY` for a device marked
  `UPCIE_IPC_DEV_FLAG_FAILED` MAY send the reset again, and learns from
  `UPCIE_IPC_OP_STATUS` whether the other reset cleared the flag.
* `ENOSYS`: the server cannot reset the device.

### UPCIE_IPC_OP_DMA_MAP

The command carries one descriptor: a memfd, or a dma-buf with
`UPCIE_IPC_DMA_MAP_FLAG_DMABUF`. Under `UPCIE_IPC_IOVA_POLICY_VA` the client
gives the IOVA in `address`, unless the client sets
`UPCIE_IPC_DMA_MAP_FLAG_ANY_IOVA`. Under the other policies, and when the
client sets `UPCIE_IPC_DMA_MAP_FLAG_ANY_IOVA`, the server MUST choose the
IOVA, MUST ignore `address`, and MUST return the IOVA in `address`. A client
SHOULD set `UPCIE_IPC_DMA_MAP_FLAG_ANY_IOVA` for a dma-buf. A dma-buf has no
address in the client, and the server can map a dma-buf for more than one
device or client. `dev_index` names the device for which the client maps the
memory, and the client MUST be attached to that device. The mapping is in the
address space of that attachment, and belongs to the client. The reply carries
no descriptor.

A server MUST fail a `UPCIE_IPC_OP_DMA_MAP` whose IOVA the client chose, when
that IOVA overlaps a mapping or the heap in the same address space, or is an
IOVA that the address space does not allow. A client that chooses IOVAs learns
the allowed ranges only from that failure. In `desc_offset` the reply names
the mapping's description in the heap, or gives `UPCIE_IPC_DMA_MAP_NO_DESC`
when the IOVA is all a client needs. Without an IOMMU the description is a
table of physical addresses, one per granule. The reply also gives the
mapping's region handle, as section 11 describes. To a client in
`UPCIE_IPC_ARRANGEMENT_MEDIATED` the server MUST answer `desc_offset` as
`UPCIE_IPC_DMA_MAP_NO_DESC`, and `address` as zero unless the mapping is in an
address space of `UPCIE_IPC_ASPACE_KIND_DEVICE`, since without an IOMMU both
fields would give the client physical addresses. In an address space of
`UPCIE_IPC_ASPACE_KIND_DEVICE` the server MUST answer the mapping's address in
that address space, as section 11 describes.

The device MUST NOT reach memory in a way the client cannot. For a descriptor
that is not a dma-buf, a server MUST answer `EACCES` in two cases. In the
first case the flags hold `UPCIE_IPC_DMA_MAP_FLAG_READ` and the descriptor is
open for writing only. In the second case the flags hold
`UPCIE_IPC_DMA_MAP_FLAG_WRITE`, and the descriptor is not open for reading and
writing or the memory is sealed with `F_SEAL_WRITE` or `F_SEAL_FUTURE_WRITE`.
A dma-buf's exporter decides how a device can reach the dma-buf. A server MUST
NOT treat a descriptor as a dma-buf because the client sets
`UPCIE_IPC_DMA_MAP_FLAG_DMABUF`. The server MUST apply the two checks above to
every descriptor on which `F_GET_SEALS` succeeds, whether the client sets the
flag or not. For a descriptor on which `F_GET_SEALS` fails, the server MUST
answer `EACCES` without the flag, and with the flag MUST map the descriptor
only through a kernel interface that fails for a descriptor that is not a
dma-buf.

A client's descriptor can be a file of a file system that the client serves,
for example through FUSE, and the client can then delay any call that reaches
the file system. A server MUST NOT make a call that reaches the file system,
such as `fstat()` or `fstatfs()`, on a descriptor before the server knows the
descriptor to be memory or a dma-buf, on a thread that serves other clients.
Closing the descriptor reaches the file system too, and closing the last
reference to a socket the client set to linger waits out the linger time.
Neither wait can be avoided, so a server SHOULD close the descriptors that a
client sent on a thread that serves no client, including the descriptors of a
message that the server fails or treats as malformed. Closing a connection's
socket releases the descriptors of messages the server has not received, so a
server SHOULD close the socket of every connection on such a thread too,
including the socket of a connection that the server does not admit. A close
of a FUSE file can wait without bound, and delays every close queued behind
it. A server therefore SHOULD close the descriptors of each user separately
from the descriptors of other users, so that a close that waits delays only
closes of the same user. The server SHOULD bound the number of descriptors of
each user that wait to be closed, and MUST read no more from a connection of a
user whose descriptors are at that bound. A server SHOULD turn off `SO_LINGER`
on a socket that a client sent before the server closes that socket. A user at
the bound can still open and drop connections, each a socket to close, so a
server MUST NOT queue the close of a descriptor of a user at the bound. The
server MUST keep such descriptors open until the user is below the bound, and
MUST accept no connection while the descriptors that the server keeps open in
this way could exceed a limit of the server's own.

`fcntl()` with `F_GETFL` or `F_GET_SEALS` reaches no file system, and
`F_GET_SEALS` succeeds on shmem and hugetlbfs memory only. This version of the
protocol names no call that tells a dma-buf from a file without reaching the
file system, so a server learns that a descriptor is a dma-buf only from the
kernel interface that maps the descriptor. A server that maps the memory for
accesses by the server's own CPU MAY require `F_SEAL_SHRINK`, since a client
that shrinks a memfd makes those accesses fault.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_dma_map {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** The device may read it */"
:end-at: "#define UPCIE_IPC_DMA_MAP_NO_DESC "
```

Statuses specific to this operation:

* `EOPNOTSUPP`: the server maps no passed memory.
* `EPERM`: the client is not attached to the device `dev_index` names.
* `EINVAL`: `argsz` is smaller than the payload or larger than the command
  after the header, the command carries a number of descriptors other than
  one, `size` is zero, `flags` holds an undefined bit or neither
  `UPCIE_IPC_DMA_MAP_FLAG_READ` nor `UPCIE_IPC_DMA_MAP_FLAG_WRITE`,
  `page_size` is neither zero nor a power of two, or the IOVA the client chose
  wraps around or lies where the address space allows no mapping, as in a
  reserved range.
* `EEXIST`: the range overlaps a mapping or the heap.
* `EACCES`: the descriptor does not allow the access the flags give the
  device, or the server requires `F_SEAL_SHRINK` and the memory is not sealed
  with it.
* `ENOSPC`: the client holds as many mappings as the server gives one
  client.
* `EDQUOT`: the client's mappings would exceed what the server allows the
  client to pin.

### UPCIE_IPC_OP_DMA_UNMAP

`region` MUST be the handle of a mapping the client made with
`UPCIE_IPC_OP_DMA_MAP`. A server MUST NOT remove a region that the server gave
for a heap allocation, for memory of a device or for memory of the server's
own, nor a mapping the client reported. Neither the command nor the reply
carries a descriptor.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_dma_unmap {"
:end-at: "};"
```

Statuses specific to this operation:

* `EINVAL`: `argsz` is smaller than the payload.
* `ENOENT`: `region` names no current mapping the client made with
  `UPCIE_IPC_OP_DMA_MAP`, for example because `UPCIE_IPC_OP_DETACH` ended the
  mapping together with the mapping's address space.
* `EBUSY`: a request of one of the client's channels, or the server's domain,
  holds the mapping's region, as section 11 describes.

A server that fails to remove the mapping from the address space MUST answer
with the errno of that failure, and MUST leave the mapping and the mapping's
region as they were.

### UPCIE_IPC_OP_ATTACH

The server records the client as a user of the device that `dev_index` names
and answers with the address space of the client's attachment to that device,
and with the heap when that address space holds the heap. The command carries
no descriptor. The reply carries up to two descriptors, in this order: the
heap, when `heap_nbytes` is not zero, and the iommufd or type1 container of
address space 0, when `aspace_fd` is 1. A server MUST NOT pass a descriptor of
another address space, so `aspace_fd` is 1 only for an attachment in address
space 0. A server SHOULD pass the address space's descriptor only to a client
that the server trusts to map memory into that address space. In the command,
`arrangement` is the arrangement the client asks for, or zero for the server's
choice; in the reply, `arrangement` is the arrangement the client has, as
section 11 describes. In the reply, `aspace` is the index of the attachment's
address space, as in `UPCIE_IPC_OP_STATUS`; two attachments of a client share
an address space only when their `aspace` is the same.

A server has at most one heap. An address space holds the heap when the server
has mapped the heap into that address space at the addresses the heap's
description gives, and a server MUST NOT pass the heap for a device whose
address space does not hold the heap. The reply to `UPCIE_IPC_OP_ATTACH` of
each device whose address space holds the heap passes the same heap, and a
client that attaches to more than one such device maps the heap once.

Every client and the server map the heap's memfd, and a client that shrank the
memfd would make the next access to the heap by any client or by the server
fault. A server MUST seal the memfd with `F_SEAL_SHRINK`, `F_SEAL_GROW` and
`F_SEAL_SEAL` before the server passes the memfd. A server that cannot seal
its heap in this way MUST NOT pass the heap, and MUST answer with `EPERM`
every `UPCIE_IPC_OP_ATTACH` that would give the client
`UPCIE_IPC_ARRANGEMENT_DELEGATED`. Before a client maps the heap, the client
MUST fail with `EPROTO` a reply whose heap descriptor is smaller than
`heap_nbytes`, is no memfd, or lacks `F_SEAL_SHRINK` or `F_SEAL_GROW`. The
heap's description is in memory that every client of the heap can write, so a
client MUST read each field of the description once and check that copy.

The seals fix the heap's size and do not fix the heap's pages: a client can
still punch a hole in the heap with `fallocate()`, since no seal both forbids
a hole and allows the clients' writable mappings, and a later access to the
hole by any process can then fault. The clients that a server passes the heap
to are therefore one trust domain over the heap, because the devices of those
clients already reach all of the heap, and section 13 says what a server
requires of these clients.

The heap's description is at `heap_desc_offset` in the heap. The description's
layout is that of `struct hostmem_shared_desc` in uPCIe, and this version of
the protocol does not yet specify that layout. BARs are not part of the reply;
a client asks for BARs with `UPCIE_IPC_OP_DEVICE_GET_REGION_INFO`.

Statuses specific to this operation:

* `EINVAL`: `arrangement` is unknown, or differs from the arrangement an
  earlier `UPCIE_IPC_OP_ATTACH` of the client gave.
* `EPERM`: the server does not give the client
  `UPCIE_IPC_ARRANGEMENT_DELEGATED`: the client asks for
  `UPCIE_IPC_ARRANGEMENT_DELEGATED` and the server gives that client
  `UPCIE_IPC_ARRANGEMENT_MEDIATED`, or the server has a heap that the server
  cannot seal.
* `EOPNOTSUPP`: the client asks for `UPCIE_IPC_ARRANGEMENT_MEDIATED` and the
  server cannot give that arrangement: the server does not limit the bytes a
  client pins, or the server cannot confine the client to the client's own
  memory.

The server MUST answer an `UPCIE_IPC_OP_ATTACH` of a device the client is
attached to as the server answered the first one, and MUST change nothing. The
server's domain MAY fail the first attachment to a device with an errno of the
domain's own, such as `EBUSY` when the device takes one client at a time, or
`EDQUOT` when the client's user holds as much as the domain allows one user. A
failed `UPCIE_IPC_OP_ATTACH` MUST change nothing of the client's.

Under `UPCIE_IPC_IOVA_POLICY_VA` the heap's IOVA is the address of the heap in
the server, and a description by base address names that address. A client
that maps memory at an IOVA equal to the memory's address in the client SHOULD
map the heap at the server's address, so that the client's memory and the heap
do not collide in the address space. A client in the server's own process
finds that address taken by the server's own mapping of the heap, so the
client's memory cannot be at those addresses in that case either.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_attach {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "enum upcie_ipc_aspace_kind {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "enum upcie_ipc_iova_policy {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "enum upcie_ipc_arrangement {"
:end-at: "};"
```

### UPCIE_IPC_OP_DETACH

The client ends the client's attachment to the device that `dev_index` names.
The command and the reply are the header alone. The client MUST have destroyed
the client's channels on the device, and freed the client's memory of the
device with `UPCIE_IPC_OP_DEVICE_MEM_FREE`, first. The client's mappings and
heap allocations stay, since mappings and heap allocations belong to the
address space and the connection. The server MUST release them when the
connection closes, or at `UPCIE_IPC_OP_DMA_UNMAP`, `UPCIE_IPC_OP_MAP_REPORT`
and `UPCIE_IPC_OP_HEAP_FREE`. A later `UPCIE_IPC_OP_ATTACH` of the device is a
first attachment again. A client MAY detach from a device marked
`UPCIE_IPC_DEV_FLAG_REMOVED`, and the detach frees the device's index once no
other client is attached.

A server MAY give an attachment an address space that ends with the
attachment, such as a GPU context made at `UPCIE_IPC_OP_ATTACH` in an address
space of `UPCIE_IPC_ASPACE_KIND_DEVICE`. A mapping in such an address space
cannot outlast the attachment, so the server answers `UPCIE_IPC_OP_DETACH`
with `EBUSY` while the client holds a mapping in that address space, and a
client unmaps first. For a device marked `UPCIE_IPC_DEV_FLAG_REMOVED` or
`UPCIE_IPC_DEV_FLAG_FAILED` the server instead ends those mappings together
with the attachment, and answers a later `UPCIE_IPC_OP_DMA_UNMAP` of one of
those mappings with `ENOENT`. The server never moves such a mapping to another
address.

Memory of the device does not end with the attachment, since the client can
have exported a range of the memory. The server answers `UPCIE_IPC_OP_DETACH`
with `EBUSY` while the client holds memory of the device, also for a device
marked `UPCIE_IPC_DEV_FLAG_REMOVED` or `UPCIE_IPC_DEV_FLAG_FAILED`, and serves
`UPCIE_IPC_OP_DEVICE_MEM_FREE` on such a device.

Statuses specific to this operation:

* `EBUSY`: the client has a channel on the device, memory of the device, or a
  mapping in an address space that ends with the attachment, or the server's
  domain still holds
  something of the client's for the device, such as a queue that the domain
  made for the client.

A failed `UPCIE_IPC_OP_DETACH` MUST change nothing of the client's.

### UPCIE_IPC_OP_HEAP_ALLOC

An allocation belongs to the client that made it. The reply gives the
allocation's offset in the heap and the allocation's region handle, as section
11 describes. The server MAY allocate more than `nbytes`, in a granule or
alignment of the server's own, and MUST answer in the reply's `nbytes` the
length the server allocated, which the status gives too. The server MUST
ignore `dev_index`, since every device shares the heap. Neither the command
nor the reply carries a descriptor.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_heap_alloc {"
:end-at: "};"
```

Statuses specific to this operation:

* `EOPNOTSUPP`: the server has no heap, the client is in
  `UPCIE_IPC_ARRANGEMENT_MEDIATED`, or none of the client's attachments is in
  an address space that holds the heap.
* `EINVAL`: the command asks for zero bytes, or for an alignment that is not a
  power of two.
* `ENOMEM`: the allocation is larger than the heap, or does not fit in the
  heap.
* `ENOSPC`: the client holds as many mappings as the server gives one client.

### UPCIE_IPC_OP_HEAP_FREE

The command has the layout of `struct upcie_ipc_heap_alloc`. The client names
the allocation by the allocation's `offset`, and MUST NOT use the memory after
the reply. Neither the command nor the reply carries a descriptor.

Statuses specific to this operation:

* `EOPNOTSUPP`: the server has no heap, or the client is in
  `UPCIE_IPC_ARRANGEMENT_MEDIATED`.
* `EINVAL`: the command is shorter than `struct upcie_ipc_heap_alloc`.
* `ENOENT`: `offset` is not that of one of the client's allocations.
* `EBUSY`: a request of one of the client's channels, or the server's domain,
  holds the allocation's region, as section 11 describes.

### UPCIE_IPC_OP_MAP_REPORT

A server is not told of a mapping that a client makes through a passed address
space, so the client reports the mapping. A client that maps memory through a
passed address space MUST report the mapping, since the server places other
mappings outside only the ranges the server knows of. The server MUST list a
reported mapping as the client's and MUST answer with the mapping's region
handle. Requests and the domain name that handle as they name the handle of a
`UPCIE_IPC_OP_DMA_MAP` mapping, for example for a queue that the domain places
in the memory. A client MUST NOT unmap a mapping that the client reported; the
client MUST report the removal instead, and the server MUST unmap the mapping
and stop listing it. When the client's connection closes, the server MUST
unmap the mappings that the client reported and did not remove, since the
client can no longer unmap them. A server MUST fail a report that overlaps a
mapping or the server's heap in the same address space, and MUST NOT unmap a
reported mapping, at a removal or at the client's release, when the reported
mapping's range overlaps a mapping made after the report, so that the unmap
removes no part of another mapping the server knows of. `dev_index` names a
device whose attachment is in the address space whose descriptor the server
passed. A `removed` other than zero reports a removal. A removal names the
mapping by the `kind`, `iova` and `nbytes` of the report. Neither the command
nor the reply carries a descriptor.

In an address space of `UPCIE_IPC_ASPACE_KIND_NONE` a client reports memory of
the client's own by the memory's physical addresses: `npages` addresses follow
the structure, each the start of `page_nbytes` of physical memory, in the
order of the range, and the server MUST ignore `iova`. The client keeps the
memory pinned, as hugetlb memory is, for as long as the report stands, and
reads the addresses as `/proc/self/pagemap` gives them. The server MUST list
the mapping at the first address and MUST NOT unmap anything at a removal or
at the client's release, since nothing was mapped. The server trusts the
addresses only as far as the server trusts the client: without an IOMMU a
delegated client reaches any memory through the device, whatever addresses the
client reports. A removal names the mapping by `kind`, the first address as
`iova`, and `nbytes`.

A request or the domain holds a reported mapping's region as it holds the
region of a `UPCIE_IPC_OP_DMA_MAP` mapping, and the server MUST answer a
removal of the reported mapping with `EBUSY` until the request or the domain
lets go of the region. A delegated client could still unmap the range through
the passed descriptor; the hold only stops a client that follows the protocol
from unmapping memory that the client's own queues are in.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_map_report {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "enum upcie_ipc_map_kind {"
:end-at: "};"
```

Statuses specific to this operation:

* `EOPNOTSUPP`: the client is in `UPCIE_IPC_ARRANGEMENT_MEDIATED`; or, without
  `npages`, the server passes no descriptor of the device's address space, so
  a client itself maps nothing in that address space; or, with `npages`, the
  device's address space is not of `UPCIE_IPC_ASPACE_KIND_NONE`.
* `EINVAL`: the command reports zero bytes, a range that wraps around, a kind
  other than `UPCIE_IPC_MAP_KIND_HOST` and `UPCIE_IPC_MAP_KIND_DMABUF`, or
  flags other than `UPCIE_IPC_DMA_MAP_FLAG_READ` and `_WRITE`; or, with
  `npages`, a kind other than `UPCIE_IPC_MAP_KIND_HOST`, a `page_nbytes` that
  is not a power of two of at least 4096, a count of addresses that does not
  cover `nbytes`, a command too short to hold them, or an address that is zero
  or not aligned to `page_nbytes`.
* `ENOENT`: a removal names a mapping the client did not report.
* `EBUSY`: a removal names a mapping whose region a request or the domain
  holds.
* `EEXIST`: the range overlaps a mapping or the heap.
* `EBUSY`: a removal names a mapping whose range overlaps a mapping made after
  the report.
* `ENOSPC`: the client holds as many mappings as the server gives one client.

A server that fails to unmap a removed mapping MUST answer with the errno of
that failure and MUST keep listing the mapping.

### UPCIE_IPC_OP_STATUS

The command is the header alone. The reply's payload is a
`struct upcie_ipc_status`, the entries that the structure counts, and the
domain's blob, as section 9 describes. Neither the command nor the reply
carries a descriptor.

Statuses specific to this operation:

* `EPERM`: the client is in `UPCIE_IPC_ARRANGEMENT_MEDIATED`, or the server
  would give the client that arrangement. The server answers `EPERM` whether
  the client has attached or not, whether the client is an observer or not,
  and whatever the server would withhold from the client; section 11 gives the
  rule.

A server MAY withhold from the asker what the status says about another
client: the other client's `pid`, `uid` and `comm`, and the `iova`, `st_dev`
and `st_ino` of the other client's mappings. The server MUST then give zero
for each withheld field, `UPCIE_IPC_STATUS_UID_REDACTED` for the `uid`, and
MUST set `UPCIE_IPC_CLIENT_FLAG_REDACTED` in the other client's `flags`. What
a server withholds depends on who asks, by the asker's credentials and
admission, and not on whether the asker has attached. A server SHOULD withhold
another user's clients from an asker that is neither root nor a peer that the
server admitted as an observer.

### UPCIE_IPC_OP_DOMAIN

The payload, of any length up to the agreed limit, and the descriptors belong
to the server's domain, which defines its own operations, version and
structures. The protocol does not read the payload. A domain defines its own
errnos. A domain with more to return than the agreed limit returns the data in
parts, over more than one command.

The header's `dev_index` is the domain's to use. A domain command that acts on
a device MUST name the device in `dev_index`, and the server MUST answer the
command as the statuses of section 6 say for a device: `ENODEV` for a device
the server does not have, `EPERM` for a device the client is not attached to,
and `EIO` for a device marked `UPCIE_IPC_DEV_FLAG_FAILED`. A domain command
that acts on no device ignores `dev_index`.

Statuses specific to this operation:

* `ENOSYS`: the server has no domain.

### UPCIE_IPC_OP_CHANNEL_CREATE

The client MUST be attached to the device that `dev_index` names, in either
arrangement. The command proposes the number of slots of each ring, each a
power of two, or zero for the server's choice. The server MUST answer with the
number of slots each ring has, which is a power of two and at most the number
proposed. The server MUST also answer with the length of each ring's slots,
which the domain sets, and, in `sq_entry_slots_max`, with the largest number
of slots a request MAY take, from 1 to the number of slots of the submission
ring. The reply carries two descriptors. The first is a memfd that holds the
channel's memory, zeroed; the client maps the memfd shared, for reading and
writing. The second is the client's end of the channel's wake socket, as
section 11 describes. The command carries no descriptor.

The command MAY carry a payload of the domain's after the structure, such as a
statement of what the channel is for, and the reply MAY carry a payload of the
domain's, such as the domain's name for the channel's queue; the domain
defines the layout of both payloads, as for `UPCIE_IPC_OP_DOMAIN`. A server
whose domain takes no payload MUST answer a command that carries a payload
with `EINVAL`. A client MUST accept a reply longer than the structure.

The reply's `flags` holds the properties that the server guarantees for the
channel. A client MUST send `flags` as zero in the command, and a server MUST
ignore the command's `flags`. A server sets `UPCIE_IPC_CHANNEL_FLAG_IN_ORDER`
for a channel whose completions the server places in the order of their
requests, as section 11 describes, and MUST NOT set a flag that the agreed
version does not define.

The rings lie in the channel's memory as section 11 describes, and the memfd
is at least as long as the rings are. A client MUST check the reply's fields
before the client computes the length of the rings: each ring's number of
slots is a power of two, and at most the number proposed where the command
proposed one; each slot length is a power of two of at least
`UPCIE_IPC_CHANNEL_SLOT_NBYTES_MIN`; and `sq_entry_slots_max` is from 1 to the
number of slots of the submission ring. Each count and length is then at most
2^31, and the length of the rings, which `upcie_ipc_channel_nbytes()` returns,
is below 2^64. A client MUST fail with `EPROTO` a reply that fails these
checks, whose rings do not fit the memfd, or whose second descriptor is not a
`SOCK_SEQPACKET` socket, and MUST destroy the channel before the client closes
the descriptors.

The server maps the channel's memory itself, and a client that shrank the
memfd would make the server's next access to the channel's memory fault. A
server MUST seal the memfd with `F_SEAL_SHRINK` before the server maps the
memfd, and SHOULD also seal it with `F_SEAL_GROW` and `F_SEAL_SEAL`.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_channel_info {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** In the reply's flags: the server places"
:end-at: "#define UPCIE_IPC_CHANNEL_FLAG_IN_ORDER "
```

Statuses specific to this operation:

* `ENOSYS`: the server's domain defines no requests for channels.
* `EINVAL`: a proposed number of slots is neither zero nor a power of two,
  or the domain does not take the payload.
* `ENOSPC`: the client holds as many channels as the server gives one client.
* `EMSGSIZE`: the agreed limit of descriptors is below the reply's two.
* `EMFILE`: the server's descriptors are near its limit.

For as long as a channel exists, the server holds one descriptor for the
channel, the server's end of the wake socket. A server MUST answer `EMFILE`
rather than create a channel that would leave the server too few descriptors
to accept a client, to receive a message carrying the 253 descriptors that
Linux allows one message to carry, and to hold every descriptor whose close
the server might yet delay, so that one user's channels cannot stop the server
from serving the other users.

### UPCIE_IPC_OP_CHANNEL_DESTROY

The command has the layout of `struct upcie_ipc_channel_info` and names the
channel by `channel_id`; the server MUST ignore `dev_index`. The server MUST
stop taking requests from the channel. For each request it took from the
channel and has not completed, the server MUST either wait until the device
has completed the request or abort the request, as section 11 describes. The
server MUST place the completions of these requests, and then answer. Requests
still in the submission ring get no completion. The server then MUST NOT
access the channel's memory, and MAY give the channel's `channel_id` to a
later channel of the client. Neither the command nor the reply carries a
descriptor.

A server that aborts no request MUST answer only when the device has completed
every request. A device that completes no request delays that answer without
bound. The channel's memory stays the client's after the reply, so a client
MAY take the completions from the completion ring after the reply.

A `CHANNEL_DESTROY` that fails with a status other than `ENOENT` MUST leave
the channel in place: the server MAY still take requests from the channel and
complete them, and the client sends `UPCIE_IPC_OP_CHANNEL_DESTROY` again, or
the server frees the channel when the client's connection closes.

Statuses specific to this operation:

* `ENOENT`: `channel_id` names no channel of the client.

### UPCIE_IPC_OP_DEVICE_REGION_EXPORT

The command names a range of a region of the device that `dev_index` names:
the region by its vfio region index in `index`, and the range by `offset` and
`nbytes` in the region. `flags` MUST be zero. The client MUST be attached to
the device. The reply is the command's structure, and carries one
descriptor: a dma-buf of the range, as vfio-pci exports with
`VFIO_DEVICE_FEATURE_DMA_BUF`. A client imports the dma-buf where a peer
device needs to reach the range, such as a GPU that writes a doorbell register
of an NVMe controller.

Through the dma-buf a process reaches the range only. Through the descriptor
of `UPCIE_IPC_OP_DEVICE_GET_REGION_INFO` a process also reaches the device's
other regions, the device's interrupts and the device's reset. The server's
domain decides which ranges the server exports to which client. The dma-buf
stays the client's after the connection closes, so a server MUST export only a
range that the client is allowed to keep reaching after the client's release.
A reset of the device MAY revoke the dma-buf.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_region_export {"
:end-at: "};"
```

Statuses specific to this operation:

* `EINVAL`: `nbytes` is zero, `offset` plus `nbytes` wraps around, or `flags`
  is not zero.
* `EACCES`: the server does not export the range to the client.
* `EOPNOTSUPP`: the server exports no range.
* `EPERM`: the client is in `UPCIE_IPC_ARRANGEMENT_MEDIATED`.
* `EMSGSIZE`: the client agreed to take no descriptor.

### UPCIE_IPC_OP_DEVICE_MEM_ALLOC

The client allocates memory of the device that `dev_index` names, such as a
GPU's memory, for the device to reach. The client MUST be attached to the
device. `nbytes` is the length the client asks for. `align` is the alignment
the client asks for of the address in the reply, or zero for the server's
choice. `flags` MUST be zero. Neither the command nor the reply carries a
descriptor.

An allocation belongs to the client that made it. The server MAY allocate more
than `nbytes`, in a granule or alignment of the server's own, and MUST answer
in the reply's `nbytes` the length the server allocated. The reply gives the
allocation's region handle in `region`, as section 11 describes, and in
`address` the address at which the device reaches the first byte of the
allocation, in the address space of the client's attachment to the device. To
a client in `UPCIE_IPC_ARRANGEMENT_MEDIATED` the server MUST answer `address`
as zero unless the attachment's address space is of
`UPCIE_IPC_ASPACE_KIND_DEVICE`, as for `UPCIE_IPC_OP_DMA_MAP`. The region
allows the device both reads and writes. The protocol gives the client's CPU
no access to memory of a device.

A server MUST NOT give a client memory of a device that holds data that an
earlier allocation left there; a GPU device server, for example, zeroes the
memory before the reply. The server's domain decides how much memory of the
device each user's clients MAY hold together, and section 13 says what limits
those amounts.

An allocation, the allocation's region handle and the allocation's address
stay valid while the device is marked `UPCIE_IPC_DEV_FLAG_FAILED`, and through
what clears the flag: a reset with `UPCIE_IPC_OP_DEVICE_RESET`, or the server
setting the device up again, as section 5 says. The contents of the
allocation are undefined from the time the server marks the device failed or
resets the device. The server MUST restore the device's access to the
allocation, at the same address, before the server answers the reset and
before the server clears the flag.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_device_mem {"
:end-at: "};"
```

Statuses specific to this operation:

* `EOPNOTSUPP`: the server allocates no memory of the device that
  `dev_index` names.
* `EINVAL`: `nbytes` is zero, `align` is neither zero nor a power of two, or
  `flags` is not zero.
* `ENOMEM`: the device has no room for the allocation.
* `ENOSPC`: the client holds as many regions as the server gives one client.
* `EDQUOT`: the allocation would exceed what the server allows the client's
  user to hold of the device's memory.

A server MUST answer `EINVAL` for `flags`, for a zero `nbytes` and for an
`align` that is neither zero nor a power of two before the server answers
`ENOMEM`, `ENOSPC` or `EDQUOT`, so that a client learns of a malformed command
also when the device's memory or the user's amount is used up.

### UPCIE_IPC_OP_DEVICE_MEM_FREE

The command has the layout of `struct upcie_ipc_device_mem`. The client names
the allocation by the allocation's `region`, and MUST NOT use the memory after
the reply. `flags` MUST be zero. The server MUST ignore `dev_index`, since the
allocation names the allocation's device. Neither the command nor the reply
carries a descriptor.

A server MUST NOT give memory of which a range was exported with
`UPCIE_IPC_OP_DEVICE_MEM_EXPORT` to another allocation, after
`UPCIE_IPC_OP_DEVICE_MEM_FREE` or after the client's release, until the server
closes the device, which ends every dma-buf of the device. Until then the
memory MUST stay counted against the amount that the server allows the user of
the client that exported the range. A server that can revoke one dma-buf for
good, rather than for the duration of a reset, MAY instead revoke the
allocation's dma-bufs at `UPCIE_IPC_OP_DEVICE_MEM_FREE` or at the release, and
then give the memory to another allocation. Section 13 says why.

Statuses specific to this operation:

* `EOPNOTSUPP`: the server allocates no memory of any device.
* `EINVAL`: `flags` is not zero.
* `ENOENT`: `region` names no current allocation of the client's made with
  `UPCIE_IPC_OP_DEVICE_MEM_ALLOC`.
* `EBUSY`: a request of one of the client's channels, or the server's domain,
  holds the allocation's region, as section 11 describes.

### UPCIE_IPC_OP_DEVICE_MEM_EXPORT

The command names a range of one of the client's allocations: the allocation
by the allocation's `region`, and the range by `offset` and `nbytes` in the
allocation. `flags` MUST be zero. The server MUST ignore `dev_index`, since the
allocation names the allocation's device. The reply is the command's structure,
and carries one descriptor: a dma-buf of the range, such as vfio-pci exports
with `VFIO_DEVICE_FEATURE_DMA_BUF` for a range of a BAR. A client imports the
dma-buf where a peer device needs to reach the range, such as an NVMe
controller that reads into a GPU's memory. The server's domain decides which
clients the server exports to.

The dma-buf stays the client's after `UPCIE_IPC_OP_DEVICE_MEM_FREE` and after
the connection closes, so the memory under the dma-buf stays out of other
allocations, as the section on `UPCIE_IPC_OP_DEVICE_MEM_FREE` says.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_device_mem_export {"
:end-at: "};"
```

Statuses specific to this operation:

* `EOPNOTSUPP`: the server exports no memory of any device, or none of the
  allocation's device.
* `EINVAL`: `nbytes` is zero, the range does not lie within the allocation,
  `flags` is not zero, or the server does not export a range of that `offset`
  and `nbytes`, as the paragraph after this list says.
* `ENOENT`: `region` names no current allocation of the client's made with
  `UPCIE_IPC_OP_DEVICE_MEM_ALLOC`.
* `EACCES`: the server does not export to the client.
* `ERANGE`: the range lies outside the part of the device's memory that the
  device's BAR reaches.
* `EMSGSIZE`: the client agreed to take no descriptor.

A server MUST NOT answer `EINVAL` for a range that lies within the allocation
and whose `offset` and `nbytes` are multiples of 4096 bytes, counted from the
start of the allocation. A server MAY answer `EINVAL` for any other range.

## 7. Notices

A server MAY send a client a notice, a command with
`UPCIE_IPC_HDR_FLAG_NO_REPLY`, at any time. A client MUST handle a notice
that arrives while the client waits for a reply, and MUST then continue to
wait for the reply. A server MUST NOT send a command without
`UPCIE_IPC_HDR_FLAG_NO_REPLY`, and MUST NOT wait for a client on the
connection. This version defines one notice, `UPCIE_IPC_OP_DEVICE_EVENT`, and a
domain MAY define notices of its own. A client MUST ignore a notice it does
not know.

A server MUST send `UPCIE_IPC_OP_DEVICE_EVENT` to every connected client,
observers included, when the server adds a device, removes a device or marks a
device `UPCIE_IPC_DEV_FLAG_FAILED`, as section 5 says. `dev_index` names the
device, `event` says what happened, and `bdf` names the device as the status
does. A server MUST NOT drop an `UPCIE_IPC_OP_DEVICE_EVENT` notice.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** In a UPCIE_IPC_OP_DEVICE_EVENT: a device was added"
:end-at: "};"
```

A client MUST NOT send a command with `UPCIE_IPC_HDR_FLAG_NO_REPLY`, with one
exception: a client MAY post a `UPCIE_IPC_OP_DOMAIN` command, that is, send
the command with `UPCIE_IPC_HDR_FLAG_NO_REPLY`, where the domain defines the
command as one a client posts. A server MUST handle a posted command in order
with the connection's other commands and MUST NOT reply to a posted command.
When a posted command fails, the domain MAY report the failure in a notice;
otherwise the server MUST end the connection. The domain makes that choice for
each failure and defines the choice, so a client MUST NOT expect one domain to
choose as another domain does. A domain whose posted command carries more than
one request defines whether the failure of one request fails the command, or
is reported in that request's completion. A server MUST end the connection of
a client that posts a command of an operation other than
`UPCIE_IPC_OP_DOMAIN`, that posts before `UPCIE_IPC_OP_VERSION`, or that posts
as an observer.

A server MUST deliver its replies and notices to a client in the order the
server sends them, and MUST NOT drop a reply. The server MUST hold the
messages that the client's socket cannot take yet. A server MAY drop a notice
that the server's domain defines as one a server MAY drop, MAY stop reading
from a client while messages wait for that client, and MAY end the connection
of a client whose waiting messages exceed what the server holds for one
connection. A client that waits to send a command MUST read the messages that
arrive while the client waits. The end of the connection arrives after the
notices that the server sent before it, so a client that checks between
commands whether the connection is still open first takes the notices that
wait.

These rules leave no state in which the client and the server wait for each
other.

No order holds between the messages on the socket and the slots of a
channel's rings. A domain that needs a notice to reach the client before a
completion, such as a notice with output that a request wrote, MUST provide
the order itself, for example by a count in the completion that the client
compares with the notices the client has received.

## 8. Domains

The reply to `UPCIE_IPC_OP_VERSION` names the server's domain and the domain's
version, as in `nvme 1`. uPCIe assigns no domain names. What two
domains both need moves into the protocol in a minor version.

A domain MAY need limits above `UPCIE_IPC_MSG_NBYTES_BASE` and
`UPCIE_IPC_FDS_BASE`, and then defines those limits. The domain's server
answers the domain's commands with `EMSGSIZE` while the agreed limits are
below the limits the domain defines, and MUST NOT fail `UPCIE_IPC_OP_VERSION`
for that reason, since an observer or a client that sends only the operations
of section 6 needs no more than the base limits.

## 9. Status

The reply to `UPCIE_IPC_OP_STATUS` starts with `struct upcie_ipc_status`,
below. The entries follow at `hdr_nbytes`: `ndevs` devices, `naspaces` address
spaces, `nmaps` mappings and `nclients` clients, in that order, each of the
length the structure gives. A later version appends fields to an entry and to
the structure, so a reader MUST step by the lengths given and not by the sizes
the reader was built with. Each length MUST be at least the size that the
length's structure had in version 0.1, which `UPCIE_IPC_STATUS_*_NBYTES_MIN`
gives, and a reader MUST reject a status with a shorter length. A reader of an
entry shorter than its structure MUST take the fields the entry does not give
as zero, and a version that appends a field MUST give zero the meaning "not
given". The domain's blob follows the entries, at the offset `nbytes` from the
start of `struct upcie_ipc_status`, and is `domain_nbytes` long. A reader MUST
reject a status whose `hdr_nbytes` and entries together exceed `nbytes`, or
whose `nbytes` and `domain_nbytes` together exceed the reply's payload. When
the mappings do not fit in one message, the server MUST list part of them and
MUST set `UPCIE_IPC_STATUS_FLAG_MAPS_CUT`. When the clients do not fit either,
the server MUST list part of them too and MUST set
`UPCIE_IPC_STATUS_FLAG_CLIENTS_CUT`. A message of `UPCIE_IPC_MSG_NBYTES_BASE`
has room for at most 29 clients. The server SHOULD cut the mappings, and then
the clients, rather than the domain's blob, which a reader might need whole.
The server MUST NOT cut the devices or the address spaces.

The mappings include, as `UPCIE_IPC_MAP_KIND_DOMAIN`, the regions of the
server's own memory that the server's domain gave a client, and each client's
allocations of `UPCIE_IPC_OP_DEVICE_MEM_ALLOC`, in the address space of the
client's attachment to the allocation's device.

Each device and each mapping names its address space in `aspace`, by the
address space's index among the address-space entries. A device's address
space is the one that the attachments of the device's clients are in, unless
the server gives an attachment an address space of the attachment's own. An
address-space entry whose `kind` is zero is an index not in use, such as the
index of an address space that the server removed after the address space's
last client went. An address-space entry gives `heap_nbytes` and `heap_used`
only when the address space holds the heap. The server's domain enters memory
into an address space of `UPCIE_IPC_ASPACE_KIND_DEVICE`, such as a GPU's
addresses of a context; the server MUST NOT pass a descriptor of such an
address space, so the clients of such an address space neither map into the
address space themselves nor report mappings.

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_status {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** The server holds more mappings than listed */"
:end-at: "#define UPCIE_IPC_STATUS_FLAG_CLIENTS_CUT "
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "enum upcie_ipc_backend {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** BARs of a type 0 function */"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_status_dev {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_status_aspace {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_status_map {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_status_client {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "/** In a device's flags: the server stopped its DMA"
:end-at: "#define UPCIE_IPC_STATUS_UID_REDACTED "
```

## 10. Release of a client

When a client's connection closes, for any reason, the server MUST release
what the client held, in this order: first the server stops taking requests
from the client's channels, the domain stops the device using the client's
memory, and the server waits until the device has completed every request
that holds one of the client's regions, and the domain lets go of the regions
the domain holds and of the memory the domain entered; then the server unmaps
the client's `UPCIE_IPC_OP_DMA_MAP` mappings and the mappings the client
reported, frees the client's heap allocations and memory of a device, and
frees the client's channels. The order is necessary because a queue has to be
deleted, and a request completed, before the memory under the queue or the
request is unmapped. Memory of a device of which the client exported a range
stays out of other allocations, as the section on
`UPCIE_IPC_OP_DEVICE_MEM_FREE` says.

A server always cleans up the memory of a client whose connection closed. A
domain that cannot delete a queue, or cannot tell that the device has stopped
using a region, MUST keep holding the region, or, when the queue is in memory of
the server's, such as the heap, MUST report that the domain's release failed.
The server then MUST make the device reach none of the client's memory before
the server unmaps anything. The domain SHOULD first try a measure that does not
affect the other clients, such as aborting only that client's queues. When that
measure fails, the server MUST stop all of the device's DMA, for example by
clearing Bus Master Enable in the command register or by a function reset, MUST
mark the device with `UPCIE_IPC_DEV_FLAG_FAILED` in the status, and MUST answer
`UPCIE_IPC_OP_DEVICE_GET_REGION_INFO`, `UPCIE_IPC_OP_DEVICE_REGION_EXPORT`,
`UPCIE_IPC_OP_ATTACH`, `UPCIE_IPC_OP_DMA_MAP`, `UPCIE_IPC_OP_CHANNEL_CREATE` and
`UPCIE_IPC_OP_DEVICE_MEM_ALLOC` for the device, and
`UPCIE_IPC_OP_DEVICE_MEM_EXPORT` of the device's memory, with `EIO` until the
flag is cleared, as section 5 says. The server MUST answer a `DOMAIN` command
that acts on the device in the same way, as section 6 says. In both cases the
server MUST then unmap and free the client's memory as for any release. No
device reaches the old IOVAs, so the server MAY give the old IOVAs to a later
mapping. Memory the domain entered stays the domain's. A server that cannot stop
the device MUST leave the client's mappings, heap allocations and memory of a
device in place rather than give the IOVAs of that memory to another client
while the device reaches the memory. When the domain's release failed, that
memory MUST stay in place until the held regions are let go and every device of
the client's that the server could not stop is removed, or has been reset by an
`UPCIE_IPC_OP_DEVICE_RESET` that succeeded and that the server began after the
release failed, or until the server ends. Such a reset leaves the device with no
queue or other DMA state from before the reset, as the section on
`UPCIE_IPC_OP_DEVICE_RESET` says, so no DMA that the client set up on the device
reaches that memory any more. The server setting the device up again and
clearing `UPCIE_IPC_DEV_FLAG_FAILED` itself does not count as such a reset.
Otherwise that memory MUST stay in place until the held regions are let go.
Stopping the device also stops the device for the device's other clients; the
cleanup has that cost.

## 11. Channels

A channel carries a domain's requests and their completions in memory the
server shares with one client, without a message on the socket per request.
The client places requests in the channel's submission ring, and the server
takes them, checks them, has the device carry them out, and places their
completions in the completion ring. The connection carries only the set-up
of channels, and each channel's wake socket carries the wake-ups. The domain
defines the domain's requests and the checks of those requests, and the
protocol defines the rings, the regions by which requests name memory, and
the credits. A client in either arrangement MAY use channels.

### Arrangements

The reply to `UPCIE_IPC_OP_ATTACH` says in `arrangement` how the client uses
the device. The server chooses the arrangement per client, from the client's
credentials and the server's own policy. A client MAY ask for an arrangement
in the command. A server MUST give `UPCIE_IPC_ARRANGEMENT_MEDIATED` to a
client that asks for `UPCIE_IPC_ARRANGEMENT_MEDIATED`, when the server limits
the bytes a client pins and can confine the client to the client's own memory,
and MUST NOT give `UPCIE_IPC_ARRANGEMENT_DELEGATED` to a client to which the
server's policy gives `UPCIE_IPC_ARRANGEMENT_MEDIATED`. The first
`UPCIE_IPC_OP_ATTACH` of a client fixes the client's arrangement for the
connection. A device acts on its queues, its doorbells and every address in a
command the device fetches without checking them, so a client that writes any
of the three reaches all memory the device reaches.

Under `UPCIE_IPC_ARRANGEMENT_DELEGATED` the server delegates the device's
data path to the client: the server MAY pass the client the device's regions,
the address space and the heap, and the client MAY submit to the device
itself. The server still holds the device, admits the client, resets the
device and releases the client's memory. This arrangement is safe among
clients that trust each other, or when the client was given a function of the
client's own, such as an SR-IOV virtual function, in an address space of the
client's own that does not hold the heap.

Under `UPCIE_IPC_ARRANGEMENT_MEDIATED` the client reaches the device only
through channels and `UPCIE_IPC_OP_DOMAIN`, and names memory by region, and,
in an address space of `UPCIE_IPC_ASPACE_KIND_DEVICE`, by the memory's
addresses in that address space. The server MUST answer
`UPCIE_IPC_OP_DEVICE_GET_REGION_INFO`, `UPCIE_IPC_OP_DEVICE_REGION_EXPORT`,
`UPCIE_IPC_OP_DEVICE_RESET` and `UPCIE_IPC_OP_STATUS` from such a client with
`EPERM`, MUST answer `UPCIE_IPC_OP_HEAP_ALLOC`, `UPCIE_IPC_OP_HEAP_FREE` and
`UPCIE_IPC_OP_MAP_REPORT` with `EOPNOTSUPP`, and MUST NOT pass such a client
the address space nor the heap, which every client of the device shares. Such
a client MAY allocate, free and export memory of a device, since an allocation
is the client's own. The
server MUST choose the IOVAs of such a client's mappings, and MUST answer with
`UPCIE_IPC_IOVA_POLICY_ALLOC`. A server MUST limit the bytes such a client
pins; a limit on the number of the client's mappings alone does not bound the
bytes.

A device with addresses of its own, such as a GPU with a context per client or
a device emulated in software, translates those addresses itself, and is in an
address space of `UPCIE_IPC_ASPACE_KIND_DEVICE`. A mediated client MAY learn
and name addresses of that address space, for example the addresses that a GPU
kernel computes, since the device's translation confines the client to the
memory that the server mapped in that address space. A server that gives a
mediated client's attachment such an address space MUST map into that address
space only that client's regions and the memory the server's domain entered
for that client. The server can confine a client in an address space of
`UPCIE_IPC_ASPACE_KIND_DEVICE` only when the address space is the client's
own. In an address space that the device's clients share, such as one GPU
context for every client of a card, code that a client runs on the device can
compute the address of another client's memory, so the server MUST NOT give
`UPCIE_IPC_ARRANGEMENT_MEDIATED` in a shared address space.

A server MAY give `UPCIE_IPC_ARRANGEMENT_MEDIATED` in an address space of
`UPCIE_IPC_ASPACE_KIND_NONE`, the address space of a device that reaches all
of physical memory with no translation of its own and no IOMMU. The server
then gives the device the physical addresses of the client's pinned pages, so
the server MUST check every address a request names against the client's
regions before the server gives the address to the device, and MUST NOT accept
from a client an address that the client chose.

The client keeps the memfd that the client mapped and can remove pages from
the memfd, for example by punching a hole, and the kernel can move a page that
is only locked. In both cases the device still uses the page's old address. A
server that gives the device the physical addresses of a client's pages, in an
address space of `UPCIE_IPC_ASPACE_KIND_NONE` or in one of
`UPCIE_IPC_ASPACE_KIND_DEVICE` on a host without an IOMMU in front of the
device, therefore MUST hold a long-term pin on every page the server gives the
device, as `pin_user_pages()` with `FOLL_LONGTERM` does, from
`UPCIE_IPC_OP_DMA_MAP` until the device no longer reaches the page, and MUST
answer `UPCIE_IPC_OP_DMA_MAP` of a memfd from that client with `EOPNOTSUPP`
when the server cannot hold that pin. A device emulated in software reaches
the memory through the server's own mapping, so the server gives the emulated
device no physical address and needs no such pin.

### Rings

A channel's rings have the layout that `upcie_ring.h` defines. Rings outside
the protocol, such as a ring that a GPU kernel consumes, have the same layout.
A ring consists of a line of 64 bytes that only the ring's producer writes, a
line of 64 bytes that only the ring's consumer writes, and the ring's slots:

```{literalinclude} ../../include/upcie/upcie_ring.h
:language: c
:start-at: "struct upcie_ring_prod {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ring.h
:language: c
:start-at: "struct upcie_ring_cons {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ring.h
:language: c
:start-at: "struct upcie_ring {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ring.h
:language: c
:start-at: "/** In flags: the party waits for the other's counter"
:end-at: "#define UPCIE_RING_FLAG_WAKE_AT "
```

A channel has two rings, a submission ring and the submission ring's
completion ring, as `upcie_ring.h` defines a completion ring: the server
consumes the submission ring and produces the completion ring, and the client
produces the submission ring and consumes the completion ring. In a channel
the two lines of a ring are adjacent, as in `struct upcie_ring`, and the
client and the server MUST NOT write `stop`, `state`, `completed`, `fail_req`,
`fail_status` or `fail_info`; these fields stay zero. The submission ring's
`struct upcie_ring` is at offset zero of the channel's memory, and the
completion ring's at the first multiple of 64 bytes after the submission
ring's slots:

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "upcie_ipc_channel_cq_offset(const struct upcie_ipc_channel_info *info)"
:end-at: "}"
```

A ring's slots follow the ring's `struct upcie_ring`. The number of slots of a
ring, `nslots`, is a power of two. Every slot of a ring has the same length, a
power of two of at least `UPCIE_IPC_CHANNEL_SLOT_NBYTES_MIN` bytes. `head` and
`tail` count slots from zero in 64 bits and do not wrap, and the slot counted
`n` is at index `n & (nslots - 1)`. The ring holds `tail - head` slots.

A completion takes one slot. A request takes the number of consecutive slots
that the request's `nslots` gives, at least one and at most the channel's
`sq_entry_slots_max`. The request's slots follow the slot where the request
starts by count, so a request that starts in the ring's last slot continues in
the ring's first slot. A producer MUST write `tail` only to count whole
requests, never a part of one.

A producer MUST finish writing a request or a completion before the producer
writes, with release ordering, a `tail` that counts that request or
completion. A consumer MUST read `tail` with acquire ordering before the
consumer reads the slots that `tail` counts. A consumer MUST finish reading a
slot before the consumer writes, with release ordering, a `head` past that
slot, and a producer MUST read `head` with acquire ordering before the
producer writes the slot again.

A party that can make no progress MAY ask to be woken: the party MUST set
`UPCIE_RING_FLAG_NEED_WAKEUP` in the `flags` of the party's own line of the
ring the party waits on, then MUST read again what the party depends on, and
MUST wait only while the party still can make no progress. The write of
`flags` and the reads after that write MUST be sequentially consistent. The
party MUST clear the flag when the party resumes. The client sets the flag in
the completion ring's consumer line while that ring is empty, and depends on
the completion ring's `tail`. The server sets the flag in the submission
ring's consumer line while that ring is empty, and depends on the submission
ring's `tail`. The server sets the flag in the completion ring's producer line
while every credit is held, and depends on the completion ring's `head`.

A client that waits for more than one completion MAY write, in the completion
ring's consumer `wake_at`, the `tail` the client waits for, and set
`UPCIE_RING_FLAG_WAKE_AT` together with `UPCIE_RING_FLAG_NEED_WAKEUP`. The
client MUST write `wake_at` before the flags, with release ordering, and
`wake_at` MUST be at least 1 and at most the completion ring's `nslots` past
the completion ring's `head`. The server MUST read `wake_at` after the server
reads the flags, with acquire ordering, and MUST wake the client once the
`tail` the server writes has reached `wake_at`, and SHOULD NOT wake the client
before. The client MUST read `tail` again after every wake-up, so a server
that wakes the client earlier is correct, only slower. Without
`UPCIE_RING_FLAG_WAKE_AT`, the server MUST ignore `wake_at`.

The server MUST write the completion ring's `tail`, then read the completion
ring's consumer `flags`, and MUST wake the client when
`UPCIE_RING_FLAG_NEED_WAKEUP` is set, subject to `wake_at` as the paragraph
above says. The client MUST write the submission ring's `tail`, then read the
submission ring's consumer `flags`, and MUST wake the server when
`UPCIE_RING_FLAG_NEED_WAKEUP` is set. The client MUST write the completion
ring's `head`, then read the completion ring's producer `flags`, and MUST wake
the server when `UPCIE_RING_FLAG_NEED_WAKEUP` is set. Each of these three
writes and the read that follows the write MUST be sequentially consistent, so
that either the waiting party sees the write or the writing party sees the
flag.

### Wake-ups

Each channel has a wake socket: a `SOCK_SEQPACKET` socket pair of which the
server keeps one end and passes the other in the reply to
`UPCIE_IPC_OP_CHANNEL_CREATE`. A wake-up is a message of one byte on the wake
socket, in either direction; the byte's value means nothing. A wake-up stays
on the socket until the receiver reads the wake-up. A consumer that sets a
ring's `flags`, finds no slot to take, and then waits for the consumer's end
of the wake socket to become readable, therefore loses no wake-up sent in
between. A consumer reads every wake-up that waits before it looks at the ring
again.

The two ends are separate open file descriptions, so nothing the client does
to the client's end, such as clearing `O_NONBLOCK` or leaving wake-ups unread,
makes the server's end block. A server MUST send a wake-up without waiting,
for example with `MSG_DONTWAIT`, and MUST treat a socket that takes no more
data as a socket on which a wake-up already waits. A server MUST read its end
without waiting, and MAY read a bounded number of wake-ups at a time. A server
MUST send with `MSG_NOSIGNAL`, so that a client that shut its end down does
not stop the server.

A read of zero bytes means either that the client closed or shut down the
client's end, or that the client sent an empty message, and the server cannot
tell the two apart. A client MUST keep the client's end open, and send no
empty message, until the reply to the channel's
`UPCIE_IPC_OP_CHANNEL_DESTROY`; a server MUST end the connection of a client
that does not. A client MAY wait on the wake sockets of more than one channel
at once, and MAY use a channel on one thread while another uses
the connection, since no wake-up travels on the connection.

Wake-ups do not travel on an eventfd shared with the client, because a
client that shares an eventfd's file description can clear the eventfd's
`O_NONBLOCK` and fill the eventfd's counter, so that the server's next write
to the eventfd blocks. Wake-ups do not travel on the connection either,
because on the connection a wake-up would wait behind a command of the same
connection that waits for an answer.

### Requests and completions

```{literalinclude} ../../include/upcie/upcie_ring.h
:language: c
:start-at: "struct upcie_ring_req {"
:end-at: "};"
```

```{literalinclude} ../../include/upcie/upcie_ring.h
:language: c
:start-at: "struct upcie_ring_cpl {"
:end-at: "};"
```

Every request starts with `struct upcie_ring_req`, and every completion with
`struct upcie_ring_cpl`; the domain defines `opcode`, `flags`, and the bytes
after the structure, which for a request are the bytes of all of the request's
slots together. The server MUST complete every request it takes exactly once,
with the request's `tag`.

When the reply to `UPCIE_IPC_OP_CHANNEL_CREATE` does not set
`UPCIE_IPC_CHANNEL_FLAG_IN_ORDER`, the server MAY complete the channel's
requests in any order. A client MUST NOT assume an order then, and MUST match
a completion to its request by `tag`. A client that needs one request done
before another waits for the first request's completion before the client
places the second request.

When the reply sets `UPCIE_IPC_CHANNEL_FLAG_IN_ORDER`, the server MUST place
the channel's completions in the completion ring in the order in which the
client placed their requests in the submission ring. The completion that the
completion ring counts `n` is then that of the request that the submission
ring counts `n`, and a client MAY match completions to requests by that count
and MAY place a request before the completions of the requests ahead of it
have arrived. The order holds for every completion, including a completion
whose `error` is not zero. Each completion still carries the `tag` of its
request.

`UPCIE_IPC_CHANNEL_FLAG_IN_ORDER` orders the completions of one channel. A
client MUST NOT infer from `UPCIE_IPC_CHANNEL_FLAG_IN_ORDER` an order between
the completions of two channels. A client MUST NOT infer from
`UPCIE_IPC_CHANNEL_FLAG_IN_ORDER` that the device carries out the requests in
the order of their submission, nor that the requests after a failed request do
not reach the device; the domain defines whether either holds.

`error` is zero when the device completed the request, and `status`, which
the domain defines, then holds the outcome, such as the device's status.
Otherwise `error` holds one of the errnos listed below, or an errno the domain
defines. With each of the listed errnos but `ECANCELED` the request reached no
device:

* `ESTALE`: a region handle names no current region of the client.
* `EFAULT`: a range is empty, lies outside its region, or wraps around.
* `EXDEV`: a region lies in no address space that the request's device
  reaches through the client's attachment.
* `EACCES`: the request would have the device write a region that does not
  allow writes, or read one that does not allow reads.
* `EPERM`: the domain does not let the client make the request.
* `EINVAL`: the request is malformed for the domain.
* `ECANCELED`: the server aborted the request, as "Aborted requests" below
  describes.

### Regions

```{literalinclude} ../../include/upcie/upcie_ipc_msg.h
:language: c
:start-at: "struct upcie_ipc_ring_buf {"
:end-at: "};"
```

A region is memory of a client's that the server names by a handle: a
mapping made with `UPCIE_IPC_OP_DMA_MAP`, an allocation from the heap, an
allocation of a device's memory made with `UPCIE_IPC_OP_DEVICE_MEM_ALLOC`, or
memory of the server's own that the server's domain gives the client. The
replies to `UPCIE_IPC_OP_DMA_MAP`, `UPCIE_IPC_OP_HEAP_ALLOC` and
`UPCIE_IPC_OP_DEVICE_MEM_ALLOC` give the handle, and a domain gives the
handles of the domain's own memory in the domain's replies. The reply to
`UPCIE_IPC_OP_MAP_REPORT` gives the handle of a mapping the client reported;
`UPCIE_IPC_OP_DMA_UNMAP` does not remove a reported mapping. A handle is never
zero, so zero names no region, and a handle is opaque to the client. A server
MUST NOT give a client the same handle for two regions, even after the first
region is gone. The server decides how the device reaches a region: at one
IOVA, through a description of its pages, or through a translation of the
device's own. A mapping allows the reads and writes that the mapping's
`UPCIE_IPC_DMA_MAP_FLAG_READ` and `UPCIE_IPC_DMA_MAP_FLAG_WRITE` give, a heap
allocation and an allocation of a device's memory allow both, and memory of
the server's allows what the server's domain defines.

A request, and a command of a domain, names memory by
`struct upcie_ipc_ring_buf`: a region handle, an offset in the region and a
length, never by address. Before the server gives the device an address in a
region, the server MUST check that the handle names a current region of the
client, that the region lies in an address space that the device reaches
through the client's attachment, and that the range is not empty, lies within
the region and does not wrap around. The device of a request is the device
that the request's channel was created for, and the device of a command of a
domain is the device that the command's `dev_index` names. A mapping, and a
mapping that the client reported, lies in the address space of the client's
attachment to the device that the mapping's command named, and an allocation
of `UPCIE_IPC_OP_DEVICE_MEM_ALLOC` in the address space of the client's
attachment to the device that the allocation's command named. An allocation
from the heap lies in every address space that holds the heap. Other memory of
the server's own lies in the address space where the server's domain put the
memory. Devices that the client is attached to in one address space therefore
reach the same regions of the client, and a device that the client is not
attached to reaches none.

A region is held while the device can reach it. A request holds the regions
that the request names from when the server takes the request until the device
has completed the request. The server MUST let go of a request's regions
before it writes a `tail` of the completion ring that counts the request's
completion, so that a client that has taken the completion can unmap the
memory. The domain holds a region that the device reaches outside requests,
such as the memory under a queue that the domain created for the client, for
as long as the device can reach it. A server MUST answer
`UPCIE_IPC_OP_DMA_UNMAP`, `UPCIE_IPC_OP_HEAP_FREE` and
`UPCIE_IPC_OP_DEVICE_MEM_FREE` of a held region with `EBUSY`, and MUST NOT
free memory of the server's own while that memory's region is held.

### Aborted requests

A server MAY abort a request instead of waiting until the device has
completed it. A server MAY abort only a request that it took from a channel
and has not completed, and only after it received the
`UPCIE_IPC_OP_CHANNEL_DESTROY` of that channel. The
`UPCIE_IPC_OP_CHANNEL_DESTROY` of one channel MUST NOT abort a request of
another channel. The domain chooses whether a server aborts, and how the
server makes the device give a request up.

The server MUST complete an aborted request exactly once, as the server
completes every request the server took, with the request's `tag` and with
`error` `ECANCELED`. A request that the device completed before the server
aborted it gets the device's completion and no other. On a channel with
`UPCIE_IPC_CHANNEL_FLAG_IN_ORDER`, the completions of aborted requests are
in the order of their requests too.

An aborted request holds its regions until the device no longer reaches
them. The server MUST first make the device give the request up, then let go
of the request's regions, then place the completion, and MUST write a `tail`
of the completion ring that counts the completion only after that, as for
every completion. A client that has taken a completion with `ECANCELED` can
therefore unmap the memory the request named. A server that cannot make the
device give a request up MUST NOT abort it.

`ECANCELED` says that the server did not wait for the device. The device might
have carried out none of the request, a part of it, or all of it, and a client
MUST NOT infer from `ECANCELED` that the request had no effect, nor
that the memory the request named is unchanged. A client that needs to know
the outcome of its requests waits for their completions before it sends
`UPCIE_IPC_OP_CHANNEL_DESTROY`.

After the reply to `UPCIE_IPC_OP_CHANNEL_DESTROY`, the completion ring holds
one completion for every request the server took and the client has not
consumed: the device's, or one with `ECANCELED`. The submission ring's `head`
counts the requests the server took; the requests after it reached no device
and have no completion.

### Credits

A channel has a credit per slot of its completion ring. A request holds one
credit, whatever the number of slots the request takes in the submission ring,
from when the server takes the request from the submission ring until the
client has consumed the request's completion, that is, until the completion
ring's `head` has passed that completion. The server MUST count the credits
held from the server's own count of the completions the server placed,
published or not, and MUST NOT take a request while every credit is held. The
completion ring then always has room for the completion of a request the
server took, and the server never waits for a client. A server MAY take fewer
requests than the credits allow, so that the device holds fewer of a channel's
requests. A client MAY place more requests than the channel has credits; the
requests without a credit wait in the submission ring.

### What the server trusts

The server trusts nothing the client writes in a channel's memory. The server
MUST keep the submission ring's `head` and the completion ring's `tail` in
memory of the server's own and MUST NOT read either back from the channel. The
server MUST read each of the client's `tail` and `head` once per use and work
from that copy. The server MUST copy a request out before the server checks
the request, as section 2 says, and MUST take the request's length from the
copy. A server MUST end the connection of a client whose submission ring holds
more than `nslots` slots, whose completion ring's `tail - head` is more than
`nslots`, or whose request gives an `nslots` of 0, above `sq_entry_slots_max`,
or past the slots that `tail` counts. A server MAY take a bounded number of
requests from one ring at a time, and SHOULD do so, so that one client does
not occupy the server.

## 12. Versions and operation numbers

Version 0.1 is the first. While the major version is 0 the protocol is not
stable: each minor version may change any operation, layout or meaning, and
two ends speak each other's protocol only when both their major and minor
versions are equal. A client MUST treat a reply to `UPCIE_IPC_OP_VERSION`
with another minor version as malformed. Version 1.0 marks the protocol
stable, and from then on a minor version adds to the protocol and changes
nothing a lower one defined, so an end that speaks minor N speaks every minor
below it, and a change to a layout or to the meaning of a field takes a new
major version. An operation
number, once released, MUST NOT be given to another operation.

## 13. Security considerations

A client given the vfio device's descriptor, in `UPCIE_IPC_OP_DEVICE_GET_REGION_INFO`, reaches all of
the device, the device's interrupts and the device's reset. A client given the
address space's descriptor, in `UPCIE_IPC_OP_ATTACH`, can map any memory of
the client's own into the address space, where every device attached to that
address space reaches that memory. A server passes these descriptors only to
clients that the server trusts with that reach; admission by user id, in
section 3, is the protocol's only means to decide which clients those are. A
client given a dma-buf, in `UPCIE_IPC_OP_DEVICE_REGION_EXPORT` or
`UPCIE_IPC_OP_DEVICE_MEM_EXPORT`, reaches the range of the dma-buf, and keeps
the dma-buf after the client's connection closes.

`UPCIE_IPC_OP_DEVICE_REGION_EXPORT` names a range by vfio region and offset, a
range that no client owns. When the server allocates the clients' memory of a
device from a BAR, as a GPU device server does, a range of that BAR can hold
another client's memory, and such a server exports no range with
`UPCIE_IPC_OP_DEVICE_REGION_EXPORT`. `UPCIE_IPC_OP_DEVICE_MEM_EXPORT` names a
range by the region handle of the client's own allocation, so the server
exports only memory that the client holds.

An importer holds a dma-buf for as long as the importer chooses, and vfio-pci
ends the dma-buf only when the server closes the device: a reset of the device
revokes the dma-buf for the duration of the reset and restores the dma-buf
after the reset. Memory of a device that the server gave another allocation
while a dma-buf of the memory exists would give the importer of the dma-buf
the other allocation's data. A server therefore keeps exported memory out of
other allocations, as the section on `UPCIE_IPC_OP_DEVICE_MEM_FREE` says, and
counts the memory against the user of the client that exported the memory. A
client that allocates, exports and frees in a loop then exhausts that user's
amount only. A server that lets clients export MUST NOT allow the users of a
device amounts of the device's memory that together exceed the device's
memory; otherwise the exported memory of one user can take memory that the
server allows another user.

Without an IOMMU, a device reaches all of physical memory, and the heap's
description holds physical addresses. Every client that the heap is passed
to can write the heap's description, so a server MUST translate an address in
the heap from a table of its own, and not from the description. A server
under `uio_pci_generic` gives its clients, and its devices, no isolation. A
client in
`UPCIE_IPC_ARRANGEMENT_DELEGATED` of such a device drives the device itself and
so reaches all of physical memory, as root does, and a server MUST give that
arrangement only to clients that the server trusts with all of physical
memory. A client in `UPCIE_IPC_ARRANGEMENT_MEDIATED` reaches only what the
server's checks let the device reach, so the mediated arrangement is the one
for clients the server does not trust that far.

Every client that the heap is passed to can write all of the heap and punch
holes in the heap, and that client's devices reach all of the heap. A server
MUST pass the heap only to clients that trust each other with all of the heap,
and a server that reads or writes the heap itself trusts those clients not to
make that access fault.

Under `UPCIE_IPC_ARRANGEMENT_MEDIATED` the clients of a device share one
address space, since the IOMMU tells requests apart by the function that
makes them. Each client's isolation from the other clients consists of the
server's checks of section 11 only, and the device reaches every client's
regions. A client in `UPCIE_IPC_ARRANGEMENT_DELEGATED` of the same device
reaches all of that address space, the mediated clients' memory included, so
mediated clients are isolated from each other, not from a delegated client.

When the server chooses the IOVAs of mediated clients and a delegated client
chooses the delegated client's own IOVAs under `UPCIE_IPC_IOVA_POLICY_VA`, a
mapping at an IOVA of the server's choice can take an IOVA that the delegated
client maps at later, and the delegated client's `UPCIE_IPC_OP_DMA_MAP` then
fails. A server that serves both kinds of client SHOULD choose
IOVAs from a window that no process address reaches.

A server MUST limit each client's channels, regions and mappings. A server
limits each client's pinned memory. The protocol sets no limit on the
connections of one user id. A server that admits users who do not trust each
other limits the connections of each user id when the server admits a peer.

The server MUST release the mappings of a client that dies, as section 10
describes. When a server's domain does not stop the device first, the device
can still reach memory that the server then frees.

## 14. References

* RFC 2119 and RFC 8174, Key words for use in RFCs to Indicate Requirement
  Levels (BCP 14).
* `<linux/vfio.h>`, the Linux UAPI header of VFIO.
* The Linux iommufd documentation, `Documentation/userspace-api/iommufd.rst`.
* vfio-user, the protocol by which QEMU talks to a device emulated in another
  process, `docs/interop/vfio-user.rst` in QEMU.
