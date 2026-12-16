# Tools

upcie-ipc installs two programs into the exec path of uPCIe's `upcie`
command, `upcie --exec-path`. `upcie` then runs the two programs as
`upcie conform` and `upcie ipc-perf` and lists both in the overview that
`upcie` prints.

## upcie conform

`upcie conform <socket>` checks the device server listening at `<socket>`
against those requirements of the protocol that a client can observe.
`upcie conform` opens one connection per check and prints the outcome in the
Test Anything Protocol. The checks `heap_sealed` and `device_mem` attach to
device 0. `heap_sealed` checks the seals of the heap memory that the server
sends in the reply to `UPCIE_IPC_OP_ATTACH`. `device_mem` sends
`UPCIE_IPC_OP_DEVICE_MEM_ALLOC` with invalid arguments, so a conforming server
allocates nothing. A server without device 0 answers the attachment with
`ENODEV`. When the attachment fails, `heap_sealed` and `device_mem` skip the
steps that need the attachment and pass. The other checks need none of the
server's devices. The exit status is 0 when the server passed every check, 1
when the server failed a check or `upcie` cannot connect, and 2 on a usage
error.

```text
$ upcie conform /run/upcie/server.sock
ok 1 - version
ok 2 - version_as_observer
ok 3 - version_unsupported_major
...
ok 20 - posted_before_version
1..20
```

`upcie conform --list-checks` prints the names of the checks in the order
the checks run. `--check <name>` runs only the named checks.
`--expect-fail <name>` marks the named check TODO in the output; the option
is for a server that does not yet serve what the check needs:

```text
$ upcie conform /run/upcie/server.sock --check version --check observer
ok 1 - version
ok 2 - observer
1..2
```

## upcie ipc-perf

`upcie ipc-perf` starts a device server of its own, with a heap, one device in
an IOMMU address space and one device in an address space without an IOMMU.
`upcie ipc-perf` times each request that client threads send to that server,
in the server's process and over the server's socket. `upcie ipc-perf` prints
one row, as YAML, per combination of request, number of threads, connection
and number of mappings held. `--reps` sets the number of repetitions, and
`--maps-max` sets the server's limit of mappings per connection.
`upcie ipc-perf` creates the server's socket under `$TMPDIR`.
The exit status is 1 when no request was timed, and 2 on a usage error.
