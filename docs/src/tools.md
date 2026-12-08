# Tools

upcie-ipc installs two programs into the exec path of uPCIe's `upcie`
command, `upcie --exec-path`, so that `upcie` runs them as `upcie conform` and
`upcie ipc-perf` and lists them in its overview.

## upcie conform

`upcie conform <socket>` checks the device server listening at `<socket>`
against the requirements of the protocol that a client can observe, one
connection per check, and prints the outcome in the Test Anything Protocol.
The checks need no device of the server's. The exit status is 0 when the
server passed every check, 1 when it failed one or `upcie` cannot connect,
and 2 on a usage error.

```text
$ upcie conform /run/upcie/server.sock
ok 1 - version
ok 2 - version_as_observer
ok 3 - version_unsupported_major
...
ok 19 - posted_before_version
1..19
```

`upcie conform --list-checks` prints the names of the checks in the order
they run. `--check <name>` runs only the named checks, and
`--expect-fail <name>` marks a check TODO for a server that does not yet
serve what the check needs:

```text
$ upcie conform /run/upcie/server.sock --check version --check observer
ok 1 - version
ok 2 - observer
1..2
```

## upcie ipc-perf

`upcie ipc-perf` starts a device server of its own, with a heap, one device in
an IOMMU address space and one in none, and times each request of client
threads against it, in the server's process and over its socket. It prints one
row per request, number of threads, connection and number of mappings held, as
YAML. `--reps` sets the number of repetitions and `--maps-max` the server's
limit of mappings per connection. The server's socket goes under `$TMPDIR`.
The exit status is 1 when no request was timed, and 2 on a usage error.
