# Tests that need no device, no hugepages and no elevated privilege, so they
# can run anywhere 'meson test' runs
hwfree_sources = files(
  'test_upcie_ipc.c',
  'test_upcie_ring.c',
  'test_upcie_ring_alone.c',
  'test_upcie_ipc_mem.c',
  'test_upcie_channel.c',
  'test_upcie_server.c',
  'test_upcie_server_fuzz.c',
  'test_upcie_server_hotplug.c',
  'test_upcie_server_listen.c',
  'test_upcie_server_report.c',
  'test_upcie_server_status.c',
  'test_upcie_ipc_conform.c',
)
# test_upcie_server_fuzz waits for each reply before it sends the next
# message, so its run time grows with the load on the host, as under a
# sanitizer with more runnable threads than CPUs
hwfree_timeouts = {'test_upcie_server_fuzz': 120}
foreach src : hwfree_sources
  exe = executable(
    fs.stem(src),
    src,
    dependencies: upcie_ipc_dep,
    install: true,
  )
  test(fs.stem(src), exe, timeout: hwfree_timeouts.get(fs.stem(src), 30))
endforeach

# A program to be pointed at an NVMe controller, driven by the tasks under cijoe/
executable(
  'test_upcie_server_nvme',
  'test_upcie_server_nvme.c',
  dependencies: upcie_ipc_dep,
  install: true,
)

# uPCIe's headers, for the tests below that run a compiler of their own
upcie_incdir = upcie_dep.get_variable(pkgconfig: 'includedir', internal: 'includedir')

# The headers against musl, built with zig
zig = find_program('zig', required: false)
if zig.found()
  test(
    'test_musl_headers',
    zig,
    args: [
      'cc', '-target', 'x86_64-linux-musl', '-Wall', '-Wextra', '-Wsign-compare', '-Werror',
      '-c', '-o', meson.current_build_dir() / 'test_musl_headers.o',
      '-I', meson.project_source_root() / 'include',
      '-I', upcie_incdir,
      meson.current_source_dir() / 'test_musl_headers.c',
    ],
  )
endif

# upcie_conform.c at the optimization levels no build type uses, with warnings as
# errors; gcc's object-size warnings in a header depend on what it inlines
cc_cmd = meson.get_compiler('c').cmd_array()
cc_rest = []
foreach arg : cc_cmd
  if arg != cc_cmd[0]
    cc_rest += arg
  endif
endforeach
foreach opt : ['-O1', '-Os', '-Og']
  test(
    'test_upcie_conform_' + opt.substring(1),
    find_program(cc_cmd[0]),
    args: cc_rest + [
      opt, '-std=c11', '-Wall', '-Wextra', '-Werror', '-D_FILE_OFFSET_BITS=64',
      '-include', 'upcie_config.h',
      '-I', meson.project_build_root(),
      '-I', meson.project_source_root() / 'include',
      '-I', upcie_incdir,
      '-c', '-o', meson.current_build_dir() / 'test_upcie_conform' + opt + '.o',
      meson.project_source_root() / 'tools' / 'upcie_conform.c',
    ],
  )
endforeach

# upcie_ring.h as OpenCL C, as a GPU kernel includes it
clang = find_program('clang', required: false)
if clang.found()
  foreach std : ['CL1.2', 'CL3.0']
    test(
      'test_upcie_ring_opencl_' + std.replace('.', ''),
      clang,
      args: [
        '-x', 'cl', '-cl-std=' + std, '-fsyntax-only', '-Werror',
        '-I', meson.project_source_root() / 'include',
        meson.current_source_dir() / 'test_upcie_ring.cl',
      ],
    )
  endforeach
endif
