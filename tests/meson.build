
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
