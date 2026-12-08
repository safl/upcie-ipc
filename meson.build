project('upcie-ipc', 'c',
  version: '0.1.0',
  license: 'BSD-3-Clause',
  meson_version: '>=0.59',
  default_options: [
    'c_std=c11',
    'warning_level=2',
    'buildtype=release',
  ],
)

fs = import('fs')

conf_data = configuration_data()
if get_option('debug-logging').enabled()
  conf_data.set('UPCIE_DEBUG_ENABLED', true)
elif get_option('debug-logging').disabled()
  conf_data.set('UPCIE_DEBUG_ENABLED', false)
else
  conf_data.set('UPCIE_DEBUG_ENABLED', get_option('buildtype') == 'debug')
endif

conf = configure_file(
  configuration : conf_data,
  output : 'upcie_config.h'
)
add_project_arguments(['-include', 'upcie_config.h'], language: 'c')

# uPCIe from an installed upcie.pc, or from subprojects/upcie.wrap
upcie_dep = dependency('upcie')
# upcie_server.h takes a pthread mutex
threads_dep = dependency('threads')

# For other Meson projects: dependency('upcie-ipc') finds this one when it is a
# wrap or subproject, and an installed upcie-ipc through upcie-ipc.pc otherwise
upcie_ipc_dep = declare_dependency(
  include_directories: include_directories('include'),
  dependencies: [upcie_dep, threads_dep],
)
meson.override_dependency('upcie-ipc', upcie_ipc_dep)

# A parent project that takes upcie-ipc as a subproject only to build against it
# sets skip-install=true, so nothing of upcie-ipc lands in its prefix
if not get_option('skip-install')
  install_headers(
    [
      'include/upcie/upcie_ipc_all.h',
      'include/upcie/upcie_ring.h',
      'include/upcie/upcie_ipc_msg.h',
      'include/upcie/upcie_ipc.h',
      'include/upcie/upcie_ipc_mem.h',
      'include/upcie/upcie_server.h',
      'include/upcie/upcie_ipc_conform.h',
    ],
    subdir: 'upcie'
  )

  import('pkgconfig').generate(
    name: 'upcie-ipc',
    description: 'The uPCIe device server protocol, header-only',
    url: 'https://github.com/safl/upcie-ipc',
    requires: 'upcie',
    libraries: threads_dep,
  )
endif

# A project taking upcie-ipc through a wrap gets the dependency, not the tests
if not meson.is_subproject()
  subdir('tests')
  subdir('tools')
endif
