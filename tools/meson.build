# The upcie command of uPCIe runs a program 'upcie-<name>' from its exec path as
# 'upcie <name>', and lists it under the section a '<name>.extension' names
upcie_libexecdir = get_option('libexecdir') / 'upcie'
upcie_extensiondir = get_option('datadir') / 'upcie' / 'extensions'

tools_conf = configuration_data()
tools_conf.set_quoted('UPCIE_IPC_VERSION', meson.project_version())
tools_config_h = configure_file(configuration: tools_conf, output: 'upcie_ipc_tools_config.h')

upcie_conform_bin = executable(
  'upcie-conform',
  ['upcie_conform.c'],
  dependencies: upcie_ipc_dep,
  install: not get_option('skip-install'),
  install_dir: upcie_libexecdir,
)

# dmamem_va_to_iova() asserts on every lookup, and the timings are those of a
# consumer built with NDEBUG
upcie_ipc_perf_bin = executable(
  'upcie-ipc-perf',
  ['upcie_ipc_perf.c', tools_config_h],
  dependencies: upcie_ipc_dep,
  c_args: ['-DNDEBUG'],
  install: not get_option('skip-install'),
  install_dir: upcie_libexecdir,
)

if not get_option('skip-install')
  install_data(
    ['conform.extension', 'ipc-perf.extension'],
    install_dir: upcie_extensiondir,
  )
endif

subdir('tests')
