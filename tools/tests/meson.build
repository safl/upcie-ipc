python3 = find_program('python3', required: false)
if python3.found()
  test(
    'upcie-ipc tools',
    python3,
    args: [files('test_tools.py'), upcie_conform_bin, upcie_ipc_perf_bin],
    timeout: 120,
  )
endif
