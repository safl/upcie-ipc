// SPDX-License-Identifier: BSD-3-Clause
// Copyright (c) Simon Andreas Frimann Lund <os@safl.dk>

/**
 * upcie-ipc: the uPCIe device server protocol, umbrella header
 * ============================================================
 *
 * Includes uPCIe's umbrella header, then the protocol's headers in the order
 * they depend on each other. A program may include the headers it needs
 * instead, after <upcie/upcie.h>.
 *
 * @file upcie_ipc_all.h
 * @version 0.1.0
 */

#ifndef __UPCIE_IPC_ALL_H
#define __UPCIE_IPC_ALL_H

// First, as it defines _GNU_SOURCE before any system header
#include <upcie/upcie.h>

#include <poll.h>
#include <pthread.h>
#include <stdarg.h>
#include <stddef.h>
#include <sys/resource.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>

#ifdef __cplusplus
extern "C" {
#endif

#include <upcie/upcie_ring.h>
#include <upcie/upcie_ipc_msg.h>
#include <upcie/upcie_ipc.h>
#include <upcie/upcie_ipc_mem.h>
#include <upcie/upcie_server.h>
#include <upcie/upcie_ipc_conform.h>

#ifdef __cplusplus
}
#endif

#endif // __UPCIE_IPC_ALL_H
