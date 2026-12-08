// SPDX-License-Identifier: BSD-3-Clause
// Copyright (c) Simon Andreas Frimann Lund <os@safl.dk>

/**
 * upcie ipc-perf: time the requests of the uPCIe device server protocol
 * ======================================================================
 *
 * Starts a device server of its own with a heap, device 0 in an IOMMU address space and device 1
 * in one without, and times each request of client threads against it, in the server's own
 * process and over its socket, per number of threads, connections and mappings held. It prints
 * the rows as YAML, in the section 'ipc'; a row that failed holds 'error' in place of its
 * timings. It runs as 'upcie ipc-perf', an extension of uPCIe's upcie command.
 */
#define _GNU_SOURCE
#include <ctype.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <time.h>
#include <upcie/upcie_ipc_all.h>

#include "upcie_ipc_tools_config.h"

#define PERF_REPS_MAX 1000
#define PERF_IPC_OPS 100 ///< Requests of each kind per client thread and repetition
#define PERF_IPC_MAPS_MAX 65536
#define PERF_IPC_HEAP_NBYTES (16 * MIB)
#define PERF_IPC_IOVA (1ULL << 40)
#define PERF_IPC_PAGE 4096ULL
#define PERF_IPC_REPORT_NPAGES_MAX 512

#define KIB (1024ULL)
#define MIB (1024ULL * KIB)

struct perf_opts {
	int reps;
	int maps_max;
};

static uint64_t
perf_now_ns(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);

	return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static int
perf_cmp_u64(const void *a, const void *b)
{
	uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;

	return (x > y) - (x < y);
}

/**
 * Sorts 'vals' and returns its median
 */
/**
 * A section of the output, and the number of its rows and of those that hold timings
 */
struct perf_sect {
	const char *name;
	int nrows;
	int ntimed;
};

static void
perf_sect_begin(struct perf_sect *sect, const char *name)
{
	sect->name = name;
	sect->nrows = 0;
	sect->ntimed = 0;
	printf("  %s:\n    rows:", name);
}

/**
 * Starts a row; the caller prints its fields and the closing '}'
 */
static void
perf_row_begin(struct perf_sect *sect)
{
	printf("\n      - {");
	sect->nrows += 1;
}

static void
perf_sect_end(struct perf_sect *sect)
{
	printf(sect->nrows ? "\n" : " []\n");
}

/**
 * Prints the section without rows and why it did not run, and, when the section needed the device
 * at 'bdf', the same on stderr
 */
static void
perf_sect_skip(struct perf_sect *sect, const char *name, const char *bdf, const char *why, int err)
{
	sect->name = name;
	sect->nrows = 0;
	sect->ntimed = 0;
	printf("  %s:\n", name);
	if (err) {
		printf("    skipped: '%s: %s'\n", why, strerror(-err));
	} else {
		printf("    skipped: '%s'\n", why);
	}
	printf("    rows: []\n");
	if (bdf && err) {
		fprintf(stderr, "upcie ipc-perf: %s: %s: %s: %s\n", name, bdf, why, strerror(-err));
	} else if (bdf) {
		fprintf(stderr, "upcie ipc-perf: %s: %s: %s\n", name, bdf, why);
	}
}

static void
perf_err_pr(const char *what, int err)
{
	printf("error: '%s: %s'", what, strerror(-err));
}

/**
 * Parses a decimal integer from 'min' to 'max'
 */
static int
perf_parse_int(const char *arg, long min, long max, int *val)
{
	long num;
	char *end;

	errno = 0;
	num = strtol(arg, &end, 10);
	if (errno || end == arg || *end || num < min || num > max) {
		return -EINVAL;
	}
	*val = (int)num;

	return 0;
}

/**
 * Whether 'bdf' is the address of a PCI function as sysfs names it, dddd:bb:dd.f in hexadecimal
 */
static void
perf_usage(void)
{
	printf("Usage: upcie ipc-perf [--reps <n>] [--maps-max <n>]\n");
	printf("\n");
	printf("Time the requests of the uPCIe device server protocol against a server of its own,\n");
	printf("whose socket goes under $TMPDIR, or /tmp where that is unset or too long.\n");
	printf("The exit status is 1 when no request was timed, and 2 on a usage error.\n");
	printf("\n");
	printf("Options:\n");
	printf("  --reps <n>         Repetitions of each timing, 1 to %d (default 5)\n",
	       PERF_REPS_MAX);
	printf("  --maps-max <n>     The server's maps_max, 4 to %d (default %d)\n",
	       PERF_IPC_MAPS_MAX, UPCIE_SERVER_MAPS_MAX);
}

/**
 * @return 0 on success, 1 when --help printed the usage, -EINVAL on a usage error
 */
static int
perf_parse(int argc, char **argv, struct perf_opts *opts)
{
	opts->reps = 5;
	opts->maps_max = UPCIE_SERVER_MAPS_MAX;

	for (int i = 0; i < argc; ++i) {
		const char *arg = argv[i];
		const char *val = (i + 1 < argc) ? argv[i + 1] : NULL;

		if (!strcmp(arg, "--help") || !strcmp(arg, "-h")) {
			perf_usage();
			return 1;
		}
		if ((!strcmp(arg, "--reps") || !strcmp(arg, "--maps-max")) && !val) {
			fprintf(stderr, "upcie ipc-perf: %s needs a value\n", arg);
			return -EINVAL;
		}
		if (!strcmp(arg, "--reps")) {
			if (perf_parse_int(val, 1, PERF_REPS_MAX, &opts->reps)) {
				fprintf(stderr, "upcie ipc-perf: --reps takes 1 to %d, not '%s'\n",
					PERF_REPS_MAX, val);
				return -EINVAL;
			}
			i += 1;
			continue;
		}
		if (!strcmp(arg, "--maps-max")) {
			if (perf_parse_int(val, 4, PERF_IPC_MAPS_MAX, &opts->maps_max)) {
				fprintf(stderr, "upcie ipc-perf: --maps-max takes 4 to %d, not '%s'\n",
					PERF_IPC_MAPS_MAX, val);
				return -EINVAL;
			}
			i += 1;
			continue;
		}
		fprintf(stderr, "upcie ipc-perf: unexpected argument '%s'; see 'upcie ipc-perf --help'\n",
			arg);
		return -EINVAL;
	}

	return 0;
}

/**
 * The device server of the ipc section: a heap, device 0 in an IOMMU address space whose mapper
 * maps nothing, and device 1 in an address space without an IOMMU, to which clients report
 * physical addresses
 */
struct perf_ipc_srv {
	struct upcie_server srv;
	struct dmamem dmem;
	struct dmamem_heap heap;
};

static int
perf_ipc_dma_map(void *UPCIE_UNUSED(arg), int UPCIE_UNUSED(fd),
		 const struct upcie_ipc_dma_map *UPCIE_UNUSED(cmd), uint8_t UPCIE_UNUSED(aspace),
		 enum upcie_ipc_iova_policy UPCIE_UNUSED(policy), uint64_t *UPCIE_UNUSED(iova),
		 uint64_t *desc_offset, uint64_t *cookie)
{
	*desc_offset = 0;
	*cookie = 1;

	return 0;
}

static int
perf_ipc_dma_unmap(void *UPCIE_UNUSED(arg), const struct upcie_server_map *UPCIE_UNUSED(map))
{
	return 0;
}

static void
perf_ipc_srv_term(struct perf_ipc_srv *ps)
{
	upcie_server_term(&ps->srv);
	dmamem_heap_term(&ps->heap);
	dmamem_destroy(&ps->dmem);
}

static int
perf_ipc_srv_init(struct perf_ipc_srv *ps, int maps_max, const char **what)
{
	size_t desc_offset = 0;
	uint8_t none;
	int err;

	memset(ps, 0, sizeof(*ps));
	*what = "upcie_server_init()";
	err = upcie_server_init(&ps->srv);
	if (err) {
		return err;
	}
	ps->srv.maps_max = (uint32_t)maps_max;

	*what = "the server's heap";
	err = dmamem_from_memfd(&ps->dmem, NULL, PERF_IPC_HEAP_NBYTES, PERF_IPC_PAGE);
	if (!err) {
		err = dmamem_heap_init(&ps->heap, &ps->dmem, PERF_IPC_PAGE);
		if (err) {
			dmamem_destroy(&ps->dmem);
		}
	}
	if (err) {
		upcie_server_term(&ps->srv);
		return err;
	}
	err = dmamem_heap_alloc(&ps->heap, hostmem_shared_desc_nbytes(0), &desc_offset);
	if (!err) {
		err = hostmem_shared_desc_fill_arithmetic(
			dmamem_heap_at_va(&ps->heap, desc_offset), PERF_IPC_HEAP_NBYTES,
			ps->dmem.base_iova);
	}
	if (err) {
		perf_ipc_srv_term(ps);
		return err;
	}
	ps->srv.heap = &ps->heap;
	ps->srv.heap_desc_offset = desc_offset;

	ps->srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	ps->srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	ps->srv.aspaces[0].ioas_id = 1;
	for (uint32_t d = 0; d < 2; ++d) {
		struct upcie_server_dev *dev = &ps->srv.devs[d];

		snprintf(dev->status.bdf, sizeof(dev->status.bdf), "0000:00:0%u.0", d);
		dev->status.backend = UPCIE_IPC_BACKEND_VFIO_CDEV;
		dev->status.iommu_group = -1;
		dev->info.flags = VFIO_DEVICE_FLAGS_PCI;
		dev->info.num_regions = VFIO_PCI_NUM_REGIONS;
	}
	ps->srv.ndevs = 2;
	*what = "upcie_server_aspace_add()";
	err = upcie_server_aspace_add(&ps->srv, UPCIE_IPC_ASPACE_KIND_NONE,
				      UPCIE_IPC_IOVA_POLICY_PHYS, 0, 0, &none);
	if (!err) {
		err = upcie_server_dev_aspace(&ps->srv, 1, none);
	}
	if (err) {
		perf_ipc_srv_term(ps);
		return err;
	}
	ps->srv.ops = (struct upcie_server_aspace_ops){.dma_map = perf_ipc_dma_map,
						       .dma_unmap = perf_ipc_dma_unmap};
	ps->srv.domain = (struct upcie_server_domain){.name = "upcie-perf 1"};

	return 0;
}

/**
 * Serve at 'path' in a process of its own until it is killed; returns only in the parent
 *
 * @return the server's pid, or a negative errno
 */
static pid_t
perf_ipc_srv_fork(int maps_max, const char *path)
{
	struct perf_ipc_srv ps;
	pid_t pid, parent = getpid();
	const char *what;

	pid = fork();
	if (pid) {
		return pid < 0 ? -errno : pid;
	}
	// The server ends with the tool, also when the tool ended before the prctl()
	if (prctl(PR_SET_PDEATHSIG, SIGKILL) || (getppid() != parent)) {
		_exit(2);
	}
	if (perf_ipc_srv_init(&ps, maps_max, &what) || upcie_server_listen(&ps.srv, path)) {
		_exit(2);
	}
	for (;;) {
		struct pollfd fds[UPCIE_SERVER_CONNS_MAX + 2];
		int n = upcie_server_pollfds(&ps.srv, fds, UPCIE_SERVER_CONNS_MAX + 2);

		if ((poll(fds, (nfds_t)n, -1) < 0) && (errno != EINTR)) {
			_exit(3);
		}
		for (int i = 0; i < n; ++i) {
			if (fds[i].revents) {
				upcie_server_step(&ps.srv, fds[i].fd, fds[i].revents);
			}
		}
	}
}

enum perf_ipc_op {
	PERF_IPC_DEVICE_INFO,
	PERF_IPC_HEAP,
	PERF_IPC_DMA_MAP,
	PERF_IPC_REPORT_1,
	PERF_IPC_REPORT_512,
	PERF_IPC_NOPS,
};

static const struct {
	const char *name;
	const char *first;
	const char *second; ///< NULL for an op of one request
	uint32_t npages;
} g_perf_ipc_ops[PERF_IPC_NOPS] = {
	{"device_info", "request", NULL, 0},
	{"heap", "alloc", "free", 0},
	{"dma_map", "map", "unmap", 0},
	{"map_report", "report", "remove", 1},
	{"map_report", "report", "remove", PERF_IPC_REPORT_NPAGES_MAX},
};

/**
 * One setup of the ipc section: its clients, and what each of their threads timed
 */
struct perf_ipc_run {
	struct perf_ipc_srv *local; ///< The server in this process, or NULL
	const char *path;           ///< The socket of the server in a process of its own
	const char *dir;            ///< The directory of 'path'
	pid_t pid;                  ///< The server in a process of its own
	int nthreads;
	int shared; ///< Whether the threads share one connection under 'lock'
	uint32_t held;
	int reps;
	uint64_t iova; ///< Where the setup's mappings go, apart from those of earlier setups
	pthread_barrier_t barrier;
	pthread_mutex_t lock;
	struct upcie_ipc_conn conn;
	int memfd;
	uint64_t *first[PERF_IPC_NOPS];
	uint64_t *second[PERF_IPC_NOPS];
	int err;
	const char *what;
};

struct perf_ipc_thread {
	struct perf_ipc_run *run;
	int idx;
	struct upcie_ipc_conn conn;
	pthread_t tid;
};

static void
perf_ipc_fail(struct perf_ipc_run *run, const char *what, int err)
{
	pthread_mutex_lock(&run->lock);
	if (!run->err) {
		run->err = err;
		run->what = what;
	}
	pthread_mutex_unlock(&run->lock);
}

static int
perf_ipc_connect(struct perf_ipc_run *run, struct upcie_ipc_conn *conn, const char **what)
{
	struct upcie_ipc_attach attach;
	int err;

	if (run->local) {
		*what = "upcie_server_connect_local()";
		err = upcie_server_connect_local(&run->local->srv, conn, 0);
	} else {
		*what = "upcie_ipc_conn_open()";
		err = upcie_ipc_conn_open(conn, run->path);
	}
	if (err) {
		return err;
	}
	for (uint32_t d = 0; d < 2; ++d) {
		int heap_fd, aspace_fd;

		*what = "upcie_ipc_conn_attach()";
		err = upcie_ipc_conn_attach(conn, d, &attach, &heap_fd, &aspace_fd);
		if (heap_fd >= 0) {
			close(heap_fd);
		}
		if (aspace_fd >= 0) {
			close(aspace_fd);
		}
		if (err) {
			break;
		}
	}

	return err;
}

static void
perf_ipc_disconnect(struct perf_ipc_run *run, struct upcie_ipc_conn *conn)
{
	if (run->local) {
		upcie_server_disconnect_local(&run->local->srv, conn);
	} else {
		upcie_ipc_conn_close(conn);
	}
}

/**
 * Make 'run->held' mappings of the connection numbered 'idx', which the timed requests leave be
 */
static int
perf_ipc_hold(struct perf_ipc_run *run, struct upcie_ipc_conn *conn, int idx)
{
	for (uint32_t i = 0; i < run->held; ++i) {
		struct upcie_ipc_dma_map map = {
			.hdr = {.dev_index = 0},
			.flags = UPCIE_IPC_DMA_MAP_FLAG_READ | UPCIE_IPC_DMA_MAP_FLAG_WRITE,
			.address = run->iova + ((uint64_t)idx << 32) + i * PERF_IPC_PAGE,
			.size = PERF_IPC_PAGE,
		};
		int err = upcie_ipc_conn_dma_map(conn, &map, run->memfd);

		if (err) {
			return err;
		}
	}

	return 0;
}

/**
 * Sends the first, or with 'second' set the second, request of 'op'
 */
static int
perf_ipc_request(struct perf_ipc_run *run, struct upcie_ipc_conn *conn, int idx,
		 enum perf_ipc_op op, int second, struct upcie_ipc_map_report *rep,
		 uint64_t *state)
{
	uint8_t info[1024] = {0};
	int err;

	if (run->shared) {
		pthread_mutex_lock(&run->lock);
	}
	switch (op) {
	case PERF_IPC_DEVICE_INFO:
		err = upcie_ipc_conn_device_info(conn, 0, (struct vfio_device_info *)info,
						 sizeof(info));
		break;
	case PERF_IPC_HEAP:
		err = second ? upcie_ipc_conn_heap_free(conn, *state)
			     : upcie_ipc_conn_heap_alloc(conn, PERF_IPC_PAGE, 0, state, NULL);
		break;
	case PERF_IPC_DMA_MAP:
		if (second) {
			err = upcie_ipc_conn_dma_unmap(conn, *state);
		} else {
			struct upcie_ipc_dma_map map = {
				.flags =
					UPCIE_IPC_DMA_MAP_FLAG_READ | UPCIE_IPC_DMA_MAP_FLAG_WRITE,
				.address = run->iova + ((uint64_t)idx << 32) + (1ULL << 31),
				.size = PERF_IPC_PAGE,
			};

			if (run->shared) {
				map.address += (uint64_t)idx * PERF_IPC_PAGE;
			}
			err = upcie_ipc_conn_dma_map(conn, &map, run->memfd);
			*state = map.region;
		}
		break;
	default: {
		uint64_t *pages = (uint64_t *)(rep + 1);
		uint32_t npages = g_perf_ipc_ops[op].npages;

		memset(rep, 0, sizeof(*rep));
		rep->hdr.dev_index = 1;
		rep->kind = UPCIE_IPC_MAP_KIND_HOST;
		rep->nbytes = npages * PERF_IPC_PAGE;
		rep->iova = run->iova + ((uint64_t)idx << 32);
		if (second) {
			rep->removed = 1;
		} else {
			rep->npages = npages;
			rep->page_nbytes = PERF_IPC_PAGE;
			for (uint32_t i = 0; i < npages; ++i) {
				pages[i] = rep->iova + i * PERF_IPC_PAGE;
			}
		}
		err = upcie_ipc_conn_map_report(conn, rep);
		break;
	}
	}
	if (run->shared) {
		pthread_mutex_unlock(&run->lock);
	}

	return err;
}

static void *
perf_ipc_client(void *arg)
{
	struct perf_ipc_thread *t = arg;
	struct perf_ipc_run *run = t->run;
	struct upcie_ipc_conn *conn = run->shared ? &run->conn : &t->conn;
	struct upcie_ipc_map_report *rep;
	const char *what = "malloc()";
	int err = 0;

	rep = malloc(sizeof(*rep) + PERF_IPC_REPORT_NPAGES_MAX * sizeof(uint64_t));
	if (!rep) {
		err = -ENOMEM;
	}
	if (!err && !run->shared) {
		err = perf_ipc_connect(run, conn, &what);
		if (!err) {
			what = "holding the mappings";
			err = perf_ipc_hold(run, conn, t->idx);
		}
	}
	if (err) {
		perf_ipc_fail(run, what, err);
	}

	for (int op = 0; op < PERF_IPC_NOPS; ++op) {
		for (int r = 0; r < run->reps; ++r) {
			pthread_barrier_wait(&run->barrier);
			for (int k = 0; !run->err && (k < PERF_IPC_OPS); ++k) {
				size_t at = ((size_t)t->idx * run->reps + r) * PERF_IPC_OPS + k;
				uint64_t state = 0, t0, t1, t2;

				t0 = perf_now_ns();
				err = perf_ipc_request(run, conn, t->idx, op, 0, rep, &state);
				t1 = perf_now_ns();
				if (!err && g_perf_ipc_ops[op].second) {
					err = perf_ipc_request(run, conn, t->idx, op, 1, rep,
							       &state);
				}
				t2 = perf_now_ns();
				if (err) {
					perf_ipc_fail(run, g_perf_ipc_ops[op].name, err);
					break;
				}
				run->first[op][at] = t1 - t0;
				run->second[op][at] = t2 - t1;
			}
		}
	}

	if (!run->shared && conn->sock >= 0) {
		perf_ipc_disconnect(run, conn);
	}
	free(rep);

	return NULL;
}

/**
 * Sorts 'vals' and returns the value at 'per' percent of them
 */
static uint64_t
perf_percentile(uint64_t *vals, size_t count, int per)
{
	qsort(vals, count, sizeof(*vals), perf_cmp_u64);

	return vals[(count - 1) * (size_t)per / 100];
}

static void
perf_ipc_row(struct perf_sect *sect, const struct perf_opts *opts, struct perf_ipc_run *run,
	     enum perf_ipc_op op)
{
	size_t count = (size_t)run->nthreads * run->reps * PERF_IPC_OPS;

	perf_row_begin(sect);
	printf("mode: %s, threads: %d, connection: %s, maps_max: %d, held: %u, op: %s, ",
	       run->local ? "local" : "socket", run->nthreads, run->shared ? "shared" : "own",
	       opts->maps_max, run->held, g_perf_ipc_ops[op].name);
	if (g_perf_ipc_ops[op].npages) {
		printf("pages: %u, ", g_perf_ipc_ops[op].npages);
	}
	if (run->err) {
		perf_err_pr(run->what, run->err);
		printf("}");
		return;
	}
	printf("%s_median_ns: %" PRIu64 ", ", g_perf_ipc_ops[op].first,
	       perf_percentile(run->first[op], count, 50));
	printf("%s_p99_ns: %" PRIu64, g_perf_ipc_ops[op].first,
	       perf_percentile(run->first[op], count, 99));
	if (g_perf_ipc_ops[op].second) {
		printf(", %s_median_ns: %" PRIu64 ", ", g_perf_ipc_ops[op].second,
		       perf_percentile(run->second[op], count, 50));
		printf("%s_p99_ns: %" PRIu64, g_perf_ipc_ops[op].second,
		       perf_percentile(run->second[op], count, 99));
	}
	printf("}");
	sect->ntimed += 1;
}

/** What a SIGINT or SIGTERM during the ipc section kills and removes */
static struct {
	volatile pid_t pid;
	char path[sizeof(((struct sockaddr_un *)0)->sun_path)];
	char dir[sizeof(((struct sockaddr_un *)0)->sun_path)];
} g_perf_ipc_left;

/**
 * Runs one setup and prints a row per op
 */
static void
perf_ipc_setup(const struct perf_opts *opts, struct perf_sect *sect, struct perf_ipc_run *run)
{
	struct perf_ipc_thread threads[16];
	size_t count = (size_t)run->nthreads * run->reps * PERF_IPC_OPS;
	int started = 0, err = 0;

	run->err = 0;
	run->what = NULL;
	for (int op = 0; op < PERF_IPC_NOPS; ++op) {
		run->first[op] = calloc(count, sizeof(uint64_t));
		run->second[op] = calloc(count, sizeof(uint64_t));
		if (!run->first[op] || !run->second[op]) {
			err = -ENOMEM;
			run->what = "calloc()";
		}
	}
	if (!err && run->shared) {
		err = perf_ipc_connect(run, &run->conn, &run->what);
		if (!err) {
			run->what = "holding the mappings";
			err = perf_ipc_hold(run, &run->conn, 0);
		}
	}
	if (!err) {
		err = -pthread_barrier_init(&run->barrier, NULL, (unsigned int)run->nthreads);
		run->what = err ? "pthread_barrier_init()" : NULL;
	}
	run->err = err;
	for (int i = 0; !err && (i < run->nthreads); ++i) {
		threads[i] = (struct perf_ipc_thread){.run = run, .idx = i};
		threads[i].conn.sock = -1;
		err = -pthread_create(&threads[i].tid, NULL, perf_ipc_client, &threads[i]);
		if (err) {
			// The started threads wait at the barrier for the others; this process
			// cannot release them, so it ends, and takes the server along
			fprintf(stderr, "upcie ipc-perf: pthread_create(): %s\n", strerror(-err));
			// Before waitpid(), after which the kernel may give the pid to another
			// process
			g_perf_ipc_left.pid = 0;
			kill(run->pid, SIGKILL);
			waitpid(run->pid, NULL, 0);
			unlink(run->path);
			rmdir(run->dir);
			exit(1);
		}
		started += 1;
	}
	for (int i = 0; i < started; ++i) {
		pthread_join(threads[i].tid, NULL);
	}
	if (started) {
		pthread_barrier_destroy(&run->barrier);
	}
	if (run->shared && (run->conn.sock >= 0)) {
		perf_ipc_disconnect(run, &run->conn);
	}

	for (int op = 0; op < PERF_IPC_NOPS; ++op) {
		perf_ipc_row(sect, opts, run, op);
		free(run->first[op]);
		free(run->second[op]);
	}
}

static void
perf_ipc_on_signal(int sig)
{
	struct sigaction dfl = {.sa_handler = SIG_DFL};

	if (g_perf_ipc_left.dir[0]) {
		if (g_perf_ipc_left.pid > 0) {
			kill(g_perf_ipc_left.pid, SIGKILL);
		}
		unlink(g_perf_ipc_left.path);
		rmdir(g_perf_ipc_left.dir);
	}
	sigaction(sig, &dfl, NULL);
	raise(sig);
}

/**
 * Times requests to a server in this process, whose clients step it while they wait, as a
 * program that serves itself does, and to a server in a process of its own over a unix socket
 */
static void
perf_ipc(const struct perf_opts *opts, struct perf_sect *sect)
{
	static const struct {
		int nthreads;
		int shared;
	} clients[] = {{1, 0}, {4, 0}, {16, 0}, {4, 1}};
	// Room for "/server.sock" in a sun_path
	char dir[sizeof(((struct sockaddr_un *)0)->sun_path) - 16];
	char path[sizeof(dir) + 16];
	const char *tmp = getenv("TMPDIR");
	struct sigaction on_signal = {.sa_handler = perf_ipc_on_signal}, old_int, old_term;
	struct perf_ipc_srv local;
	struct perf_ipc_run run;
	const char *what;
	int err, memfd, seq = 0;
	pid_t pid = -1;

	memfd = memfd_create("upcie-perf-ipc", MFD_CLOEXEC);
	if ((memfd < 0) || ftruncate(memfd, PERF_IPC_PAGE)) {
		perf_sect_skip(sect, "ipc", NULL, "memfd_create()", -errno);
		if (memfd >= 0) {
			close(memfd);
		}
		return;
	}
	if (!tmp || (tmp[0] != '/') ||
	    (snprintf(dir, sizeof(dir), "%s/upcie-perf-XXXXXX", tmp) >= (int)sizeof(dir))) {
		snprintf(dir, sizeof(dir), "/tmp/upcie-perf-XXXXXX");
	}
	if (!mkdtemp(dir)) {
		perf_sect_skip(sect, "ipc", NULL, "mkdtemp()", -errno);
		close(memfd);
		return;
	}
	snprintf(path, sizeof(path), "%s/server.sock", dir);
	snprintf(g_perf_ipc_left.path, sizeof(g_perf_ipc_left.path), "%s", path);
	snprintf(g_perf_ipc_left.dir, sizeof(g_perf_ipc_left.dir), "%s", dir);
	sigemptyset(&on_signal.sa_mask);
	// A signal ignored at the start, as in a background job of a shell, stays ignored
	sigaction(SIGINT, NULL, &old_int);
	sigaction(SIGTERM, NULL, &old_term);
	if (old_int.sa_handler != SIG_IGN) {
		sigaction(SIGINT, &on_signal, NULL);
	}
	if (old_term.sa_handler != SIG_IGN) {
		sigaction(SIGTERM, &on_signal, NULL);
	}
	fflush(stdout);
	pid = perf_ipc_srv_fork(opts->maps_max, path);
	if (pid < 0) {
		perf_sect_skip(sect, "ipc", NULL, "fork()", pid);
		goto out;
	}
	g_perf_ipc_left.pid = pid;
	// The server makes its socket once it listens
	for (int i = 0; i < 5000; ++i) {
		struct upcie_ipc_conn probe;

		if (!upcie_ipc_conn_open(&probe, path)) {
			upcie_ipc_conn_close(&probe);
			break;
		}
		usleep(1000);
	}
	err = perf_ipc_srv_init(&local, opts->maps_max, &what);
	if (err) {
		perf_sect_skip(sect, "ipc", NULL, what, err);
		goto out;
	}

	perf_sect_begin(sect, "ipc");
	for (int m = 0; m < 2; ++m) {
		for (size_t c = 0; c < sizeof(clients) / sizeof(*clients); ++c) {
			// Each thread on a shared connection holds a slot for its own request
			uint32_t room = clients[c].shared ? (uint32_t)clients[c].nthreads : 1;
			uint32_t helds[] = {0, (uint32_t)opts->maps_max / 2,
					    (uint32_t)opts->maps_max - room};

			for (size_t h = 0; h < sizeof(helds) / sizeof(*helds); ++h) {
				if ((h && (helds[h] <= helds[h - 1])) ||
				    (helds[h] > (uint32_t)opts->maps_max - room)) {
					continue;
				}
				run = (struct perf_ipc_run){
					.local = m ? NULL : &local,
					.path = path,
					.dir = dir,
					.pid = pid,
					.nthreads = clients[c].nthreads,
					.shared = clients[c].shared,
					.held = helds[h],
					.reps = opts->reps,
					// A server releases a closed connection's mappings after
					// the next setup may have started
					.iova = PERF_IPC_IOVA + ((uint64_t)seq++ << 36),
					.memfd = memfd,
				};
				run.conn.sock = -1;
				pthread_mutex_init(&run.lock, NULL);
				perf_ipc_setup(opts, sect, &run);
				pthread_mutex_destroy(&run.lock);
			}
		}
	}
	perf_sect_end(sect);
	perf_ipc_srv_term(&local);

out:
	// Before waitpid(), after which the kernel may give the pid to another process
	g_perf_ipc_left.pid = 0;
	if (pid > 0) {
		kill(pid, SIGKILL);
		waitpid(pid, NULL, 0);
		unlink(path);
	}
	rmdir(dir);
	g_perf_ipc_left.dir[0] = 0;
	sigaction(SIGINT, &old_int, NULL);
	sigaction(SIGTERM, &old_term, NULL);
	close(memfd);
}

/**
 * @return 0 when a request was timed, 1 otherwise, 2 on a usage error
 */
int
main(int argc, char **argv)
{
	struct perf_opts opts;
	struct perf_sect sect;
	int err = perf_parse(argc - 1, argv + 1, &opts);

	if (err) {
		return err > 0 ? 0 : 2;
	}

	printf("upcie_ipc_perf:\n");
	printf("  version: '%s'\n", UPCIE_IPC_VERSION);
	printf("  reps: %d\n", opts.reps);
	perf_ipc(&opts, &sect);
	if (!sect.ntimed) {
		fprintf(stderr, "upcie ipc-perf: no request was timed\n");
		return 1;
	}

	return 0;
}
