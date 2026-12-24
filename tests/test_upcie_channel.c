// SPDX-License-Identifier: BSD-3-Clause
// Copyright (c) Simon Andreas Frimann Lund <os@safl.dk>

/**
 * Mediate requests from clients through channels of the server base
 * ==================================================================
 *
 * A server is forked whose device is software: its mapper maps a client's
 * memfd into the server and gives the server's address as the IOVA, and its
 * domain, "upcie-chan-test 1", takes requests from channels on a thread of
 * its own, checks them, and carries them out on that memory. A request fills
 * a range with a byte, sums a range, or erases it, which only a client in the
 * delegated arrangement may ask for. Asked to, the device holds what it took
 * until told to go on. Clients are admitted in the mediated arrangement unless
 * the next one is asked to be delegated.
 *
 * The clients check what a mediated client is given, and that a request the
 * server must refuse completes with an error and reaches no device, that a
 * held region cannot be unmapped, that credits bound what the server takes,
 * that a client that breaks its rings loses its connection, that one that
 * does not reap stalls only itself, and that the server unmaps a departed
 * client's memory only after the device is done with it.
 */
#define _GNU_SOURCE
#include <upcie/upcie_ipc_all.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/wait.h>

#define SERVER_DOMAIN "upcie-chan-test 1"
#define SERVER_HEAP_NBYTES (2 * 1024 * 1024)
#define SERVER_PIN_MAX_NBYTES (8 * 1024 * 1024)
#define SERVER_SQ_NSLOTS 64
#define SERVER_CQ_NSLOTS 16
#define SERVER_CREDITS SERVER_CQ_NSLOTS ///< A credit per entry of the completion ring
#define DESCRIBED_PAGE_SIZE (1U << 30)  ///< Makes the mapper describe the mapping in the heap
#define TAKE_MAX 16
#define PENDING_MAX 1024
#define BUF_NBYTES (64 * 1024)

#define DOMAIN_QUIT 'Q'
#define DOMAIN_HOLD 'H'
#define DOMAIN_UNHOLD 'U'
#define DOMAIN_COUNTS 'C'
#define DOMAIN_ADMIT_DIRECT 'D'
#define DOMAIN_IN_ORDER 'O' ///< The next channel is created with UPCIE_IPC_CHANNEL_FLAG_IN_ORDER
#define DOMAIN_ABORT 'A'    ///< A destroyed channel's requests are aborted, not carried out
#define DOMAIN_NO_ABORT 'N'
#define DOMAIN_FDS_LOW 'L'   ///< RLIMIT_NOFILE a few channels above what the server holds
#define DOMAIN_FDS_HIGH 'R'  ///< RLIMIT_NOFILE as it was
#define DOMAIN_FDS_PROBE 'P' ///< Open as many descriptors as the server may accept and receive
#define CHANNEL_REFUSE 0xee ///< A CHANNEL_CREATE payload the test domain refuses

#define OP_FILL 1  ///< The device writes pattern into the range
#define OP_SUM 2   ///< The device reads the range, and completes with the sum of its bytes
#define OP_ERASE 3 ///< The device writes zeros; for a delegated client only

struct req {
	struct upcie_ring_req hdr;
	uint32_t opcode;
	uint32_t pattern;
	struct upcie_ipc_ring_buf buf;
	uint8_t _rsvd[16];
};

/**
 * A request of two slots; the device takes the pattern from the second
 */
struct req_long {
	struct req r;
	uint32_t pattern;
	uint8_t _rsvd[60];
};

struct cpl {
	struct upcie_ring_cpl hdr;
};

UPCIE_STATIC_ASSERT(sizeof(struct req) == 64, "req")
UPCIE_STATIC_ASSERT(sizeof(struct req_long) == 2 * sizeof(struct req), "req_long")
UPCIE_STATIC_ASSERT(sizeof(struct cpl) == 16, "cpl")

struct counts {
	uint32_t device_ops;       ///< Requests that reached the device
	uint32_t wakes;            ///< Wake-ups the clients sent
	uint32_t unmap_while_held; ///< Unmaps of memory the device still held
	uint32_t unmaps;
	uint32_t dma_maps;     ///< Calls of the mapper
	uint32_t outbox_nmsgs; ///< Messages in the outboxes of all connections
};

struct dom_msg {
	struct upcie_ipc_hdr hdr;
	uint8_t what;
	uint8_t _rsvd[7];
	struct counts counts;
};

/**
 * A request the device holds
 */
struct pending {
	struct upcie_server_map *held;
	uint64_t tag;
	uint32_t opcode;
	uint32_t pattern;
	uint64_t iova;
	uint64_t nbytes;
};

/**
 * The domain's state of a channel
 */
struct tchan {
	struct upcie_server_channel *ch;
	int closing;  ///< Destroyed or released; the device finishes, then the base frees it
	int released; ///< Closing because its client went
	int broken;
	struct pending pending[SERVER_CREDITS];
	uint32_t npending;
};

static struct {
	pthread_mutex_t lock;
	pthread_cond_t cond;
	struct tchan *chans[UPCIE_SERVER_CONNS_MAX * UPCIE_SERVER_CHANNELS_MAX];
	uint32_t nchans;
	int hold;
	int stop;
	uint64_t events; ///< Changes the taker waits for, counted so that none is lost
	int admit_delegated;
	int in_order;
	int abort;
	struct counts counts;
	int pipe[2]; ///< Written by signal_taker(), so that the taker's poll returns
	struct {
		uint64_t iova;
		uint64_t nbytes;
	} held[PENDING_MAX];
	uint32_t nheld;
} g_dom = {
	.lock = PTHREAD_MUTEX_INITIALIZER,
	.cond = PTHREAD_COND_INITIALIZER,
	.pipe = {-1, -1},
};

static struct upcie_server g_srv;
static int g_quit;
static char g_path[108];

/**
 * Tell the taker something changed; with g_dom.lock held
 */
static void
signal_taker(void)
{
	ssize_t UPCIE_UNUSED(rc) = write(g_dom.pipe[1], "", 1);

	g_dom.events += 1;
	pthread_cond_signal(&g_dom.cond);
}

static enum upcie_server_admit
test_admit(void *UPCIE_UNUSED(arg), const struct ucred *UPCIE_UNUSED(cred))
{
	enum upcie_server_admit admit = UPCIE_SERVER_ADMIT_MEDIATED;

	pthread_mutex_lock(&g_dom.lock);
	if (g_dom.admit_delegated) {
		g_dom.admit_delegated = 0;
		admit = UPCIE_SERVER_ADMIT_FULL;
	}
	pthread_mutex_unlock(&g_dom.lock);

	return admit;
}

/** The policy the last DMA_MAP gave test_dma_map() */
static int g_last_policy;

static uint32_t g_dma_map_calls; ///< Every call of test_dma_map(), refused or not

static int
test_dma_map(void *UPCIE_UNUSED(arg), int fd, const struct upcie_ipc_dma_map *cmd,
	     uint8_t UPCIE_UNUSED(aspace), enum upcie_ipc_iova_policy policy, uint64_t *iova,
	     uint64_t *desc_offset, uint64_t *UPCIE_UNUSED(cookie))
{
	g_dma_map_calls += 1;
	void *va;

	g_last_policy = (int)policy;
	if ((cmd->flags & UPCIE_IPC_DMA_MAP_FLAG_DMABUF) || (policy == UPCIE_IPC_IOVA_POLICY_VA)) {
		return -EINVAL;
	}
	pthread_mutex_lock(&g_dom.lock);
	g_dom.counts.dma_maps += 1;
	pthread_mutex_unlock(&g_dom.lock);
	va = mmap(NULL, cmd->size,
		  PROT_READ | ((cmd->flags & UPCIE_IPC_DMA_MAP_FLAG_WRITE) ? PROT_WRITE : 0),
		  MAP_SHARED, fd, (off_t)cmd->offset);
	if (va == MAP_FAILED) {
		return -errno;
	}
	*iova = (uint64_t)(uintptr_t)va;
	// As a mapper without an IOMMU does, with a description of every page
	*desc_offset = (cmd->page_size == DESCRIBED_PAGE_SIZE) ? 0 : UPCIE_IPC_DMA_MAP_NO_DESC;

	return 0;
}

static int
test_dma_unmap(void *UPCIE_UNUSED(arg), const struct upcie_server_map *map)
{
	uint64_t iova = map->status.iova, size = map->status.nbytes;

	pthread_mutex_lock(&g_dom.lock);
	for (uint32_t i = 0; i < g_dom.nheld; ++i) {
		if ((g_dom.held[i].iova < iova + size) &&
		    (iova < g_dom.held[i].iova + g_dom.held[i].nbytes)) {
			g_dom.counts.unmap_while_held += 1;
		}
	}
	g_dom.counts.unmaps += 1;
	pthread_mutex_unlock(&g_dom.lock);

	return munmap((void *)(uintptr_t)iova, size) ? -errno : 0;
}

static void
held_add(uint64_t iova, uint64_t nbytes)
{
	pthread_mutex_lock(&g_dom.lock);
	if (g_dom.nheld < PENDING_MAX) {
		g_dom.held[g_dom.nheld].iova = iova;
		g_dom.held[g_dom.nheld].nbytes = nbytes;
		g_dom.nheld += 1;
	}
	pthread_mutex_unlock(&g_dom.lock);
}

static void
held_remove(uint64_t iova, uint64_t nbytes)
{
	pthread_mutex_lock(&g_dom.lock);
	for (uint32_t i = 0; i < g_dom.nheld; ++i) {
		if ((g_dom.held[i].iova == iova) && (g_dom.held[i].nbytes == nbytes)) {
			g_dom.held[i] = g_dom.held[--g_dom.nheld];
			break;
		}
	}
	pthread_mutex_unlock(&g_dom.lock);
}

static int
test_handle(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn),
	    struct upcie_ipc_hdr *msg, size_t UPCIE_UNUSED(buf_nbytes), int *UPCIE_UNUSED(fds),
	    uint32_t UPCIE_UNUSED(nfds), int *UPCIE_UNUSED(reply_fds),
	    uint32_t *UPCIE_UNUSED(reply_nfds))
{
	struct dom_msg *dm = (void *)msg;

	if (msg->nbytes < sizeof(*dm)) {
		return -EINVAL;
	}
	pthread_mutex_lock(&g_dom.lock);
	switch (dm->what) {
	case DOMAIN_QUIT:
		g_quit = 1;
		break;
	case DOMAIN_HOLD:
		g_dom.hold = 1;
		break;
	case DOMAIN_UNHOLD:
		g_dom.hold = 0;
		signal_taker();
		break;
	case DOMAIN_ADMIT_DIRECT:
		g_dom.admit_delegated = 1;
		break;
	case DOMAIN_IN_ORDER:
		g_dom.in_order = 1;
		break;
	case DOMAIN_FDS_LOW:
	case DOMAIN_FDS_HIGH: {
		static struct rlimit was;
		struct rlimit rl;
		DIR *dir = opendir("/proc/self/fd");
		rlim_t nopen = 0;

		if (dm->what == DOMAIN_FDS_HIGH) {
			setrlimit(RLIMIT_NOFILE, &was);
			break;
		}
		while (dir && readdir(dir)) {
			nopen += 1;
		}
		if (dir) {
			closedir(dir);
		}
		getrlimit(RLIMIT_NOFILE, &was);
		rl = was;
		rl.rlim_cur = nopen + UPCIE_SERVER_FDS_RESERVE + 4;
		setrlimit(RLIMIT_NOFILE, &rl);
		break;
	}
	case DOMAIN_FDS_PROBE: {
		static int fds[UPCIE_SERVER_CONNS_MAX + UPCIE_IPC_RECV_FDS_MAX];
		int n = 0, err = 0;

		for (; n < (int)(sizeof(fds) / sizeof(*fds)); ++n) {
			fds[n] = fcntl(0, F_DUPFD_CLOEXEC, 0);
			if (fds[n] < 0) {
				err = -EMFILE;
				break;
			}
		}
		while (n-- > 0) {
			close(fds[n]);
		}
		pthread_mutex_unlock(&g_dom.lock);
		return err ? err : (int)msg->nbytes;
	}
	case DOMAIN_ABORT:
	case DOMAIN_NO_ABORT:
		g_dom.abort = (dm->what == DOMAIN_ABORT);
		signal_taker();
		break;
	default:
		break;
	}
	dm->counts = g_dom.counts;
	pthread_mutex_unlock(&g_dom.lock);
	// A callback runs with the base's lock held
	dm->counts.outbox_nmsgs = 0;
	for (int i = 0; i < UPCIE_SERVER_CONNS_MAX; ++i) {
		dm->counts.outbox_nmsgs += (g_srv.conns[i].sock >= 0) ? g_srv.conns[i].nout : 0;
	}

	return sizeof(*dm);
}

static int
test_channel_open(void *UPCIE_UNUSED(arg), struct upcie_server_channel *ch,
		  struct upcie_ipc_channel_info *msg, size_t room)
{
	const uint32_t n = msg->hdr.nbytes - (uint32_t)sizeof(*msg);
	uint8_t *payload = (uint8_t *)(msg + 1);
	struct tchan *t;

	// The test domain's payload: bytes it answers with each incremented, or
	// CHANNEL_REFUSE alone, which it refuses
	if ((n == 1) && (payload[0] == CHANNEL_REFUSE)) {
		return -EINVAL;
	}
	if (n > room) {
		return -EMSGSIZE;
	}
	t = calloc(1, sizeof(*t));
	if (!t) {
		return -ENOMEM;
	}
	t->ch = ch;
	ch->domain = t;
	pthread_mutex_lock(&g_dom.lock);
	g_dom.chans[g_dom.nchans++] = t;
	if (g_dom.in_order) {
		msg->flags |= UPCIE_IPC_CHANNEL_FLAG_IN_ORDER;
		g_dom.in_order = 0;
	}
	signal_taker();
	pthread_mutex_unlock(&g_dom.lock);
	for (uint32_t i = 0; i < n; ++i) {
		payload[i] += 1;
	}

	return (int)n;
}

static int
test_channel_close(void *UPCIE_UNUSED(arg), struct upcie_server_channel *ch)
{
	struct tchan *t = ch->domain;

	pthread_mutex_lock(&g_dom.lock);
	t->closing = 1;
	signal_taker();
	pthread_mutex_unlock(&g_dom.lock);

	return -EINPROGRESS;
}

static int
test_release(void *UPCIE_UNUSED(arg), struct upcie_server_conn *conn)
{
	int owed = 0;

	pthread_mutex_lock(&g_dom.lock);
	for (uint32_t i = 0; i < g_dom.nchans; ++i) {
		if (g_dom.chans[i]->ch->conn == conn) {
			g_dom.chans[i]->closing = 1;
			g_dom.chans[i]->released = 1;
			owed = 1;
		}
	}
	signal_taker();
	pthread_mutex_unlock(&g_dom.lock);

	return owed ? -EINPROGRESS : 0;
}

/**
 * Check a request the server took, and hand it to the device or complete it
 */
static void
device_take(struct tchan *t, const struct req *r)
{
	struct upcie_server_conn *conn = t->ch->conn;
	struct cpl c = {.hdr = {.tag = r->hdr.tag}};
	uint32_t pattern = (r->hdr.nslots == 2) ? ((const struct req_long *)r)->pattern : r->pattern;
	struct upcie_server_map *held = NULL;
	uint32_t access = 0;
	uint64_t iova = 0;
	int err;

	switch (r->opcode) {
	case OP_FILL:
	case OP_ERASE:
		access = UPCIE_IPC_DMA_MAP_FLAG_WRITE;
		break;
	case OP_SUM:
		access = UPCIE_IPC_DMA_MAP_FLAG_READ;
		break;
	default:
		c.hdr.error = EINVAL;
		upcie_server_channel_complete(t->ch, &c);
		return;
	}
	if ((r->opcode == OP_ERASE) && conn->mediated) {
		c.hdr.error = EPERM;
		upcie_server_channel_complete(t->ch, &c);
		return;
	}
	err = upcie_server_region_get(conn, &r->buf, access, &iova, &held);
	if (err) {
		c.hdr.error = (uint32_t)-err;
		upcie_server_channel_complete(t->ch, &c);
		return;
	}
	held_add(iova, r->buf.nbytes);
	t->pending[t->npending++] = (struct pending){
		.held = held,
		.tag = r->hdr.tag,
		.opcode = r->opcode,
		.pattern = pattern,
		.iova = iova,
		.nbytes = r->buf.nbytes,
	};
}

/**
 * Carry out what the device holds of a channel, and complete it
 */
static uint32_t
device_run(struct tchan *t)
{
	uint32_t n = t->npending;

	for (uint32_t i = 0; i < n; ++i) {
		struct pending *p = &t->pending[i];
		struct cpl c = {.hdr = {.tag = p->tag}};
		uint8_t *mem = (void *)(uintptr_t)p->iova;
		uint32_t sum = 0;

		switch (p->opcode) {
		case OP_FILL:
			memset(mem, (int)p->pattern, p->nbytes);
			break;
		case OP_ERASE:
			memset(mem, 0, p->nbytes);
			break;
		case OP_SUM:
			for (uint64_t j = 0; j < p->nbytes; ++j) {
				sum += mem[j];
			}
			c.hdr.status = sum;
			break;
		}
		held_remove(p->iova, p->nbytes);
		upcie_server_region_put(p->held);
		upcie_server_channel_complete(t->ch, &c);
	}
	pthread_mutex_lock(&g_dom.lock);
	g_dom.counts.device_ops += n;
	pthread_mutex_unlock(&g_dom.lock);
	t->npending = 0;

	return n;
}

/**
 * Take back what the device holds of a channel without carrying it out, and
 * complete it as aborted
 */
static void
device_abort(struct tchan *t)
{
	for (uint32_t i = 0; i < t->npending; ++i) {
		struct pending *p = &t->pending[i];
		struct cpl c = {.hdr = {.tag = p->tag, .error = ECANCELED}};

		held_remove(p->iova, p->nbytes);
		upcie_server_region_put(p->held);
		upcie_server_channel_complete(t->ch, &c);
	}
	t->npending = 0;
}

/**
 * Remove a channel the device is done with, and tell the base; never with
 * g_dom.lock held, since the base's lock is taken
 */
static void
device_finish(struct tchan *t)
{
	struct upcie_server_conn *conn = t->ch->conn;
	int released = t->released, last = 1;

	pthread_mutex_lock(&g_dom.lock);
	for (uint32_t i = 0; i < g_dom.nchans; ++i) {
		if (g_dom.chans[i] == t) {
			g_dom.chans[i] = g_dom.chans[--g_dom.nchans];
			break;
		}
	}
	for (uint32_t i = 0; i < g_dom.nchans; ++i) {
		last &= (g_dom.chans[i]->ch->conn != conn);
	}
	pthread_mutex_unlock(&g_dom.lock);
	free(t);

	if (!released || last) {
		upcie_server_done(&g_srv, conn, 0);
	}
}

static void *
device_main(void *UPCIE_UNUSED(arg))
{
	struct tchan *chans[UPCIE_SERVER_CONNS_MAX * UPCIE_SERVER_CHANNELS_MAX];
	static struct req_long reqs[TAKE_MAX];

	for (;;) {
		uint32_t nchans, work = 0;
		uint64_t events;
		int hold, aborting;

		pthread_mutex_lock(&g_dom.lock);
		if (g_dom.stop) {
			pthread_mutex_unlock(&g_dom.lock);
			break;
		}
		events = g_dom.events;
		nchans = g_dom.nchans;
		memcpy(chans, g_dom.chans, nchans * sizeof(*chans));
		hold = g_dom.hold;
		aborting = g_dom.abort;
		pthread_mutex_unlock(&g_dom.lock);

		for (uint32_t i = 0; i < nchans; ++i) {
			struct tchan *t = chans[i];
			int closing;

			pthread_mutex_lock(&g_dom.lock);
			closing = t->closing;
			pthread_mutex_unlock(&g_dom.lock);

			if (!closing && !t->broken) {
				int n = upcie_server_channel_take(t->ch, reqs, TAKE_MAX);

				if (upcie_server_channel_entry_nbytes(t->ch) != sizeof(*reqs)) {
					n = -EPROTO;
				}

				if (n < 0) {
					t->broken = 1;
					upcie_server_channel_broken(t->ch);
				}
				for (int j = 0; j < n; ++j) {
					device_take(t, &reqs[j].r);
				}
				work += (n > 0) ? (uint32_t)n : 0;
			}
			if (closing && aborting) {
				device_abort(t);
			}
			if (!hold) {
				work += device_run(t);
			}
			upcie_server_channel_publish(t->ch);
			if (closing && !t->npending) {
				device_finish(t);
				work += 1;
			}
		}
		if (work) {
			continue;
		}

		{
			int idle = 1;

			for (uint32_t i = 0; i < nchans; ++i) {
				idle &= chans[i]->broken || upcie_server_channel_idle(chans[i]->ch);
			}
			if (idle) {
				static struct pollfd pfds[UPCIE_SERVER_CONNS_MAX * UPCIE_SERVER_CHANNELS_MAX + 1];
				char drain[64];
				nfds_t npfds = 0;
				uint64_t now;

				pfds[npfds++] = (struct pollfd){.fd = g_dom.pipe[0], .events = POLLIN};
				for (uint32_t i = 0; i < nchans; ++i) {
					if (!chans[i]->broken) {
						pfds[npfds++] = (struct pollfd){
							.fd = upcie_server_channel_wake_fd(chans[i]->ch),
							.events = POLLIN};
					}
				}
				pthread_mutex_lock(&g_dom.lock);
				now = g_dom.events;
				pthread_mutex_unlock(&g_dom.lock);
				// Long, so that a wake-up the protocol loses shows as a stall
				if (now == events) {
					poll(pfds, npfds, 1000);
				}
				while (read(g_dom.pipe[0], drain, sizeof(drain)) > 0) {
				}
			}
			for (uint32_t i = 0; i < nchans; ++i) {
				int n = chans[i]->broken ? 0 : upcie_server_channel_drain(chans[i]->ch);

				if (n < 0) {
					chans[i]->broken = 1;
					upcie_server_channel_broken(chans[i]->ch);
				}
				pthread_mutex_lock(&g_dom.lock);
				g_dom.counts.wakes += (n > 0) ? (uint32_t)n : 0;
				pthread_mutex_unlock(&g_dom.lock);
			}
			for (uint32_t i = 0; i < nchans; ++i) {
				upcie_server_channel_resume(chans[i]->ch);
			}
		}
	}

	return NULL;
}

static void
serve(void)
{
	static struct dmamem dmem;
	static struct dmamem_heap heap;
	struct upcie_server *srv = &g_srv;
	size_t desc_offset = 0;
	pthread_t device;

	if (upcie_server_init(srv) || pipe2(g_dom.pipe, O_NONBLOCK | O_CLOEXEC) ||
	    pthread_create(&device, NULL, device_main, NULL)) {
		_exit(2);
	}
	if (dmamem_from_memfd(&dmem, NULL, SERVER_HEAP_NBYTES, 4096) ||
	    dmamem_heap_init(&heap, &dmem, 4096) ||
	    dmamem_heap_alloc(&heap, hostmem_shared_desc_nbytes(0), &desc_offset) ||
	    hostmem_shared_desc_fill_arithmetic(dmamem_heap_at_va(&heap, desc_offset),
						SERVER_HEAP_NBYTES, dmem.base_iova)) {
		_exit(2);
	}
	srv->heap = &heap;
	srv->heap_desc_offset = desc_offset;
	srv->aspace_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
	if (srv->aspace_fd < 0) {
		_exit(2);
	}
	srv->aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv->aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv->aspaces[0].ioas_id = 7;
	srv->pin_max_nbytes = SERVER_PIN_MAX_NBYTES;

	snprintf(srv->devs[0].status.bdf, sizeof(srv->devs[0].status.bdf), "0000:00:00.0");
	srv->devs[0].status.backend = UPCIE_IPC_BACKEND_VFIO_CDEV;
	srv->devs[0].status.iommu_group = -1;
	srv->ndevs = 1;

	srv->ops = (struct upcie_server_aspace_ops){.dma_map = test_dma_map,
						    .dma_unmap = test_dma_unmap};
	srv->domain = (struct upcie_server_domain){
		.name = SERVER_DOMAIN,
		.handle = test_handle,
		.release = test_release,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.sq_entry_slots_max = 2,
		.ring_nslots_max = 8192,
		.channel_open = test_channel_open,
		.channel_close = test_channel_close,
	};
	srv->admit = test_admit;

	if (upcie_server_listen(srv, g_path)) {
		_exit(2);
	}
	while (!g_quit) {
		struct pollfd pfds[UPCIE_SERVER_POLLFDS_MAX];
		int n = upcie_server_pollfds(srv, pfds, UPCIE_SERVER_POLLFDS_MAX);

		if (poll(pfds, n, -1) < 0) {
			_exit(errno == EINTR ? 0 : 3);
		}
		for (int i = 0; i < n; ++i) {
			if (pfds[i].revents &&
			    upcie_server_step(srv, pfds[i].fd, pfds[i].revents)) {
				_exit(4);
			}
		}
	}

	pthread_mutex_lock(&g_dom.lock);
	g_dom.hold = 0;
	pthread_mutex_unlock(&g_dom.lock);
	upcie_server_term(srv);
	pthread_mutex_lock(&g_dom.lock);
	g_dom.stop = 1;
	signal_taker();
	pthread_mutex_unlock(&g_dom.lock);
	pthread_join(device, NULL);
	_exit(0);
}

/**
 * A client: a connection, attached to the device, with a channel
 */
struct client {
	struct upcie_ipc_conn conn;
	struct upcie_ipc_attach attach;
	struct upcie_ipc_channel chan;
};


/**
 * Memory of a client's, mapped into the server as a region
 */
struct buf {
	int fd;
	uint8_t *va;
	uint64_t nbytes;
	uint64_t iova; ///< The server's choice, which a mediated client needs only to unmap
	uint64_t region;
};

static int
domain_send(struct upcie_ipc_conn *conn, uint8_t what, struct counts *counts)
{
	struct dom_msg dm = {.hdr = {.op = UPCIE_IPC_OP_DOMAIN, .nbytes = sizeof(dm)},
			     .what = what};
	int err = upcie_ipc_conn_request(conn, &dm.hdr, sizeof(dm), NULL, 0, NULL, NULL);

	if (err) {
		printf("# FAILED: domain message '%c'; err(%d)\n", what, err);
	} else if (counts) {
		*counts = dm.counts;
	}

	return err;
}

static int
client_open(struct client *c, int with_chan)
{
	int heap_fd = -1, aspace_fd = -1, err;

	memset(c, 0, sizeof(*c));
	c->chan.fd = -1;
	err = upcie_ipc_conn_open(&c->conn, g_path);
	if (err) {
		printf("# FAILED: upcie_ipc_conn_open(); err(%d)\n", err);
		return err;
	}
	err = upcie_ipc_conn_attach(&c->conn, 0, &c->attach, &heap_fd, &aspace_fd);
	if (heap_fd >= 0) {
		close(heap_fd);
	}
	if (aspace_fd >= 0) {
		close(aspace_fd);
	}
	if (err) {
		printf("# FAILED: upcie_ipc_conn_attach(); err(%d)\n", err);
		return err;
	}
	if (!with_chan) {
		return 0;
	}
	err = upcie_ipc_conn_channel_create(&c->conn, 0, SERVER_SQ_NSLOTS, SERVER_CQ_NSLOTS,
					    &c->chan);
	if (err) {
		printf("# FAILED: upcie_ipc_conn_channel_create(); err(%d)\n", err);
	}

	return err;
}

static void
client_close(struct client *c)
{
	if (c->chan.mem) {
		upcie_ipc_conn_channel_destroy(&c->conn, &c->chan);
	}
	upcie_ipc_conn_close(&c->conn);
}

static int
buf_map(struct client *c, struct buf *b, uint64_t nbytes, uint32_t flags)
{
	struct upcie_ipc_dma_map map = {.flags = flags, .size = nbytes};
	int err;

	memset(b, 0, sizeof(*b));
	b->nbytes = nbytes;
	b->fd = memfd_create("upcie-test-buf", MFD_CLOEXEC);
	if ((b->fd < 0) || ftruncate(b->fd, (off_t)nbytes)) {
		return -errno;
	}
	b->va = mmap(NULL, nbytes, PROT_READ | PROT_WRITE, MAP_SHARED, b->fd, 0);
	if (b->va == MAP_FAILED) {
		err = -errno;
		close(b->fd);
		return err;
	}
	err = upcie_ipc_conn_dma_map(&c->conn, &map, b->fd);
	if (err) {
		munmap(b->va, nbytes);
		close(b->fd);
		return err;
	}
	b->iova = map.address;
	b->region = map.region;

	return 0;
}

static int
buf_unmap(struct client *c, struct buf *b)
{
	int err = upcie_ipc_conn_dma_unmap(&c->conn, b->region);

	if (!err) {
		munmap(b->va, b->nbytes);
		close(b->fd);
	}

	return err;
}

static struct req
req_make(uint64_t tag, uint32_t opcode, uint32_t pattern, uint64_t region, uint64_t offset,
	 uint64_t nbytes)
{
	return (struct req){
		.hdr = {.tag = tag, .nslots = 1},
		.opcode = opcode,
		.pattern = pattern,
		.buf = {.region = region, .offset = offset, .nbytes = nbytes},
	};
}

/**
 * Wait until cond() holds, for up to a second
 */
#define WAIT_FOR(cond)                                                                  \
	({                                                                              \
		int __ok = 0;                                                           \
		for (int __i = 0; __i < 1000; ++__i) {                                  \
			if (cond) {                                                     \
				__ok = 1;                                               \
				break;                                                  \
			}                                                               \
			usleep(1000);                                                   \
		}                                                                       \
		__ok;                                                                   \
	})

/**
 * Reap n completions into cpls, waiting up to a second for each
 */
static int
reap_n(struct client *c, struct cpl *cpls, uint32_t n)
{
	uint32_t got = 0;

	while (got < n) {
		int rc = upcie_ipc_channel_reap(&c->chan, cpls + got, n - got);

		if (rc < 0) {
			printf("# FAILED: upcie_ipc_channel_reap(); err(%d)\n", rc);
			return rc;
		}
		got += (uint32_t)rc;
		if ((got < n) && upcie_ipc_channel_wait(&c->chan, 1000)) {
			printf("# FAILED: %u of %u completions\n", got, n);
			return -ETIMEDOUT;
		}
	}

	return 0;
}

/**
 * Place one request, reap its completion, and check that it carries its tag
 */
static int
run_one(struct client *c, struct req r, struct cpl *out)
{
	int rc = upcie_ipc_channel_place(&c->chan, &r, 1);

	if (rc != 1) {
		printf("# FAILED: upcie_ipc_channel_place(); rc(%d)\n", rc);
		return -1;
	}
	if (reap_n(c, out, 1)) {
		return -1;
	}
	if (out->hdr.tag != r.hdr.tag) {
		printf("# FAILED: tag(%" PRIu64 ") of request(%" PRIu64 ")\n", out->hdr.tag,
		       r.hdr.tag);
		return -1;
	}

	return 0;
}

static long
ms_now(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);

	return ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int
counts_get(struct counts *counts)
{
	struct upcie_ipc_conn conn;
	int err = upcie_ipc_conn_open(&conn, g_path);

	if (!err) {
		err = domain_send(&conn, 0, counts);
		upcie_ipc_conn_close(&conn);
	}

	return err;
}

static int
domain_say(uint8_t what)
{
	struct upcie_ipc_conn conn;
	int err = upcie_ipc_conn_open(&conn, g_path);

	if (!err) {
		err = domain_send(&conn, what, NULL);
		upcie_ipc_conn_close(&conn);
	}

	return err;
}

static int
test_mediated_attach_gives_nothing_of_the_device(void)
{
	struct upcie_ipc_region_info ri = {
		.hdr = {.op = UPCIE_IPC_OP_DEVICE_GET_REGION_INFO, .nbytes = sizeof(ri)},
		.info = {.argsz = sizeof(ri.info), .index = VFIO_PCI_BAR0_REGION_INDEX},
	};
	struct upcie_ipc_hdr status = {.op = UPCIE_IPC_OP_STATUS, .nbytes = sizeof(status)};
	struct upcie_ipc_conn unattached;
	struct client c;
	uint64_t offset = 0;
	int err, ret = -1;

	// The server mediates the client from its admission, so STATUS fails before ATTACH too
	err = upcie_ipc_conn_open(&unattached, g_path);
	if (!err) {
		err = upcie_ipc_conn_request(&unattached, &status, sizeof(status), NULL, 0, NULL,
					     NULL);
		upcie_ipc_conn_close(&unattached);
	}
	if (err != -EPERM) {
		printf("# FAILED: status before attach; err(%d)\n", err);
		return -1;
	}
	if (client_open(&c, 0)) {
		return -1;
	}
	if ((c.attach.arrangement != UPCIE_IPC_ARRANGEMENT_MEDIATED) || c.attach.heap_nbytes ||
	    c.attach.aspace_fd || (c.attach.iova_policy != UPCIE_IPC_IOVA_POLICY_ALLOC)) {
		printf("# FAILED: arrangement(%u) heap_nbytes(%" PRIu64 ") aspace_fd(%u) "
		       "iova_policy(%u)\n",
		       c.attach.arrangement, c.attach.heap_nbytes, c.attach.aspace_fd,
		       c.attach.iova_policy);
		goto out;
	}
	err = upcie_ipc_conn_request(&c.conn, &ri.hdr, sizeof(ri), NULL, 0, NULL, NULL);
	if (err != -EPERM) {
		printf("# FAILED: region info; err(%d)\n", err);
		goto out;
	}
	err = upcie_ipc_conn_device_reset(&c.conn, 0);
	if (err != -EPERM) {
		printf("# FAILED: reset; err(%d)\n", err);
		goto out;
	}
	err = upcie_ipc_conn_heap_alloc(&c.conn, 4096, 0, &offset, NULL);
	if (err != -EOPNOTSUPP) {
		printf("# FAILED: heap alloc; err(%d)\n", err);
		goto out;
	}
	err = upcie_ipc_conn_request(&c.conn, &status, sizeof(status), NULL, 0, NULL, NULL);
	if (err != -EPERM) {
		printf("# FAILED: status; err(%d)\n", err);
		goto out;
	}
	ret = 0;
out:
	client_close(&c);
	return ret;
}

static int
test_a_delegated_client_is_told_so(void)
{
	struct client c;
	int ret = 0;

	if (domain_say(DOMAIN_ADMIT_DIRECT) || client_open(&c, 0)) {
		return -1;
	}
	if ((c.attach.arrangement != UPCIE_IPC_ARRANGEMENT_DELEGATED) || !c.attach.heap_nbytes ||
	    !c.attach.aspace_fd) {
		printf("# FAILED: arrangement(%u) heap_nbytes(%" PRIu64 ") aspace_fd(%u)\n",
		       c.attach.arrangement, c.attach.heap_nbytes, c.attach.aspace_fd);
		ret = -1;
	}
	client_close(&c);

	return ret;
}

/**
 * The domain takes a payload with CHANNEL_CREATE, answers with one, and its
 * refusal leaves no channel
 */
static int
test_a_channel_carries_the_domains_payload(void)
{
	const uint8_t sent[3] = {1, 2, 3}, refuse = CHANNEL_REFUSE;
	uint8_t got[3] = {0}, small[2];
	uint32_t got_nbytes = sizeof(got), small_nbytes = sizeof(small);
	struct upcie_ipc_channel chan;
	struct client c;
	int err, ret = -1;

	if (client_open(&c, 0)) {
		return -1;
	}
	err = upcie_ipc_conn_channel_create_with(&c.conn, 0, 0, 0, sent, sizeof(sent), got,
						 &got_nbytes, &chan);
	if (err || (got_nbytes != 3) || (got[0] != 2) || (got[1] != 3) || (got[2] != 4)) {
		printf("# FAILED: the payloads; err(%d) nbytes(%u)\n", err, got_nbytes);
		goto out;
	}
	if (upcie_ipc_conn_channel_destroy(&c.conn, &chan)) {
		goto out;
	}
	err = upcie_ipc_conn_channel_create_with(&c.conn, 0, 0, 0, &refuse, 1, NULL, NULL, &chan);
	if ((err != -EINVAL) || (chan.fd != -1)) {
		printf("# FAILED: a refused payload; err(%d)\n", err);
		goto out;
	}
	err = upcie_ipc_conn_channel_create_with(&c.conn, 0, 0, 0, sent, sizeof(sent), small,
						 &small_nbytes, &chan);
	if ((err != -EMSGSIZE) || (chan.fd != -1)) {
		printf("# FAILED: a reply payload longer than the room; err(%d)\n", err);
		goto out;
	}
	// The refused channel was destroyed before its wake socket closed
	usleep(100 * 1000);
	if (domain_send(&c.conn, DOMAIN_COUNTS, NULL)) {
		printf("# FAILED: the connection after a refused reply\n");
		goto out;
	}
	ret = 0;
out:
	client_close(&c);
	return ret;
}

/**
 * UPCIE_IPC_CHANNEL_FLAG_IN_ORDER reaches the client when the domain sets it
 * in channel_open, and only then, whatever the command's flags hold
 */
static int
test_a_channel_is_in_order_when_the_domain_says_so(void)
{
	struct upcie_ipc_channel_info raw = {
		.hdr = {.op = UPCIE_IPC_OP_CHANNEL_CREATE, .nbytes = sizeof(raw)},
		.flags = UPCIE_IPC_CHANNEL_FLAG_IN_ORDER,
	};
	int fds[UPCIE_IPC_FDS_MAX];
	struct upcie_ipc_channel chan;
	uint32_t nfds = 0;
	struct client c;
	int err, ret = -1;

	if (client_open(&c, 1)) {
		return -1;
	}
	if (c.chan.info.flags) {
		printf("# FAILED: flags(0x%x) of a channel the domain set none for\n",
		       c.chan.info.flags);
		goto out;
	}
	if (domain_say(DOMAIN_IN_ORDER)) {
		goto out;
	}
	err = upcie_ipc_conn_channel_create(&c.conn, 0, 0, 0, &chan);
	if (err) {
		printf("# FAILED: a second channel; err(%d)\n", err);
		goto out;
	}
	err = upcie_ipc_conn_channel_destroy(&c.conn, &chan);
	if (err || (chan.info.flags != UPCIE_IPC_CHANNEL_FLAG_IN_ORDER)) {
		printf("# FAILED: flags(0x%x) of a channel the domain set in order; err(%d)\n",
		       chan.info.flags, err);
		goto out;
	}
	err = upcie_ipc_conn_request(&c.conn, &raw.hdr, sizeof(raw), NULL, 0, fds, &nfds);
	if (err || raw.flags) {
		printf("# FAILED: flags(0x%x) after a command that set them; err(%d)\n", raw.flags,
		       err);
		goto out;
	}
	raw.hdr.op = UPCIE_IPC_OP_CHANNEL_DESTROY;
	raw.hdr.nbytes = sizeof(raw);
	err = upcie_ipc_conn_request(&c.conn, &raw.hdr, sizeof(raw), NULL, 0, NULL, NULL);
	if (err) {
		printf("# FAILED: destroy of the raw channel; err(%d)\n", err);
		goto out;
	}
	ret = 0;
out:
	upcie_ipc_fds_close(fds, &nfds);
	client_close(&c);
	return ret;
}

static int
test_channels_need_attach_and_powers_of_two(void)
{
	struct upcie_ipc_channel chan;
	struct client c;
	int err, ret = -1;

	memset(&c, 0, sizeof(c));
	if (upcie_ipc_conn_open(&c.conn, g_path)) {
		return -1;
	}
	err = upcie_ipc_conn_channel_create(&c.conn, 0, 0, 0, &chan);
	if (err != -EPERM) {
		printf("# FAILED: unattached; err(%d)\n", err);
		goto out;
	}
	upcie_ipc_conn_close(&c.conn);
	if (client_open(&c, 0)) {
		return -1;
	}
	err = upcie_ipc_conn_channel_create(&c.conn, 0, 3, 0, &chan);
	if (err != -EINVAL) {
		printf("# FAILED: 3 entries; err(%d)\n", err);
		goto out;
	}
	err = upcie_ipc_conn_channel_create(&c.conn, 0, 0, 0, &chan);
	if (err || (chan.info.sq_nslots != UPCIE_SERVER_RING_NSLOTS) ||
	    (chan.info.sq_slot_nbytes != sizeof(struct req)) ||
	    (chan.info.cq_slot_nbytes != sizeof(struct cpl))) {
		printf("# FAILED: default; err(%d) sq_nslots(%u)\n", err, chan.info.sq_nslots);
		goto out;
	}
	err = upcie_ipc_conn_channel_destroy(&c.conn, &chan);
	if (err) {
		printf("# FAILED: destroy; err(%d)\n", err);
		goto out;
	}
	// The domain raised the most slots of a ring to 8192
	err = upcie_ipc_conn_channel_create(&c.conn, 0, 16384, 8192, &chan);
	if (err || (chan.info.sq_nslots != 8192) || (chan.info.cq_nslots != 8192) ||
	    upcie_ipc_conn_channel_destroy(&c.conn, &chan)) {
		printf("# FAILED: rings of the domain's most; err(%d) sq_nslots(%u)\n", err,
		       chan.info.sq_nslots);
		goto out;
	}
	ret = 0;
out:
	upcie_ipc_conn_close(&c.conn);
	return ret;
}

/**
 * Fill the status as asker reads it; return whether conns[1]'s entry and its
 * mapping are withheld, or -1 when they are missing
 */
static int
status_hidden(struct upcie_server *srv, const struct upcie_server_conn *asker)
{
	static uint64_t buf[UPCIE_IPC_MSG_NBYTES_MAX / 8];
	struct upcie_ipc_hdr *msg = (void *)buf;
	struct upcie_ipc_status *status = (void *)((uint8_t *)buf + sizeof(*msg));
	struct upcie_ipc_status_client *client = NULL;
	struct upcie_ipc_status_map *map = NULL;
	int n = upcie_server_status_fill(srv, asker, msg, sizeof(buf));

	for (uint16_t i = 0; (n > 0) && (i < status->nclients); ++i) {
		struct upcie_ipc_status_client *c =
			upcie_ipc_status_entry(status, UPCIE_IPC_STATUS_PART_CLIENT, i);

		client = (c->id == srv->conns[1].id) ? c : client;
	}
	for (uint16_t i = 0; (n > 0) && (i < status->nmaps); ++i) {
		struct upcie_ipc_status_map *m =
			upcie_ipc_status_entry(status, UPCIE_IPC_STATUS_PART_MAP, i);

		map = (m->client == srv->conns[1].id) ? m : map;
	}
	if (!client || !map) {
		return -1;
	}
	if ((client->flags & UPCIE_IPC_CLIENT_FLAG_REDACTED) && !client->pid &&
	    (client->uid == UPCIE_IPC_STATUS_UID_REDACTED) && !client->comm[0] && !map->iova) {
		return 1;
	}
	if (!(client->flags & UPCIE_IPC_CLIENT_FLAG_REDACTED) && (client->pid == 77) &&
	    (client->uid == 4243) && !strcmp(client->comm, "other") && (map->iova == 0x100000)) {
		return 0;
	}
	return -1;
}

/**
 * The status withholds a client's identity and addresses from an asker of
 * another user, but not from root, nor from an observer the server admitted,
 * nor from the client itself
 */
static int
test_the_status_hides_other_users(void)
{
	static struct upcie_server srv;
	struct upcie_server_conn *asker, *other;
	int sv[2], sv2[2], ret = -1;

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0]) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) ||
	    upcie_server_adopt(&srv, sv2[0])) {
		return -1;
	}
	asker = &srv.conns[0];
	other = &srv.conns[1];
	asker->cred.uid = 4242;
	other->cred.uid = 4243;
	other->cred.pid = 77;
	snprintf(other->comm, sizeof(other->comm), "other");
	if (!upcie_server_map_add(other, UPCIE_IPC_MAP_KIND_HOST_FD, 0x100000, 4096)) {
		goto out;
	}
	if (status_hidden(&srv, asker) != 1) {
		printf("# FAILED: another user's client was shown\n");
		goto out;
	}
	if (status_hidden(&srv, other) != 0) {
		printf("# FAILED: the client's own entry was hidden\n");
		goto out;
	}
	asker->sees_all = 1;
	if (status_hidden(&srv, asker) != 0) {
		printf("# FAILED: hidden from an admitted observer\n");
		goto out;
	}
	asker->sees_all = 0;
	asker->cred.uid = 0;
	if (status_hidden(&srv, asker) != 0) {
		printf("# FAILED: hidden from root\n");
		goto out;
	}
	ret = 0;
out:
	close(sv[1]);
	close(sv2[1]);
	upcie_server_term(&srv);
	return ret;
}

/**
 * A client has as many channels as a GPU device server has queues per client, 32, and the next
 * one is refused
 */
static int
test_a_client_has_32_channels(void)
{
	static struct upcie_ipc_channel chans[UPCIE_SERVER_CHANNELS_MAX + 1];
	struct client c;
	int err, n = 0, ret = -1;

	if (UPCIE_SERVER_CHANNELS_MAX < 32) {
		printf("# FAILED: UPCIE_SERVER_CHANNELS_MAX(%d)\n", UPCIE_SERVER_CHANNELS_MAX);
		return -1;
	}
	if (client_open(&c, 0)) {
		return -1;
	}
	for (; n < UPCIE_SERVER_CHANNELS_MAX; ++n) {
		err = upcie_ipc_conn_channel_create(&c.conn, 0, 0, 0, &chans[n]);
		if (err) {
			printf("# FAILED: channel %d; err(%d)\n", n, err);
			goto out;
		}
	}
	err = upcie_ipc_conn_channel_create(&c.conn, 0, 0, 0, &chans[n]);
	if (err != -ENOSPC) {
		printf("# FAILED: one channel too many; err(%d)\n", err);
		n += !err;
		goto out;
	}
	ret = 0;
out:
	while (n-- > 0) {
		if (upcie_ipc_conn_channel_destroy(&c.conn, &chans[n])) {
			ret = -1;
		}
	}
	upcie_ipc_conn_close(&c.conn);
	return ret;
}

/**
 * Channels stop at a reserve below the server's descriptor limit, which leaves
 * the server room to accept another client and take its memory
 */
static int
test_channels_leave_descriptors_for_others(void)
{
	static struct upcie_ipc_channel chans[UPCIE_SERVER_CHANNELS_MAX];
	struct client c, other;
	struct buf b;
	int err = 0, n = 0, ret = -1;

	if (client_open(&c, 0) || domain_send(&c.conn, DOMAIN_FDS_LOW, NULL)) {
		return -1;
	}
	for (; n < UPCIE_SERVER_CHANNELS_MAX; ++n) {
		err = upcie_ipc_conn_channel_create(&c.conn, 0, 0, 0, &chans[n]);
		if (err) {
			break;
		}
	}
	if ((err != -EMFILE) || !n) {
		printf("# FAILED: %d channels under a low limit; err(%d)\n", n, err);
		goto out;
	}
	// Room for a socket of every connection, and a client's message besides
	if (domain_send(&c.conn, DOMAIN_FDS_PROBE, NULL)) {
		printf("# FAILED: the channels took the room for connections\n");
		goto out;
	}
	if (client_open(&other, 0) ||
	    buf_map(&other, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) || buf_unmap(&other, &b)) {
		printf("# FAILED: another client at the limit\n");
		goto out;
	}
	upcie_ipc_conn_close(&other.conn);
	ret = 0;
out:
	while (n-- > 0) {
		upcie_ipc_conn_channel_destroy(&c.conn, &chans[n]);
	}
	domain_send(&c.conn, DOMAIN_FDS_HIGH, NULL);
	upcie_ipc_conn_close(&c.conn);
	return ret;
}

static int
test_channel_memory_is_sealed(void)
{
	struct client c;
	int ret = 0;

	if (client_open(&c, 1)) {
		return -1;
	}
	if (!ftruncate(c.chan.fd, 0) || (errno != EPERM) ||
	    !ftruncate(c.chan.fd, (off_t)c.chan.mem_nbytes * 4) || (errno != EPERM)) {
		printf("# FAILED: the client could resize the channel's memory\n");
		ret = -1;
	}
	client_close(&c);

	return ret;
}

static int
test_requests_complete_with_their_tags(void)
{
	const uint32_t n = 6;
	struct req reqs[6];
	struct cpl cpls[6];
	struct client c;
	struct buf b;
	int ret = -1;

	if (client_open(&c, 1) ||
	    buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_READ | UPCIE_IPC_DMA_MAP_FLAG_WRITE)) {
		return -1;
	}
	for (uint32_t i = 0; i < n; ++i) {
		reqs[i] = req_make(100 + i, OP_FILL, 0x10 + i, b.region, i * 4096ULL, 4096);
	}
	if ((upcie_ipc_channel_place(&c.chan, reqs, n) != (int)n) || reap_n(&c, cpls, n)) {
		goto out;
	}
	for (uint32_t i = 0; i < n; ++i) {
		uint32_t j = (uint32_t)(cpls[i].hdr.tag - 100);

		if ((j >= n) || cpls[i].hdr.error || (b.va[j * 4096] != 0x10 + j) ||
		    (b.va[j * 4096 + 4095] != 0x10 + j)) {
			printf("# FAILED: completion %u: tag(%" PRIu64 ") error(%u)\n", i,
			       cpls[i].hdr.tag, cpls[i].hdr.error);
			goto out;
		}
	}
	if (run_one(&c, req_make(7, OP_SUM, 0, b.region, 4096, 4096), cpls) ||
	    cpls[0].hdr.error || (cpls[0].hdr.status != 0x11 * 4096)) {
		printf("# FAILED: sum; error(%u) status(%u)\n", cpls[0].hdr.error,
		       cpls[0].hdr.status);
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	client_close(&c);
	return ret;
}

static int
test_a_stale_handle_reaches_no_device(void)
{
	struct counts before, after;
	struct client c;
	struct buf a, b;
	struct cpl cpl;
	uint64_t stale;
	int ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &a, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE)) {
		return -1;
	}
	stale = a.region;
	if (buf_unmap(&c, &a) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE)) {
		goto out;
	}
	if (b.region == stale) {
		printf("# FAILED: the handle was given again\n");
		goto out;
	}
	if (counts_get(&before) || run_one(&c, req_make(1, OP_FILL, 1, stale, 0, 4096), &cpl) ||
	    counts_get(&after)) {
		goto out;
	}
	if ((cpl.hdr.error != ESTALE) || (after.device_ops != before.device_ops)) {
		printf("# FAILED: error(%u) device_ops(%u -> %u)\n", cpl.hdr.error,
		       before.device_ops, after.device_ops);
		goto out;
	}
	if (run_one(&c, req_make(2, OP_FILL, 1, 0, 0, 4096), &cpl) || (cpl.hdr.error != ESTALE) ||
	    run_one(&c, req_make(3, OP_FILL, 1, (b.region & ~0xFFFFFFFFULL) | 999, 0, 4096),
		    &cpl) ||
	    (cpl.hdr.error != ESTALE)) {
		printf("# FAILED: a made-up handle; error(%u)\n", cpl.hdr.error);
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	client_close(&c);
	return ret;
}

static int
test_ranges_outside_the_region_are_refused(void)
{
	const struct {
		uint64_t offset;
		uint64_t nbytes;
	} ranges[] = {
		{BUF_NBYTES, 1},
		{BUF_NBYTES - 1, 2},
		{0, BUF_NBYTES + 1},
		{0, 0},
		{UINT64_MAX - 10, 4096},
		{4096, UINT64_MAX},
	};
	struct counts before, after;
	struct client c;
	struct buf b;
	struct cpl cpl;
	int ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) ||
	    counts_get(&before)) {
		return -1;
	}
	for (size_t i = 0; i < sizeof(ranges) / sizeof(*ranges); ++i) {
		if (run_one(&c, req_make(i, OP_FILL, 1, b.region, ranges[i].offset, ranges[i].nbytes),
			    &cpl) ||
		    (cpl.hdr.error != EFAULT)) {
			printf("# FAILED: range %zu; error(%u)\n", i, cpl.hdr.error);
			goto out;
		}
	}
	if (counts_get(&after) || (after.device_ops != before.device_ops)) {
		printf("# FAILED: refused ranges reached the device\n");
		goto out;
	}
	if (run_one(&c, req_make(9, OP_FILL, 1, b.region, BUF_NBYTES - 4096, 4096), &cpl) ||
	    cpl.hdr.error) {
		printf("# FAILED: the last page; error(%u)\n", cpl.hdr.error);
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	client_close(&c);
	return ret;
}

static int
test_access_follows_the_mapping(void)
{
	struct client c;
	struct buf b;
	struct cpl cpl;
	int ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_READ)) {
		return -1;
	}
	if (run_one(&c, req_make(1, OP_FILL, 1, b.region, 0, 4096), &cpl) ||
	    (cpl.hdr.error != EACCES) || b.va[0]) {
		printf("# FAILED: write to a read-only region; error(%u)\n", cpl.hdr.error);
		goto out;
	}
	if (run_one(&c, req_make(2, OP_SUM, 0, b.region, 0, 4096), &cpl) || cpl.hdr.error) {
		printf("# FAILED: read; error(%u)\n", cpl.hdr.error);
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	client_close(&c);
	return ret;
}

static int
test_operations_follow_the_domain(void)
{
	struct client c;
	struct buf b;
	struct cpl cpl;
	int ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE)) {
		return -1;
	}
	memset(b.va, 0x5a, 4096);
	if (run_one(&c, req_make(1, OP_ERASE, 0, b.region, 0, 4096), &cpl) ||
	    (cpl.hdr.error != EPERM) || (b.va[0] != 0x5a)) {
		printf("# FAILED: erase by a mediated client; error(%u)\n", cpl.hdr.error);
		goto out;
	}
	if (run_one(&c, req_make(2, 99, 0, b.region, 0, 4096), &cpl) || (cpl.hdr.error != EINVAL)) {
		printf("# FAILED: an unknown opcode; error(%u)\n", cpl.hdr.error);
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	client_close(&c);
	return ret;
}

static int
test_a_held_region_is_not_unmapped(void)
{
	struct req r;
	struct client c;
	struct buf b;
	struct cpl cpl;
	int err, ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) ||
	    domain_say(DOMAIN_HOLD)) {
		return -1;
	}
	r = req_make(1, OP_FILL, 3, b.region, 0, 4096);
	if (upcie_ipc_channel_place(&c.chan, &r, 1) != 1 ||
	    !WAIT_FOR(__atomic_load_n(&c.chan.sq->cons.head, __ATOMIC_ACQUIRE) == 1)) {
		printf("# FAILED: the server did not take the request\n");
		goto out;
	}
	err = upcie_ipc_conn_dma_unmap(&c.conn, b.region);
	if (err != -EBUSY) {
		printf("# FAILED: unmap of a held region; err(%d)\n", err);
		goto out;
	}
	if (domain_say(DOMAIN_UNHOLD) || reap_n(&c, &cpl, 1) || cpl.hdr.error || (b.va[0] != 3)) {
		printf("# FAILED: after the hold; error(%u)\n", cpl.hdr.error);
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	domain_say(DOMAIN_UNHOLD);
	client_close(&c);
	return ret;
}

static int
test_credits_bound_what_is_taken(void)
{
	const uint32_t n = SERVER_CREDITS + 4;
	struct req reqs[SERVER_CREDITS + 4];
	struct cpl cpls[SERVER_CREDITS + 4];
	struct client c;
	struct buf b;
	int ret = -1;
	long t0;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) ||
	    domain_say(DOMAIN_HOLD)) {
		return -1;
	}
	for (uint32_t i = 0; i < n; ++i) {
		reqs[i] = req_make(i, OP_FILL, 1, b.region, 0, 512);
	}
	if (upcie_ipc_channel_place(&c.chan, reqs, n) != (int)n ||
	    !WAIT_FOR(__atomic_load_n(&c.chan.sq->cons.head, __ATOMIC_ACQUIRE) ==
		      SERVER_CREDITS)) {
		printf("# FAILED: the server did not take its credits' worth\n");
		goto out;
	}
	usleep(50 * 1000);
	if (__atomic_load_n(&c.chan.sq->cons.head, __ATOMIC_ACQUIRE) != SERVER_CREDITS) {
		printf("# FAILED: the server took beyond its credits while the device held them\n");
		goto out;
	}
	if (domain_say(DOMAIN_UNHOLD) ||
	    !WAIT_FOR(__atomic_load_n(&c.chan.cq->prod.tail, __ATOMIC_ACQUIRE) ==
		      SERVER_CREDITS)) {
		printf("# FAILED: the device did not complete what it held\n");
		goto out;
	}
	usleep(50 * 1000);
	if (__atomic_load_n(&c.chan.sq->cons.head, __ATOMIC_ACQUIRE) != SERVER_CREDITS) {
		printf("# FAILED: the server took beyond its credits while completions waited\n");
		goto out;
	}
	// The server waits for credits now, and the reap must wake it
	if (reap_n(&c, cpls, SERVER_CREDITS)) {
		goto out;
	}
	t0 = ms_now();
	if (!WAIT_FOR(__atomic_load_n(&c.chan.cq->prod.tail, __ATOMIC_ACQUIRE) == n) ||
	    (ms_now() - t0 > 300)) {
		printf("# FAILED: the reap did not wake the server; %ld ms\n", ms_now() - t0);
		goto out;
	}
	if (reap_n(&c, cpls, n - SERVER_CREDITS)) {
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	domain_say(DOMAIN_UNHOLD);
	client_close(&c);
	return ret;
}

static int
test_a_broken_ring_ends_the_connection(void)
{
	struct client bad, good;
	struct buf b;
	struct cpl cpl;
	char byte;
	int ret = -1;

	if (client_open(&bad, 1)) {
		return -1;
	}
	__atomic_store_n(&bad.chan.sq->prod.tail, SERVER_SQ_NSLOTS + 1, __ATOMIC_RELEASE);
	upcie_ipc_channel_wake_server(&bad.chan, &bad.chan.sq->cons.flags);
	if (!WAIT_FOR(recv(bad.conn.sock, &byte, 1, MSG_DONTWAIT | MSG_PEEK) == 0)) {
		printf("# FAILED: the server kept the connection\n");
		goto out;
	}
	if (client_open(&good, 1) ||
	    buf_map(&good, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) ||
	    run_one(&good, req_make(1, OP_FILL, 1, b.region, 0, 4096), &cpl) || cpl.hdr.error) {
		printf("# FAILED: another client after it\n");
		goto out;
	}
	buf_unmap(&good, &b);
	client_close(&good);
	ret = 0;
out:
	upcie_ipc_channel_unmap(&bad.chan);
	upcie_ipc_conn_close(&bad.conn);
	return ret;
}

/**
 * A request takes consecutive slots, also across the end of the ring, and one
 * credit; a client that names more slots than the channel allows, or none,
 * has its connection ended
 */
static int
test_a_request_takes_several_slots(void)
{
	struct req_long lr = {0};
	struct client c;
	struct buf b;
	struct cpl cpl;
	char byte;
	int ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE)) {
		return -1;
	}
	if (c.chan.info.sq_entry_slots_max != 2) {
		printf("# FAILED: sq_entry_slots_max(%u)\n", c.chan.info.sq_entry_slots_max);
		goto out;
	}
	// One slot short of the end, so that the long request wraps
	for (uint32_t i = 0; i < SERVER_SQ_NSLOTS - 1; ++i) {
		if (run_one(&c, req_make(i, OP_FILL, 1, b.region, 0, 512), &cpl) || cpl.hdr.error) {
			goto out;
		}
	}
	lr.r = req_make(1000, OP_FILL, 1, b.region, 4096, 4096);
	lr.r.hdr.nslots = 2;
	lr.pattern = 0x5a;
	if ((upcie_ipc_channel_place(&c.chan, &lr, 1) != 1) || reap_n(&c, &cpl, 1) ||
	    (cpl.hdr.tag != 1000) || cpl.hdr.error || (b.va[4096] != 0x5a) ||
	    (b.va[8191] != 0x5a)) {
		printf("# FAILED: a request across the ring's end; error(%u) byte(0x%x)\n",
		       cpl.hdr.error, b.va[4096]);
		goto out;
	}
	lr.r.hdr.nslots = 3;
	if (upcie_ipc_channel_place(&c.chan, &lr, 1) != -EINVAL) {
		printf("# FAILED: the client placed a request of 3 slots\n");
		goto out;
	}
	if (buf_unmap(&c, &b)) {
		goto out;
	}

	// Written past the client's checks, all three slots, the server ends the connection
	memcpy(c.chan.sq_slots + (size_t)(c.chan.sq_tail & (SERVER_SQ_NSLOTS - 1)) * sizeof(struct req),
	       &lr.r, sizeof(lr.r));
	c.chan.sq_tail += 3;
	__atomic_store_n(&c.chan.sq->prod.tail, c.chan.sq_tail, __ATOMIC_SEQ_CST);
	upcie_ipc_channel_wake_server(&c.chan, &c.chan.sq->cons.flags);
	if (!WAIT_FOR(recv(c.conn.sock, &byte, 1, MSG_DONTWAIT | MSG_PEEK) == 0)) {
		printf("# FAILED: the server took a request of 3 slots\n");
		goto out;
	}
	ret = 0;
out:
	upcie_ipc_channel_unmap(&c.chan);
	upcie_ipc_conn_close(&c.conn);
	return ret;
}

static int
test_a_client_that_does_not_reap_stalls_only_itself(void)
{
	struct req reqs[SERVER_CREDITS * 2];
	struct client idle, busy;
	struct buf bi, bb;
	struct cpl cpl;
	int ret = -1;

	if (client_open(&idle, 1) || client_open(&busy, 1) ||
	    buf_map(&idle, &bi, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) ||
	    buf_map(&busy, &bb, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE)) {
		return -1;
	}
	for (uint32_t i = 0; i < SERVER_CREDITS * 2; ++i) {
		reqs[i] = req_make(i, OP_FILL, 1, bi.region, 0, 512);
	}
	if (upcie_ipc_channel_place(&idle.chan, reqs, SERVER_CREDITS * 2) != SERVER_CREDITS * 2) {
		goto out;
	}
	for (uint64_t i = 0; i < 64; ++i) {
		if (run_one(&busy, req_make(i, OP_FILL, 2, bb.region, 0, 4096), &cpl) ||
		    cpl.hdr.error) {
			printf("# FAILED: request %" PRIu64 " of the busy client\n", i);
			goto out;
		}
	}
	if (__atomic_load_n(&idle.chan.sq->cons.head, __ATOMIC_ACQUIRE) != SERVER_CREDITS) {
		printf("# FAILED: the idle client's channel; head(%" PRIu64 ")\n",
		       idle.chan.sq->cons.head);
		goto out;
	}
	ret = 0;
out:
	client_close(&idle);
	client_close(&busy);
	return ret;
}

struct unhold_later {
	pthread_t thread;
	int delay_ms;
};

static void *
unhold_main(void *arg)
{
	struct unhold_later *u = arg;

	usleep((useconds_t)u->delay_ms * 1000);
	domain_say(DOMAIN_UNHOLD);

	return NULL;
}

static int
test_wakes_go_both_ways(void)
{
	struct unhold_later u = {.delay_ms = 100};
	struct counts before, after;
	struct client c;
	struct buf b;
	struct cpl cpl;
	struct req r;
	int ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) ||
	    counts_get(&before)) {
		return -1;
	}
	// The device waits once it finds nothing to take, and the client wakes it
	usleep(100 * 1000);
	if (run_one(&c, req_make(1, OP_FILL, 1, b.region, 0, 4096), &cpl) || counts_get(&after) ||
	    (after.wakes == before.wakes)) {
		printf("# FAILED: wakes(%u -> %u)\n", before.wakes, after.wakes);
		goto out;
	}

	// The client waits, and the server wakes it
	if (domain_say(DOMAIN_HOLD)) {
		goto out;
	}
	r = req_make(2, OP_FILL, 1, b.region, 0, 4096);
	if ((upcie_ipc_channel_place(&c.chan, &r, 1) != 1) ||
	    pthread_create(&u.thread, NULL, unhold_main, &u)) {
		goto out;
	}
	if (upcie_ipc_channel_wait(&c.chan, 2000)) {
		printf("# FAILED: the client was not woken\n");
		pthread_join(u.thread, NULL);
		goto out;
	}
	pthread_join(u.thread, NULL);
	if (reap_n(&c, &cpl, 1) || cpl.hdr.error) {
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	domain_say(DOMAIN_UNHOLD);
	client_close(&c);
	return ret;
}

static int
test_destroy_waits_for_the_device(void)
{
	struct unhold_later u = {.delay_ms = 100};
	struct counts before, after;
	struct timespec t0, t1;
	struct client c;
	struct buf b;
	struct req r;
	int err, ret = -1;
	long ms;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) ||
	    counts_get(&before) || domain_say(DOMAIN_HOLD)) {
		return -1;
	}
	r = req_make(1, OP_FILL, 9, b.region, 0, 4096);
	if ((upcie_ipc_channel_place(&c.chan, &r, 1) != 1) ||
	    !WAIT_FOR(__atomic_load_n(&c.chan.sq->cons.head, __ATOMIC_ACQUIRE) == 1) ||
	    pthread_create(&u.thread, NULL, unhold_main, &u)) {
		goto out;
	}
	clock_gettime(CLOCK_MONOTONIC, &t0);
	err = upcie_ipc_conn_channel_destroy(&c.conn, &c.chan);
	clock_gettime(CLOCK_MONOTONIC, &t1);
	pthread_join(u.thread, NULL);
	ms = (t1.tv_sec - t0.tv_sec) * 1000 + (t1.tv_nsec - t0.tv_nsec) / 1000000;
	if (err || (ms < 50) || counts_get(&after) ||
	    (after.device_ops != before.device_ops + 1) || (b.va[0] != 9)) {
		printf("# FAILED: err(%d) ms(%ld) device_ops(%u -> %u)\n", err, ms,
		       before.device_ops, after.device_ops);
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	domain_say(DOMAIN_UNHOLD);
	client_close(&c);
	return ret;
}

/**
 * A domain that aborts answers CHANNEL_DESTROY while the device holds the
 * channel's requests: each request gets one completion, with ECANCELED, the
 * device carried none of them out, and their region is no longer held
 */
static int
test_destroy_aborts_what_the_device_holds(void)
{
	const struct timeval tv = {.tv_sec = 2};
	struct counts before, after;
	struct cpl cpls[4] = {0};
	struct req reqs[3];
	uint32_t seen = 0;
	struct client c;
	struct buf b;
	int err, n, ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) ||
	    counts_get(&before) || domain_say(DOMAIN_HOLD)) {
		return -1;
	}
	for (uint32_t i = 0; i < 3; ++i) {
		reqs[i] = req_make(i + 1, OP_FILL, 9, b.region, i * 4096, 4096);
	}
	if ((upcie_ipc_channel_place(&c.chan, reqs, 3) != 3) ||
	    !WAIT_FOR(__atomic_load_n(&c.chan.sq->cons.head, __ATOMIC_ACQUIRE) == 3)) {
		printf("# FAILED: the server did not take the requests\n");
		goto out;
	}
	err = upcie_ipc_conn_dma_unmap(&c.conn, b.region);
	if (err != -EBUSY) {
		printf("# FAILED: unmap of a held region; err(%d)\n", err);
		goto out;
	}
	// A destroy that waits for the device fails here rather than hanging the test
	if (setsockopt(c.conn.sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) ||
	    domain_say(DOMAIN_ABORT)) {
		goto out;
	}
	err = upcie_ipc_conn_channel_destroy_mapped(&c.conn, &c.chan);
	if (err) {
		printf("# FAILED: destroy while the device holds requests; err(%d)\n", err);
		goto out;
	}
	n = upcie_ipc_channel_reap(&c.chan, cpls, 4);
	for (int i = 0; i < n; ++i) {
		if ((cpls[i].hdr.error != ECANCELED) || !cpls[i].hdr.tag || (cpls[i].hdr.tag > 3)) {
			printf("# FAILED: tag(%" PRIu64 ") error(%u)\n", cpls[i].hdr.tag,
			       cpls[i].hdr.error);
			goto out;
		}
		seen |= 1U << cpls[i].hdr.tag;
	}
	if ((n != 3) || (seen != 0xe)) {
		printf("# FAILED: %d completions of 3 requests, tags(0x%x)\n", n, seen);
		goto out;
	}
	if (counts_get(&after) || (after.device_ops != before.device_ops) || b.va[0] ||
	    b.va[4096] || b.va[8192]) {
		printf("# FAILED: the device carried out an aborted request\n");
		goto out;
	}
	// The device is still held, so only the abort let go of the region
	ret = buf_unmap(&c, &b);
out:
	domain_say(DOMAIN_NO_ABORT);
	domain_say(DOMAIN_UNHOLD);
	upcie_ipc_channel_unmap(&c.chan);
	client_close(&c);
	return ret;
}

static int
test_a_departed_client_is_unmapped_after_the_device(void)
{
	struct counts before, after;
	struct client c;
	struct buf b;
	struct req r;

	if (counts_get(&before) || client_open(&c, 1) ||
	    buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE) || domain_say(DOMAIN_HOLD)) {
		return -1;
	}
	r = req_make(1, OP_FILL, 1, b.region, 0, 4096);
	if ((upcie_ipc_channel_place(&c.chan, &r, 1) != 1) ||
	    !WAIT_FOR(__atomic_load_n(&c.chan.sq->cons.head, __ATOMIC_ACQUIRE) == 1)) {
		domain_say(DOMAIN_UNHOLD);
		return -1;
	}
	munmap(c.chan.mem, c.chan.mem_nbytes);
	close(c.chan.fd);
	upcie_ipc_conn_close(&c.conn);
	usleep(50 * 1000);
	if (counts_get(&after) || (after.unmaps != before.unmaps)) {
		printf("# FAILED: unmapped while the device held it\n");
		domain_say(DOMAIN_UNHOLD);
		return -1;
	}
	if (domain_say(DOMAIN_UNHOLD) ||
	    !WAIT_FOR(!counts_get(&after) && (after.unmaps == before.unmaps + 1))) {
		printf("# FAILED: the client's region was not unmapped\n");
		return -1;
	}
	if (after.unmap_while_held) {
		printf("# FAILED: unmap_while_held(%u)\n", after.unmap_while_held);
		return -1;
	}
	munmap(b.va, b.nbytes);
	close(b.fd);

	return 0;
}

static int
test_pinning_is_limited(void)
{
	struct client c;
	struct buf a, b, x;
	int err, ret = -1;

	if (client_open(&c, 0) || buf_map(&c, &a, SERVER_PIN_MAX_NBYTES / 2, 3) ||
	    buf_map(&c, &b, SERVER_PIN_MAX_NBYTES / 2, 3)) {
		return -1;
	}
	err = buf_map(&c, &x, 4096, 3);
	if (err != -EDQUOT) {
		printf("# FAILED: past the limit; err(%d)\n", err);
		goto out;
	}
	ret = (buf_unmap(&c, &a) || buf_map(&c, &x, 4096, 3) || buf_unmap(&c, &x)) ? -1 : 0;
out:
	client_close(&c);
	return ret;
}

/**
 * A client that closes its end of a channel's wake socket, which the server
 * cannot tell from an empty wake-up, has its connection ended
 */
static int
test_a_closed_wake_socket_ends_the_connection(void)
{
	struct client c;
	char byte;
	int ret = -1;

	if (client_open(&c, 1)) {
		return -1;
	}
	close(c.chan.wake_fd);
	c.chan.wake_fd = -1;
	if (WAIT_FOR(recv(c.conn.sock, &byte, 1, MSG_DONTWAIT | MSG_PEEK) == 0)) {
		ret = 0;
	} else {
		printf("# FAILED: the server kept the connection\n");
	}
	upcie_ipc_channel_unmap(&c.chan);
	upcie_ipc_conn_close(&c.conn);

	return ret;
}

static int
test_mapping_needs_the_clients_access(void)
{
	char path[64];
	struct upcie_ipc_dma_map map;
	struct counts before, after;
	struct client c;
	int fd, ro = -1, wo = -1, err, ret = -1;

	fd = memfd_create("upcie-test-access", MFD_CLOEXEC | MFD_ALLOW_SEALING);
	if ((fd < 0) || ftruncate(fd, BUF_NBYTES) || client_open(&c, 0)) {
		return -1;
	}
	snprintf(path, sizeof(path), "/proc/self/fd/%d", fd);
	ro = open(path, O_RDONLY | O_CLOEXEC);
	wo = open(path, O_WRONLY | O_CLOEXEC);
	if ((ro < 0) || (wo < 0) || counts_get(&before)) {
		goto out;
	}
	map = (struct upcie_ipc_dma_map){.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE, .size = BUF_NBYTES};
	err = upcie_ipc_conn_dma_map(&c.conn, &map, ro);
	if (err != -EACCES) {
		printf("# FAILED: write through a read-only descriptor; err(%d)\n", err);
		goto out;
	}
	map = (struct upcie_ipc_dma_map){.flags = UPCIE_IPC_DMA_MAP_FLAG_READ, .size = BUF_NBYTES};
	err = upcie_ipc_conn_dma_map(&c.conn, &map, wo);
	if (err != -EACCES) {
		printf("# FAILED: read through a write-only descriptor; err(%d)\n", err);
		goto out;
	}
	if (fcntl(fd, F_ADD_SEALS, F_SEAL_WRITE)) {
		printf("# FAILED: F_SEAL_WRITE; errno(%d)\n", errno);
		goto out;
	}
	map = (struct upcie_ipc_dma_map){.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE, .size = BUF_NBYTES};
	err = upcie_ipc_conn_dma_map(&c.conn, &map, fd);
	if (err != -EACCES) {
		printf("# FAILED: write to a write-sealed memfd; err(%d)\n", err);
		goto out;
	}
	map = (struct upcie_ipc_dma_map){
		.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE | UPCIE_IPC_DMA_MAP_FLAG_DMABUF,
		.size = BUF_NBYTES};
	err = upcie_ipc_conn_dma_map(&c.conn, &map, ro);
	if (err != -EACCES) {
		printf("# FAILED: a read-only memfd said to be a dma-buf; err(%d)\n", err);
		goto out;
	}
	{
		int p[2];

		if (pipe(p)) {
			goto out;
		}
		map = (struct upcie_ipc_dma_map){.flags = UPCIE_IPC_DMA_MAP_FLAG_READ,
						 .size = BUF_NBYTES};
		err = upcie_ipc_conn_dma_map(&c.conn, &map, p[0]);
		close(p[0]);
		close(p[1]);
		if (err != -EACCES) {
			printf("# FAILED: a pipe as memory; err(%d)\n", err);
			goto out;
		}
	}
	if (counts_get(&after) || (after.dma_maps != before.dma_maps)) {
		printf("# FAILED: refused mappings reached the mapper\n");
		goto out;
	}
	map = (struct upcie_ipc_dma_map){.flags = UPCIE_IPC_DMA_MAP_FLAG_READ, .size = BUF_NBYTES};
	err = upcie_ipc_conn_dma_map(&c.conn, &map, ro);
	if (err || upcie_ipc_conn_dma_unmap(&c.conn, map.region)) {
		printf("# FAILED: read through a read-only descriptor; err(%d)\n", err);
		goto out;
	}
	ret = 0;
out:
	client_close(&c);
	close(fd);
	if (ro >= 0) {
		close(ro);
	}
	if (wo >= 0) {
		close(wo);
	}
	return ret;
}

static int
test_a_full_map_table_holds_back_only_its_client(void)
{
	const uint64_t page = 4096;
	struct counts before, after;
	struct client full, other;
	struct upcie_ipc_dma_map map;
	struct buf b;
	int fd, err, ret = -1;

	fd = memfd_create("upcie-test-regions", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, (off_t)((UPCIE_SERVER_MAPS_MAX + 1) * page)) ||
	    client_open(&full, 0)) {
		return -1;
	}
	for (uint64_t i = 0; i < UPCIE_SERVER_MAPS_MAX; ++i) {
		map = (struct upcie_ipc_dma_map){
			.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE, .offset = i * page, .size = page};
		err = upcie_ipc_conn_dma_map(&full.conn, &map, fd);
		if (err || !map.region) {
			printf("# FAILED: mapping %" PRIu64 "; err(%d)\n", i, err);
			goto out;
		}
	}
	map = (struct upcie_ipc_dma_map){.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE,
					 .offset = UPCIE_SERVER_MAPS_MAX * page,
					 .size = page};
	if (counts_get(&before)) {
		goto out;
	}
	err = upcie_ipc_conn_dma_map(&full.conn, &map, fd);
	if ((err != -ENOSPC) || counts_get(&after) || (after.dma_maps != before.dma_maps)) {
		printf("# FAILED: past the map table; err(%d) dma_maps(%u -> %u)\n", err,
		       before.dma_maps, after.dma_maps);
		goto out;
	}
	if (client_open(&other, 0)) {
		goto out;
	}
	err = buf_map(&other, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE);
	if (err || buf_unmap(&other, &b)) {
		printf("# FAILED: another client's mapping; err(%d)\n", err);
		client_close(&other);
		goto out;
	}
	client_close(&other);
	ret = 0;
out:
	client_close(&full);
	close(fd);
	return ret;
}

static uint32_t g_failed_unmaps;

static int
failing_dma_unmap(void *UPCIE_UNUSED(arg), const struct upcie_server_map *UPCIE_UNUSED(map))
{
	g_failed_unmaps += 1;

	return -EIO;
}

static int
dispatch_map(struct upcie_server *srv, struct upcie_ipc_dma_map *map, int fd)
{
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;

	map->hdr = (struct upcie_ipc_hdr){.op = UPCIE_IPC_OP_DMA_MAP,
					  .nbytes = sizeof(*map),
					  .flags = UPCIE_IPC_HDR_TYPE_COMMAND};
	map->argsz = sizeof(*map) - sizeof(map->hdr);

	return upcie_server_dispatch(srv, &srv->conns[0], &map->hdr, &fd, 1, reply_fds,
				     &reply_nfds);
}

/**
 * Without an IOMMU a mapping's address and description are physical; a
 * mediated client, which names memory by region, is given neither, and a
 * delegated client both
 */
static int
test_a_mediated_client_gets_no_physical_address(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_dma_map map = {
		.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE, .size = 4096, .page_size = DESCRIBED_PAGE_SIZE};
	int sv[2], fd, n, ret = -1;

	fd = memfd_create("upcie-test-phys", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 2 * 4096) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	srv.ndevs = 1;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_NONE;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_PHYS;
	srv.pin_max_nbytes = BUF_NBYTES;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = test_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.conns[0].arranged = 1;
	srv.conns[0].devs = 1;
	srv.conns[0].aspaces[0] = 0;

	// A mapper that does not pin maps no memfd of a mediated client, nor one
	// that claims to be a dma-buf
	srv.conns[0].mediated = 1;
	n = dispatch_map(&srv, &map, fd);
	if (n != -EOPNOTSUPP) {
		printf("# FAILED: a mediated memfd without a pin; n(%d)\n", n);
		goto out;
	}
	map.flags |= UPCIE_IPC_DMA_MAP_FLAG_DMABUF;
	g_dma_map_calls = 0;
	n = dispatch_map(&srv, &map, fd);
	map.flags &= ~UPCIE_IPC_DMA_MAP_FLAG_DMABUF;
	if ((n != -EOPNOTSUPP) || g_dma_map_calls) {
		printf("# FAILED: a mediated memfd flagged as a dma-buf; n(%d) calls(%u)\n", n,
		       g_dma_map_calls);
		goto out;
	}
	srv.conns[0].mediated = 0;
	srv.ops.holds_pages = 1;

	n = dispatch_map(&srv, &map, fd);
	if ((n < 0) || !map.address || (map.desc_offset == UPCIE_IPC_DMA_MAP_NO_DESC)) {
		printf("# FAILED: a delegated client's mapping; n(%d)\n", n);
		goto out;
	}
	srv.conns[0].mediated = 1;
	map = (struct upcie_ipc_dma_map){.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE,
					 .offset = 4096,
					 .size = 4096,
					 .page_size = DESCRIBED_PAGE_SIZE};
	n = dispatch_map(&srv, &map, fd);
	if ((n < 0) || !map.region || map.address ||
	    (map.desc_offset != UPCIE_IPC_DMA_MAP_NO_DESC)) {
		printf("# FAILED: a mediated client's mapping; n(%d) address(0x%" PRIx64
		       ") desc_offset(0x%" PRIx64 ")\n",
		       n, map.address, map.desc_offset);
		goto out;
	}
	ret = 0;
out:
	upcie_server_release(&srv, &srv.conns[0]);
	close(sv[1]);
	upcie_server_term(&srv);
	close(fd);
	return ret;
}

/**
 * The base refuses a DMA_MAP whose flags, argsz or page_size it does not
 * define, before any mapper sees it, and zeroes the reply's reserved field
 */
static int
test_dma_map_arguments_are_checked(void)
{
	static struct upcie_server srv;
	const struct {
		const char *name;
		uint32_t flags, page_size, argsz;
	} cases[] = {
		{"an undefined flag", UPCIE_IPC_DMA_MAP_FLAG_READ | 0x80000000U, 4096, 0},
		{"no access", UPCIE_IPC_DMA_MAP_FLAG_DMABUF, 4096, 0},
		{"a granule not a power of two", UPCIE_IPC_DMA_MAP_FLAG_READ, 3 * 4096, 0},
		{"argsz past the message", UPCIE_IPC_DMA_MAP_FLAG_READ, 4096, 1000000},
	};
	struct upcie_ipc_dma_map map;
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	int sv[2], fd, n, ret = -1;

	fd = memfd_create("upcie-test-args", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	srv.ndevs = 1;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_ALLOC;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = test_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.conns[0].arranged = 1;
	srv.conns[0].devs = 1;
	srv.conns[0].aspaces[0] = 0;

	g_dma_map_calls = 0;
	for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
		map = (struct upcie_ipc_dma_map){
			.hdr = {.op = UPCIE_IPC_OP_DMA_MAP,
				.nbytes = sizeof(map),
				.flags = UPCIE_IPC_HDR_TYPE_COMMAND},
			.argsz = cases[i].argsz ? cases[i].argsz : sizeof(map) - sizeof(map.hdr),
			.flags = cases[i].flags,
			.size = 4096,
			.page_size = cases[i].page_size};
		n = upcie_server_dispatch(&srv, &srv.conns[0], &map.hdr, &fd, 1, reply_fds,
					  &reply_nfds);
		if ((n != -EINVAL) || g_dma_map_calls) {
			printf("# FAILED: %s; n(%d) calls(%u)\n", cases[i].name, n,
			       g_dma_map_calls);
			goto out;
		}
	}
	map = (struct upcie_ipc_dma_map){
		.flags = UPCIE_IPC_DMA_MAP_FLAG_READ, .size = 4096, ._rsvd = 0xdeadbeef};
	n = dispatch_map(&srv, &map, fd);
	if ((n < 0) || map._rsvd) {
		printf("# FAILED: a good mapping; n(%d) _rsvd(0x%x)\n", n, map._rsvd);
		goto out;
	}
	ret = 0;
out:
	upcie_server_release(&srv, &srv.conns[0]);
	close(sv[1]);
	upcie_server_term(&srv);
	close(fd);
	return ret;
}

/**
 * DMA_MAP names a device the client attached to, and ANY_IOVA changes no
 * policy but UPCIE_IPC_IOVA_POLICY_VA
 */
static int
test_dma_map_needs_the_device_and_its_policy(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_dma_map map = {
		.flags = UPCIE_IPC_DMA_MAP_FLAG_READ | UPCIE_IPC_DMA_MAP_FLAG_ANY_IOVA,
		.size = BUF_NBYTES,
		.page_size = 4096,
	};
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	int sv[2], fd, n, ret = -1;

	fd = memfd_create("upcie-test-policy", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, BUF_NBYTES) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	srv.ndevs = 2;
	srv.conns[0].arranged = 1;
	srv.conns[0].devs = 1;
	srv.conns[0].aspaces[0] = 0;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_NONE;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_PHYS;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = test_dma_map,
						   .dma_unmap = test_dma_unmap};
	map.hdr = (struct upcie_ipc_hdr){.op = UPCIE_IPC_OP_DMA_MAP,
					 .nbytes = sizeof(map),
					 .flags = UPCIE_IPC_HDR_TYPE_COMMAND,
					 .dev_index = 1};
	map.argsz = sizeof(map) - sizeof(map.hdr);
	n = upcie_server_dispatch(&srv, &srv.conns[0], &map.hdr, &fd, 1, reply_fds, &reply_nfds);
	if (n != -EPERM) {
		printf("# FAILED: DMA_MAP for a device not attached; n(%d)\n", n);
		goto out;
	}
	g_last_policy = -1;
	map.hdr.dev_index = 0;
	n = upcie_server_dispatch(&srv, &srv.conns[0], &map.hdr, &fd, 1, reply_fds, &reply_nfds);
	if ((n < 0) || (g_last_policy != UPCIE_IPC_IOVA_POLICY_PHYS)) {
		printf("# FAILED: ANY_IOVA under PHYS; n(%d) policy(%d)\n", n, g_last_policy);
		goto out;
	}
	ret = 0;
out:
	close(sv[1]);
	close(fd);
	upcie_server_term(&srv);
	return ret;
}

static int
dispatch_free(struct upcie_server *srv, uint16_t op, uint64_t name)
{
	union {
		struct upcie_ipc_dma_unmap unmap;
		struct upcie_ipc_heap_alloc alloc;
	} cmd = {0};
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;

	if (op == UPCIE_IPC_OP_DMA_UNMAP) {
		cmd.unmap.hdr.nbytes = sizeof(cmd.unmap);
		cmd.unmap.argsz = sizeof(cmd.unmap) - sizeof(cmd.unmap.hdr);
		cmd.unmap.region = name;
	} else {
		cmd.alloc.hdr.nbytes = sizeof(cmd.alloc);
		cmd.alloc.nbytes = name;
	}
	cmd.unmap.hdr.op = op;
	cmd.unmap.hdr.flags = UPCIE_IPC_HDR_TYPE_COMMAND;
	if (op == UPCIE_IPC_OP_HEAP_FREE) {
		cmd.alloc.offset = name;
	}

	return upcie_server_dispatch(srv, &srv->conns[0], &cmd.unmap.hdr, NULL, 0, reply_fds,
				     &reply_nfds);
}

/**
 * Every mapping and heap allocation is a region, also one the device reaches
 * through a description. The domain holds a region outside requests, as under
 * a queue, which keeps it from being unmapped or freed, and it enters memory
 * of its own, which requests name as they name the client's
 */
#define FAKE_HEAP_USED 12345

static uint64_t
fake_heap_used(void *UPCIE_UNUSED(arg))
{
	return FAKE_HEAP_USED;
}

static int
test_the_domain_holds_and_enters_regions(void)
{
	static struct upcie_server srv;
	static struct dmamem dmem;
	static struct dmamem_heap heap;
	struct upcie_ipc_dma_map map = {.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE, .size = BUF_NBYTES};
	struct upcie_ipc_heap_alloc alloc = {.hdr = {.op = UPCIE_IPC_OP_HEAP_ALLOC,
						     .nbytes = sizeof(alloc),
						     .flags = UPCIE_IPC_HDR_TYPE_COMMAND},
					     .nbytes = 4096};
	struct upcie_ipc_ring_buf buf = {.offset = 4096, .nbytes = 4096};
	struct upcie_server_conn *conn;
	struct upcie_server_map *held = NULL, *other = NULL;
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	uint64_t iova = 0, entered = 0, stale;
	int sv[2], sv2[2], fd, n, ret = -1;

	fd = memfd_create("upcie-test-regions", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, BUF_NBYTES) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0]) ||
	    dmamem_from_memfd(&dmem, NULL, SERVER_HEAP_NBYTES, 4096) ||
	    dmamem_heap_init(&heap, &dmem, 4096)) {
		return -1;
	}
	srv.ndevs = 1;
	srv.conns[0].arranged = 1;
	srv.conns[0].devs = 1;
	srv.conns[0].aspaces[0] = 0;
	srv.heap = &heap;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_NONE;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_PHYS;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = test_dma_map,
						   .dma_unmap = test_dma_unmap};
	conn = &srv.conns[0];

	// A mapping without an IOMMU, which the device reaches by its description
	map.page_size = DESCRIBED_PAGE_SIZE;
	n = dispatch_map(&srv, &map, fd);
	buf.region = map.region;
	if ((n < 0) || !map.region ||
	    upcie_server_region_get(conn, &buf, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova, &held) ||
	    (held->desc_offset != map.desc_offset)) {
		printf("# FAILED: a described mapping; n(%d) region(0x%" PRIx64 ")\n", n,
		       map.region);
		goto out;
	}
	n = dispatch_free(&srv, UPCIE_IPC_OP_DMA_UNMAP, map.region);
	if (n != -EBUSY) {
		printf("# FAILED: unmap of a region the domain holds; n(%d)\n", n);
		goto out;
	}
	upcie_server_region_put(held);
	if (upcie_server_region_remove(conn, map.region) != -ENOENT) {
		printf("# FAILED: the domain removed the client's mapping\n");
		goto out;
	}
	srv.ops.dma_unmap = failing_dma_unmap;
	n = dispatch_free(&srv, UPCIE_IPC_OP_DMA_UNMAP, map.region);
	srv.ops.dma_unmap = test_dma_unmap;
	if ((n != -EIO) ||
	    upcie_server_region_get(conn, &buf, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova, &held)) {
		printf("# FAILED: a mapping whose unmap failed; n(%d)\n", n);
		goto out;
	}
	upcie_server_region_put(held);
	stale = map.region;
	if ((dispatch_free(&srv, UPCIE_IPC_OP_DMA_UNMAP, map.region) < 0) ||
	    (dispatch_free(&srv, UPCIE_IPC_OP_DMA_UNMAP, map.region) != -ENOENT)) {
		printf("# FAILED: unmap once the domain let go\n");
		goto out;
	}
	// The next mapping takes the slot, and the first handle names nothing
	n = dispatch_map(&srv, &map, fd);
	buf.region = stale;
	if ((n < 0) || (map.region == stale) ||
	    (dispatch_free(&srv, UPCIE_IPC_OP_DMA_UNMAP, stale) != -ENOENT) ||
	    (upcie_server_region_get(conn, &buf, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova, &held) !=
	     -ESTALE) ||
	    (dispatch_free(&srv, UPCIE_IPC_OP_DMA_UNMAP, map.region) < 0)) {
		printf("# FAILED: a stale handle; n(%d)\n", n);
		goto out;
	}

	n = upcie_server_dispatch(&srv, conn, &alloc.hdr, NULL, 0, reply_fds, &reply_nfds);
	buf = (struct upcie_ipc_ring_buf){.region = alloc.region, .nbytes = 4096};
	if ((n < 0) || !alloc.region ||
	    upcie_server_region_get(conn, &buf,
				    UPCIE_IPC_DMA_MAP_FLAG_READ | UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova,
				    &held) ||
	    (dispatch_free(&srv, UPCIE_IPC_OP_HEAP_FREE, alloc.offset) != -EBUSY)) {
		printf("# FAILED: a heap allocation the domain holds; n(%d)\n", n);
		goto out;
	}
	upcie_server_region_put(held);
	if (dispatch_free(&srv, UPCIE_IPC_OP_HEAP_FREE, alloc.offset) < 0) {
		printf("# FAILED: free once the domain let go\n");
		goto out;
	}

	if (upcie_server_region_enter(&srv, conn, 0, 0x10000, 8192, UPCIE_IPC_DMA_MAP_NO_DESC,
				      UPCIE_IPC_DMA_MAP_FLAG_READ, &entered) ||
	    !entered) {
		printf("# FAILED: enter\n");
		goto out;
	}
	buf = (struct upcie_ipc_ring_buf){.region = entered, .offset = 4096, .nbytes = 4096};
	if (upcie_server_region_get(conn, &buf, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova, &other) !=
		    -EACCES ||
	    upcie_server_region_get(conn, &buf, UPCIE_IPC_DMA_MAP_FLAG_READ, &iova, &held) ||
	    (iova != 0x11000)) {
		printf("# FAILED: a request naming the domain's memory; iova(0x%" PRIx64 ")\n",
		       iova);
		goto out;
	}
	// The domain's memory lies in the address space, as a client's mappings do
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	map.address = 0x11000;
	n = dispatch_map(&srv, &map, fd);
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_PHYS;
	if (n != -EEXIST) {
		printf("# FAILED: a mapping over the domain's memory; n(%d)\n", n);
		goto out;
	}
	if ((dispatch_free(&srv, UPCIE_IPC_OP_DMA_UNMAP, entered) != -ENOENT) ||
	    (upcie_server_region_remove(conn, entered) != -EBUSY)) {
		printf("# FAILED: the client or the domain removed a held region\n");
		goto out;
	}
	upcie_server_region_put(held);
	if (upcie_server_region_remove(conn, entered) ||
	    (upcie_server_region_get(conn, &buf, UPCIE_IPC_DMA_MAP_FLAG_READ, &iova, &held) !=
	     -ESTALE) ||
	    (upcie_server_region_remove(conn, entered) != -ENOENT)) {
		printf("# FAILED: after removing the domain's region\n");
		goto out;
	}
	if ((upcie_server_region_enter(&srv, conn, 0, UINT64_MAX - 4095, 8192,
				       UPCIE_IPC_DMA_MAP_NO_DESC, UPCIE_IPC_DMA_MAP_FLAG_READ,
				       &entered) != -EINVAL) ||
	    upcie_server_region_enter(&srv, conn, 0, 0x10000, 8192, 4096,
				      UPCIE_IPC_DMA_MAP_FLAG_READ, &entered)) {
		printf("# FAILED: enter a range that wraps, or a described one\n");
		goto out;
	}
	buf = (struct upcie_ipc_ring_buf){.region = entered, .nbytes = 4096};
	if (upcie_server_region_get(conn, &buf, UPCIE_IPC_DMA_MAP_FLAG_READ, &iova, &held) ||
	    (held->desc_offset != 4096)) {
		printf("# FAILED: the description of the domain's memory\n");
		goto out;
	}
	upcie_server_region_put(held);
	// Removing a region gives its slot back
	for (int i = 0; i < 2 * UPCIE_SERVER_MAPS_MAX; ++i) {
		uint64_t handle;

		if (upcie_server_region_enter(&srv, conn, 0, 0x20000, 4096,
					      UPCIE_IPC_DMA_MAP_NO_DESC,
					      UPCIE_IPC_DMA_MAP_FLAG_READ, &handle) ||
		    upcie_server_region_remove(conn, handle)) {
			printf("# FAILED: enter and remove %d\n", i);
			goto out;
		}
	}
	// The domain's memory and the heap count against no pin limit
	n = upcie_server_dispatch(&srv, conn, &alloc.hdr, NULL, 0, reply_fds, &reply_nfds);
	// STATUS counts what the domain allocates from the heap for itself
	{
		uint8_t sbuf[4096];
		struct upcie_ipc_hdr *smsg = (void *)sbuf;
		const struct upcie_ipc_status *status = (void *)(sbuf + sizeof(*smsg));
		const struct upcie_ipc_status_aspace *as;
		size_t own;
		int sn;

		memset(sbuf, 0, sizeof(sbuf));
		*smsg = (struct upcie_ipc_hdr){.op = UPCIE_IPC_OP_STATUS, .nbytes = sizeof(*smsg)};
		sn = dmamem_heap_alloc(&heap, 8192, &own)
			     ? -ENOMEM
			     : upcie_server_status_fill(&srv, conn, smsg, sizeof(sbuf));
		as = upcie_ipc_status_entry(status, UPCIE_IPC_STATUS_PART_ASPACE, 0);
		if ((n < 0) || (sn < 0) ||
		    upcie_ipc_status_check(status, (size_t)sn - sizeof(*smsg)) ||
		    (as->heap_used != 4096 + 8192)) {
			printf("# FAILED: heap_used of the domain's and a client's allocations; "
			       "sn(%d) used(%" PRIu64 ")\n",
			       sn, (sn < 0) ? 0 : as->heap_used);
			goto out;
		}
		dmamem_heap_free(&heap, own);

		srv.domain.heap_used = fake_heap_used;
		sn = upcie_server_status_fill(&srv, conn, smsg, sizeof(sbuf));
		srv.domain.heap_used = NULL;
		if ((sn < 0) || (as->heap_used != FAKE_HEAP_USED)) {
			printf("# FAILED: heap_used of the domain; sn(%d) used(%" PRIu64 ")\n", sn,
			       (sn < 0) ? 0 : as->heap_used);
			goto out;
		}
	}
	srv.pin_max_nbytes = BUF_NBYTES;
	map.page_size = 4096;
	if ((n < 0) || (dispatch_map(&srv, &map, fd) < 0) ||
	    (dispatch_free(&srv, UPCIE_IPC_OP_DMA_UNMAP, map.region) < 0)) {
		printf("# FAILED: a mapping up to the pin limit; n(%d)\n", n);
		goto out;
	}
	// The release frees the heap allocations: the next client gets all of it
	upcie_server_release(&srv, conn);
	alloc.nbytes = SERVER_HEAP_NBYTES;
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) || upcie_server_adopt(&srv, sv2[0]) ||
	    (srv.conns[0].sock != sv2[0])) {
		goto out;
	}
	srv.conns[0].arranged = 1;
	srv.conns[0].devs = 1;
	srv.conns[0].aspaces[0] = 0;
	if (upcie_server_dispatch(&srv, conn, &alloc.hdr, NULL, 0, reply_fds, &reply_nfds) < 0) {
		printf("# FAILED: the heap after the release\n");
		close(sv2[1]);
		goto out;
	}
	close(sv2[1]);
	ret = 0;
out:
	upcie_server_release(&srv, conn);
	close(sv[1]);
	close(fd);
	upcie_server_term(&srv);
	dmamem_heap_term(&heap);
	dmamem_destroy(&dmem);
	return ret;
}

static int
test_wake_notices_do_not_pile_up(void)
{
	const uint32_t n = 3000;
	struct counts counts;
	struct client c;
	struct buf b;
	struct cpl cpl;
	int ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE)) {
		return -1;
	}
	// A client that asks to be woken and never reads its socket
	__atomic_fetch_or(&c.chan.cq->cons.flags, UPCIE_RING_FLAG_NEED_WAKEUP, __ATOMIC_SEQ_CST);
	for (uint32_t i = 0; i < n; ++i) {
		struct req r = req_make(i, OP_FILL, 1, b.region, 0, 64);

		if ((upcie_ipc_channel_place(&c.chan, &r, 1) != 1) ||
		    !WAIT_FOR(__atomic_load_n(&c.chan.cq->prod.tail, __ATOMIC_ACQUIRE) !=
			      c.chan.cq_head) ||
		    (upcie_ipc_channel_reap(&c.chan, &cpl, 1) != 1)) {
			printf("# FAILED: request %u\n", i);
			goto out;
		}
	}
	if (counts_get(&counts) || counts.outbox_nmsgs) {
		printf("# FAILED: outbox_nmsgs(%u)\n", counts.outbox_nmsgs);
		goto out;
	}
	ret = 0;
out:
	client_close(&c);
	return ret;
}

static int
test_reaping_wakes_only_a_server_short_of_credits(void)
{
	const uint32_t n = 200;
	struct counts before, after;
	struct client c;
	struct buf b;
	struct cpl cpl;
	int ret = -1;

	if (client_open(&c, 1) || buf_map(&c, &b, BUF_NBYTES, UPCIE_IPC_DMA_MAP_FLAG_WRITE)) {
		return -1;
	}
	usleep(50 * 1000);
	if (counts_get(&before)) {
		goto out;
	}
	for (uint32_t i = 0; i < n; ++i) {
		if (run_one(&c, req_make(i, OP_FILL, 1, b.region, 0, 64), &cpl) || cpl.hdr.error) {
			goto out;
		}
	}
	if (counts_get(&after) || (after.wakes - before.wakes > n)) {
		printf("# FAILED: %u wakes for %u requests\n", after.wakes - before.wakes, n);
		goto out;
	}
	ret = buf_unmap(&c, &b);
out:
	client_close(&c);
	return ret;
}

static int
test_a_client_may_ask_for_its_arrangement(void)
{
	struct upcie_ipc_attach attach;
	struct upcie_ipc_conn conn;
	int heap_fd, aspace_fd, err, ret = -1;

	if (domain_say(DOMAIN_ADMIT_DIRECT) || upcie_ipc_conn_open(&conn, g_path)) {
		return -1;
	}
	err = upcie_ipc_conn_attach_as(&conn, 0, UPCIE_IPC_ARRANGEMENT_MEDIATED, &attach, &heap_fd,
				       &aspace_fd);
	if (err || (attach.arrangement != UPCIE_IPC_ARRANGEMENT_MEDIATED) || (heap_fd >= 0) ||
	    (aspace_fd >= 0)) {
		printf("# FAILED: a delegated client asking to be mediated; err(%d) arrangement(%u)\n",
		       err, attach.arrangement);
		goto out;
	}
	err = upcie_ipc_conn_attach_as(&conn, 0, UPCIE_IPC_ARRANGEMENT_DELEGATED, &attach, &heap_fd,
				       &aspace_fd);
	if (err != -EINVAL) {
		printf("# FAILED: asking for another arrangement later; err(%d)\n", err);
		goto out;
	}
	upcie_ipc_conn_close(&conn);
	if (upcie_ipc_conn_open(&conn, g_path)) {
		return -1;
	}
	err = upcie_ipc_conn_attach_as(&conn, 0, UPCIE_IPC_ARRANGEMENT_DELEGATED, &attach, &heap_fd,
				       &aspace_fd);
	if (err != -EPERM) {
		printf("# FAILED: a mediated client asking to be delegated; err(%d)\n", err);
		goto out;
	}
	ret = 0;
out:
	upcie_ipc_conn_close(&conn);
	return ret;
}

/**
 * Under UPCIE_IPC_IOVA_POLICY_VA a client asks the server to choose the IOVA,
 * as for a dma-buf, which has no address in the client; the test's mapper
 * refuses to map at a client's address
 */
static int
test_a_delegated_client_lets_the_server_choose(void)
{
	struct upcie_ipc_dma_map map = {.flags = UPCIE_IPC_DMA_MAP_FLAG_WRITE,
					.size = BUF_NBYTES,
					.address = 0x40000000};
	struct client c;
	int fd, err, ret = -1;

	fd = memfd_create("upcie-test-any-iova", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, BUF_NBYTES) || domain_say(DOMAIN_ADMIT_DIRECT) ||
	    client_open(&c, 0)) {
		return -1;
	}
	if ((c.attach.arrangement != UPCIE_IPC_ARRANGEMENT_DELEGATED) ||
	    (c.attach.iova_policy != UPCIE_IPC_IOVA_POLICY_VA)) {
		printf("# FAILED: not delegated under the VA policy\n");
		goto out;
	}
	err = upcie_ipc_conn_dma_map(&c.conn, &map, fd);
	if (err != -EINVAL) {
		printf("# FAILED: the client's own address; err(%d)\n", err);
		goto out;
	}
	map.flags |= UPCIE_IPC_DMA_MAP_FLAG_ANY_IOVA;
	map.address = 0;
	err = upcie_ipc_conn_dma_map(&c.conn, &map, fd);
	if (err || !map.address || !map.region || upcie_ipc_conn_dma_unmap(&c.conn, map.region)) {
		printf("# FAILED: an IOVA the server chooses; err(%d)\n", err);
		goto out;
	}
	ret = 0;
out:
	client_close(&c);
	close(fd);
	return ret;
}

/**
 * A client asks for the mediated arrangement of a server that has no limit on
 * what such a client pins, which the server refuses, as it refuses to admit one
 */
static int
test_mediated_needs_a_pin_limit(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_attach attach = {.hdr = {.op = UPCIE_IPC_OP_ATTACH,
						  .nbytes = sizeof(attach),
						  .flags = UPCIE_IPC_HDR_TYPE_COMMAND},
					  .arrangement = UPCIE_IPC_ARRANGEMENT_MEDIATED};
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	int sv[2], n, ret = -1;

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.ndevs = 1;
	n = upcie_server_dispatch(&srv, &srv.conns[0], &attach.hdr, NULL, 0, reply_fds,
				  &reply_nfds);
	if ((n != -EOPNOTSUPP) || srv.conns[0].mediated) {
		printf("# FAILED: mediated without a pin limit; n(%d) mediated(%d)\n", n,
		       srv.conns[0].mediated);
		goto out;
	}
	// Without an IOMMU, as an emulated device, the pin limit is enough
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_NONE;
	srv.pin_max_nbytes = BUF_NBYTES;
	n = upcie_server_dispatch(&srv, &srv.conns[0], &attach.hdr, NULL, 0, reply_fds,
				  &reply_nfds);
	if ((n < 0) || !srv.conns[0].mediated ||
	    (attach.aspace_kind != UPCIE_IPC_ASPACE_KIND_NONE)) {
		printf("# FAILED: mediated without an IOMMU; n(%d) aspace_kind(%u)\n", n,
		       attach.aspace_kind);
		goto out;
	}
	ret = 0;
out:
	upcie_server_release(&srv, &srv.conns[0]);
	close(sv[1]);
	upcie_server_term(&srv);
	return ret;
}

static int g_va_aspace = -1;

static int
va_dma_map(void *UPCIE_UNUSED(arg), int UPCIE_UNUSED(fd),
	   const struct upcie_ipc_dma_map *UPCIE_UNUSED(cmd), uint8_t aspace,
	   enum upcie_ipc_iova_policy policy, uint64_t *iova, uint64_t *desc_offset,
	   uint64_t *UPCIE_UNUSED(cookie))
{
	g_va_aspace = aspace;
	*desc_offset = UPCIE_IPC_DMA_MAP_NO_DESC;
	if (policy == UPCIE_IPC_IOVA_POLICY_ALLOC) {
		*iova = 0x80000000ULL + ((uint64_t)aspace << 20);
	}

	return 0;
}

static struct upcie_server *g_aspace_srv;
static uint32_t g_aspaces_removed, g_released, g_released_without_state;
static int g_client_state;

/** Remove the address spaces aspace_per_client() gave the client */
static void
aspace_released(void *UPCIE_UNUSED(arg), struct upcie_server_conn *conn)
{
	g_released += 1;
	g_released_without_state += (conn->domain != &g_client_state);
	for (uint32_t d = 0; d < g_aspace_srv->ndevs; ++d) {
		if ((conn->devs & (1ULL << d)) &&
		    (conn->aspaces[d] != g_aspace_srv->devs[d].status.aspace) &&
		    !upcie_server_aspace_remove(g_aspace_srv, conn->aspaces[d])) {
			g_aspaces_removed += 1;
		}
	}
}

static int
aspace_stopped(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn),
	       uint32_t UPCIE_UNUSED(dev_index))
{
	return UPCIE_SERVER_STOPPED;
}

/** Put each client's attachment to device 0 in an address space of its own */
static int
aspace_per_client(void *UPCIE_UNUSED(arg), struct upcie_server_conn *conn, uint32_t dev_index,
		  uint8_t UPCIE_UNUSED(arrangement))
{
	uint8_t aspace;
	int err;

	if (dev_index) {
		return 0;
	}
	conn->domain = &g_client_state;
	err = upcie_server_aspace_add(g_aspace_srv, UPCIE_IPC_ASPACE_KIND_DEVICE,
				      UPCIE_IPC_IOVA_POLICY_VA, 0, 0, &aspace);

	return err ? err : upcie_server_conn_aspace(g_aspace_srv, conn, dev_index, aspace);
}

static int
conn_cmd(struct upcie_server *srv, struct upcie_server_conn *conn, struct upcie_ipc_hdr *hdr,
	 uint8_t op, uint32_t nbytes, uint16_t dev_index, int fd)
{
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;

	*hdr = (struct upcie_ipc_hdr){.op = op,
				      .nbytes = nbytes,
				      .flags = UPCIE_IPC_HDR_TYPE_COMMAND,
				      .dev_index = dev_index};

	return upcie_server_dispatch(srv, conn, hdr, (fd >= 0) ? &fd : NULL, (fd >= 0) ? 1 : 0,
				     reply_fds, &reply_nfds);
}

static int
conn_map(struct upcie_server *srv, struct upcie_server_conn *conn, uint16_t dev_index, int fd,
	 uint64_t address, uint64_t *iova)
{
	struct upcie_ipc_dma_map map = {.flags = UPCIE_IPC_DMA_MAP_FLAG_READ,
					.address = address,
					.size = 4096,
					.page_size = 4096,
					.argsz = sizeof(map) - sizeof(map.hdr)};
	int n = conn_cmd(srv, conn, &map.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(map), dev_index, fd);

	if (iova) {
		*iova = map.address;
	}
	return n;
}

static int
conn_report(struct upcie_server *srv, struct upcie_server_conn *conn, uint16_t dev_index)
{
	struct upcie_ipc_map_report rep = {
		.kind = UPCIE_IPC_MAP_KIND_HOST, .iova = 0x50000000, .nbytes = 4096};

	return conn_cmd(srv, conn, &rep.hdr, UPCIE_IPC_OP_MAP_REPORT, sizeof(rep), dev_index, -1);
}

static int
conn_heap_alloc(struct upcie_server *srv, struct upcie_server_conn *conn)
{
	struct upcie_ipc_heap_alloc alloc = {.nbytes = 4096};

	return conn_cmd(srv, conn, &alloc.hdr, UPCIE_IPC_OP_HEAP_ALLOC, sizeof(alloc), 0, -1);
}

static int
conn_attach(struct upcie_server *srv, struct upcie_server_conn *conn, uint16_t dev_index,
	    struct upcie_ipc_attach *attach)
{
	uint8_t want = attach->arrangement;

	memset(attach, 0, sizeof(*attach));
	attach->arrangement = want;
	return conn_cmd(srv, conn, &attach->hdr, UPCIE_IPC_OP_ATTACH, sizeof(*attach), dev_index,
			-1);
}

/**
 * Address spaces besides the base's: the domain gives each client's attachment
 * to device 0 one of its own, as a GPU context per client, and device 1 sits
 * in a device's own addresses. A client learns its attachment's address space
 * in ATTACH, gets the heap and the base's address space only where they hold,
 * reports nothing elsewhere, and its mappings land there, where an IOVA taken
 * in another address space is free; a mediated client learns the addresses of
 * a device's own address space, and one without an IOMMU in front pins
 */
static int
test_address_spaces_of_attachments_and_devices(void)
{
	static struct upcie_server srv;
	static struct dmamem dmem;
	static struct dmamem_heap heap;
	static uint8_t buf[UPCIE_IPC_MSG_NBYTES_MAX] __attribute__((aligned(8)));
	struct upcie_ipc_attach attach = {0};
	struct upcie_ipc_hdr *msg = (void *)buf;
	struct upcie_server_conn *a, *b;
	struct upcie_server_map *held = NULL;
	struct upcie_ipc_status *status;
	uint8_t dev1_aspace = 0, heaped = 0, bare = 0;
	uint64_t handle, iova = 0;
	int sv[2], sv2[2], sv3[2] = {-1, -1}, fd, n, ret = -1;

	fd = memfd_create("upcie-test-aspace", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) || upcie_server_adopt(&srv, sv[0]) ||
	    upcie_server_adopt(&srv, sv2[0]) ||
	    dmamem_from_memfd(&dmem, NULL, SERVER_HEAP_NBYTES, 4096) ||
	    dmamem_heap_init(&heap, &dmem, 4096)) {
		return -1;
	}
	a = &srv.conns[0];
	b = &srv.conns[1];
	a->fds_max = b->fds_max = UPCIE_IPC_FDS_MAX;
	g_aspace_srv = &srv;
	srv.heap = &heap;
	srv.ndevs = 2;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.aspace_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
	srv.pin_max_nbytes = BUF_NBYTES;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain.attach = aspace_per_client;
	srv.domain.released = aspace_released;
	srv.domain.stop = aspace_stopped;

	if ((upcie_server_aspace_add(&srv, UPCIE_IPC_ASPACE_KIND_DEVICE + 1,
				     UPCIE_IPC_IOVA_POLICY_VA, 0, 0, &dev1_aspace) != -EINVAL) ||
	    upcie_server_aspace_add(&srv, UPCIE_IPC_ASPACE_KIND_DEVICE, UPCIE_IPC_IOVA_POLICY_VA,
				    0, 0, &dev1_aspace) ||
	    upcie_server_aspace_add(&srv, UPCIE_IPC_ASPACE_KIND_IOMMUFD, UPCIE_IPC_IOVA_POLICY_VA,
				    7, UPCIE_SERVER_ASPACE_HEAP, &heaped) ||
	    (dev1_aspace != 1) || (heaped != 2) ||
	    (upcie_server_dev_aspace(&srv, 2, dev1_aspace) != -ENODEV) ||
	    (upcie_server_dev_aspace(&srv, 1, 3) != -EINVAL) ||
	    upcie_server_dev_aspace(&srv, 1, dev1_aspace)) {
		printf("# FAILED: adding address spaces; dev1(%u) heaped(%u)\n", dev1_aspace,
		       heaped);
		goto out;
	}

	// Device 1 is in its own addresses, which hold neither heap nor descriptor
	n = conn_attach(&srv, a, 1, &attach);
	if ((n < 0) || (attach.aspace_kind != UPCIE_IPC_ASPACE_KIND_DEVICE) || attach.aspace_fd ||
	    (attach.aspace != 1) || attach.heap_nbytes) {
		printf("# FAILED: attach to device 1; n(%d) kind(%u) aspace_fd(%u) heap(%" PRIu64
		       ")\n",
		       n, attach.aspace_kind, attach.aspace_fd, attach.heap_nbytes);
		goto out;
	}
	srv.devs[1].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	n = conn_report(&srv, a, 1);
	srv.devs[1].status.flags &= ~UPCIE_IPC_DEV_FLAG_FAILED;
	if (n != -EOPNOTSUPP) {
		printf("# FAILED: a report in a device's own addresses; n(%d)\n", n);
		goto out;
	}

	// Each client's attachment to device 0 is in an address space of its own
	if ((conn_attach(&srv, a, 0, &attach) < 0) || (a->aspaces[0] != 3) ||
	    (conn_attach(&srv, b, 0, &attach) < 0) || (b->aspaces[0] != 4) ||
	    (attach.aspace != 4) || (attach.aspace_kind != UPCIE_IPC_ASPACE_KIND_DEVICE) ||
	    attach.heap_nbytes || (upcie_server_conn_aspace(&srv, a, 0, heaped) != -EBUSY) ||
	    (upcie_server_aspace_remove(&srv, 4) != -EBUSY)) {
		printf("# FAILED: an address space per attachment; a(%u) b(%u)\n", a->aspaces[0],
		       b->aspaces[0]);
		goto out;
	}
	if (conn_report(&srv, b, 1) != -EPERM) {
		printf("# FAILED: a report for a device the client is not attached to\n");
		goto out;
	}
	if (conn_heap_alloc(&srv, b) != -EOPNOTSUPP) {
		printf("# FAILED: heap memory for a client without the heap\n");
		goto out;
	}
	if ((conn_map(&srv, a, 0, fd, 0x40000000, NULL) < 0) || (g_va_aspace != 3) ||
	    (conn_map(&srv, b, 0, fd, 0x40000000, NULL) < 0) || (g_va_aspace != 4) ||
	    (conn_map(&srv, a, 1, fd, 0x40000000, NULL) < 0) || (g_va_aspace != 1) ||
	    (conn_map(&srv, b, 0, fd, 0x40000000, NULL) != -EEXIST)) {
		printf("# FAILED: one IOVA in three address spaces; aspace(%d)\n", g_va_aspace);
		goto out;
	}
	if ((upcie_server_region_enter(&srv, a, 5, 0x60000000, 4096, UPCIE_IPC_DMA_MAP_NO_DESC,
				       UPCIE_IPC_DMA_MAP_FLAG_READ, &handle) != -EINVAL) ||
	    upcie_server_region_enter(&srv, a, 3, 0x60000000, 4096, UPCIE_IPC_DMA_MAP_NO_DESC,
				      UPCIE_IPC_DMA_MAP_FLAG_READ, &handle)) {
		printf("# FAILED: entering domain memory in an attachment's address space\n");
		goto out;
	}

	memset(msg, 0, sizeof(*msg));
	n = conn_cmd(&srv, a, msg, UPCIE_IPC_OP_STATUS, sizeof(*msg), 0, -1);
	status = (void *)(buf + sizeof(*msg));
	if ((n < 0) || upcie_ipc_status_check(status, (size_t)n - sizeof(*msg)) ||
	    (status->naspaces != 5) || (status->nmaps != 4)) {
		printf("# FAILED: the status; n(%d) naspaces(%u) nmaps(%u)\n", n,
		       (n < 0) ? 0 : status->naspaces, (n < 0) ? 0 : status->nmaps);
		goto out;
	}
	{
		const struct upcie_ipc_status_dev *dev =
			upcie_ipc_status_entry(status, UPCIE_IPC_STATUS_PART_DEV, 1);
		const struct upcie_ipc_status_aspace *base =
			upcie_ipc_status_entry(status, UPCIE_IPC_STATUS_PART_ASPACE, 0);
		const struct upcie_ipc_status_aspace *own =
			upcie_ipc_status_entry(status, UPCIE_IPC_STATUS_PART_ASPACE, 1);
		const struct upcie_ipc_status_aspace *heap_as =
			upcie_ipc_status_entry(status, UPCIE_IPC_STATUS_PART_ASPACE, 2);
		uint32_t in_a = 0;

		for (uint16_t i = 0; i < status->nmaps; ++i) {
			const struct upcie_ipc_status_map *map =
				upcie_ipc_status_entry(status, UPCIE_IPC_STATUS_PART_MAP, i);

			in_a += (map->aspace == 3) ? 1 : 0;
		}
		if ((dev->aspace != 1) || (own->kind != UPCIE_IPC_ASPACE_KIND_DEVICE) ||
		    (own->ndevs != 1) || (base->ndevs != 1) || own->heap_nbytes ||
		    (base->heap_nbytes != SERVER_HEAP_NBYTES) ||
		    (heap_as->heap_nbytes != SERVER_HEAP_NBYTES) || (heap_as->ioas_id != 7) ||
		    (in_a != 2)) {
			printf("# FAILED: the status lists dev aspace(%u) ndevs(%u, %u) "
			       "heap(%" PRIu64 ", %" PRIu64 ") mappings in a's(%u)\n",
			       dev->aspace, base->ndevs, own->ndevs, base->heap_nbytes,
			       heap_as->heap_nbytes, in_a);
			goto out;
		}
	}

	// The domain removes a client's address space once the base forgot the
	// client's mappings, after the reclaim of a client whose region was held,
	// and the index stays unused
	if ((upcie_server_aspace_remove(&srv, 3) != -EBUSY) ||
	    (upcie_server_aspace_remove(&srv, 0) != -EINVAL)) {
		printf("# FAILED: removing an address space in use\n");
		goto out;
	}
	{
		struct upcie_ipc_ring_buf range = {.region = handle, .nbytes = 4096};
		uint64_t at;

		if (upcie_server_region_get(a, &range, UPCIE_IPC_DMA_MAP_FLAG_READ, &at, &held)) {
			printf("# FAILED: holding a region of the client\n");
			goto out;
		}
	}
	upcie_server_release(&srv, a);
	if (!a->kept || g_released || !srv.aspaces[3].kind) {
		printf("# FAILED: a kept client's address space went; removed(%u)\n",
		       g_aspaces_removed);
		goto out;
	}
	upcie_server_region_put(held);
	if ((upcie_server_reclaim(&srv) != 1) || (g_aspaces_removed != 1) || srv.aspaces[3].kind ||
	    (srv.naspaces != 5) || (upcie_server_aspace_remove(&srv, 3) != -EINVAL) ||
	    (upcie_server_region_enter(&srv, b, 3, 0x60000000, 4096, UPCIE_IPC_DMA_MAP_NO_DESC,
				       UPCIE_IPC_DMA_MAP_FLAG_READ, &handle) != -EINVAL)) {
		printf("# FAILED: the address space of a reclaimed client; removed(%u) "
		       "naspaces(%u)\n",
		       g_aspaces_removed, srv.naspaces);
		goto out;
	}
	upcie_server_release(&srv, b);
	if ((g_aspaces_removed != 2) || (srv.naspaces != 3) || g_released_without_state ||
	    a->domain || b->domain) {
		printf("# FAILED: the address space of a released client; removed(%u) "
		       "naspaces(%u)\n",
		       g_aspaces_removed, srv.naspaces);
		goto out;
	}

	// A mediated client learns addresses in a device's own address space, and
	// pins where no IOMMU translates the device's addresses
	srv.domain.attach = NULL;
	srv.domain.released = NULL;
	// The kept client's release stopped both devices, as for a reset after
	upcie_server_dev_recovered(&srv, 0);
	upcie_server_dev_recovered(&srv, 1);
	close(sv[1]);
	close(sv2[1]);
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) || upcie_server_adopt(&srv, sv[0]) ||
	    upcie_server_aspace_add(&srv, UPCIE_IPC_ASPACE_KIND_DEVICE,
				    UPCIE_IPC_IOVA_POLICY_ALLOC, 0,
				    UPCIE_SERVER_ASPACE_UNTRANSLATED, &bare)) {
		printf("# FAILED: a mediated client's setup\n");
		goto out;
	}
	a = &srv.conns[0];
	attach.arrangement = UPCIE_IPC_ARRANGEMENT_MEDIATED;
	if ((conn_attach(&srv, a, 1, &attach) < 0) || (conn_map(&srv, a, 1, fd, 0, &iova) < 0) ||
	    (iova != 0x80000000ULL + (1ULL << 20))) {
		printf("# FAILED: a mediated client's address in a device's own; iova(0x%" PRIx64
		       ")\n",
		       iova);
		goto out;
	}
	srv.devs[1].status.aspace = bare;
	upcie_server_release(&srv, a);
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv3) || upcie_server_adopt(&srv, sv3[0])) {
		goto out;
	}
	a = &srv.conns[0];
	if ((conn_attach(&srv, a, 1, &attach) < 0) ||
	    (conn_map(&srv, a, 1, fd, 0, NULL) != -EOPNOTSUPP)) {
		printf("# FAILED: a mediated memfd untranslated by an IOMMU, without a pin\n");
		goto out;
	}
	srv.ops.holds_pages = 1;
	if (conn_map(&srv, a, 1, fd, 0, NULL) < 0) {
		printf("# FAILED: a mediated memfd with a pin\n");
		goto out;
	}

	// The heap keeps a mapping off its range whether or not the server passes
	// the address space's descriptor
	{
		const int aspace_fd = srv.aspace_fd;
		struct upcie_server_conn *c = NULL;

		if (upcie_server_adopt(&srv, sv2[0])) {
			goto out;
		}
		for (int i = 0; i < UPCIE_SERVER_CONNS_MAX; ++i) {
			c = (srv.conns[i].sock == sv2[0]) ? &srv.conns[i] : c;
		}
		sv2[0] = -1;
		c->fds_max = UPCIE_IPC_FDS_MAX;
		attach.arrangement = UPCIE_IPC_ARRANGEMENT_DELEGATED;
		srv.aspace_fd = -1;
		n = conn_attach(&srv, c, 0, &attach);
		if (n >= 0) {
			n = conn_map(&srv, c, 0, fd, heap.dmem->base_iova, NULL);
		}
		srv.aspace_fd = aspace_fd;
		if (n != -EEXIST) {
			printf("# FAILED: a mapping over the heap without a descriptor; n(%d)\n",
			       n);
			goto out;
		}
		n = conn_heap_alloc(&srv, c);
		if (n < 0) {
			printf("# FAILED: heap memory for a client in the heap's address space; "
			       "n(%d)\n",
			       n);
			goto out;
		}
	}
	ret = 0;
out:
	for (int c = 0; c < UPCIE_SERVER_CONNS_MAX; ++c) {
		if (srv.conns[c].sock >= 0) {
			upcie_server_release(&srv, &srv.conns[c]);
		}
	}
	close(sv[1]);
	close(sv2[1]);
	close(sv2[0]);
	close(sv3[1]);
	close(fd);
	close(srv.aspace_fd);
	upcie_server_term(&srv);
	dmamem_heap_term(&heap);
	dmamem_destroy(&dmem);
	return ret;
}

/** Where aspace_attach_own() puts an attachment; 0 for an address space of its own */
static uint8_t g_shared_aspace;

/**
 * Put the attachment in g_shared_aspace, or in an address space added for it,
 * as a GPU context per client
 */
static int
aspace_attach_own(void *UPCIE_UNUSED(arg), struct upcie_server_conn *conn, uint32_t dev_index,
		  uint8_t UPCIE_UNUSED(arrangement))
{
	uint8_t aspace = g_shared_aspace;
	int err = 0;

	if (!aspace) {
		err = upcie_server_aspace_add(g_aspace_srv, UPCIE_IPC_ASPACE_KIND_DEVICE,
					      UPCIE_IPC_IOVA_POLICY_VA, 0, 0, &aspace);
	}

	return err ? err : upcie_server_conn_aspace(g_aspace_srv, conn, dev_index, aspace);
}

/** The device whose detach aspace_detach_own() removes the address space of */
static uint32_t g_detach_dev;

/**
 * Remove the address space of the attachment to device g_detach_dev, whose
 * errno fails the detach
 */
static int
aspace_detach_own(void *UPCIE_UNUSED(arg), struct upcie_server_conn *conn, uint32_t dev_index)
{
	// As a domain that reclaims on deleting the client's queues; ends no client
	if (upcie_server_reclaim(g_aspace_srv)) {
		return -EFAULT;
	}

	return (dev_index != g_detach_dev)
		       ? 0
		       : upcie_server_aspace_remove(g_aspace_srv, conn->aspaces[dev_index]);
}

/** Stop only the client's use of the device */
static int
aspace_stop_client(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn),
		   uint32_t UPCIE_UNUSED(dev_index))
{
	return 0;
}

/**
 * Reclaim the kept clients, as on deleting a queue, then fail the detach;
 * -EFAULT when the detach is no longer recorded after the reclaim
 */
static int
aspace_detach_reclaim(void *UPCIE_UNUSED(arg), struct upcie_server_conn *conn,
		      uint32_t UPCIE_UNUSED(dev_index))
{
	upcie_server_reclaim(g_aspace_srv);

	return (g_aspace_srv->detaching == conn) ? -EIO : -EFAULT;
}

/**
 * The domain's detach removes the address space that the domain's attach gave
 * the attachment. While a mapping of the client or of another client, another
 * client's attachment, that of a client kept for a held region included, the
 * client's attachment to another device, or a device is in it, the removal
 * fails, the detach fails with it, and the attachment stays in the address
 * space. A detach that reclaims another client, whose released removes the
 * address space, and then fails leaves the address space in place. Outside
 * detach, the attachment counts again
 */
static int
test_an_attachment_s_address_space_ends_with_it(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_attach attach = {0};
	struct upcie_ipc_dma_map map = {.flags = UPCIE_IPC_DMA_MAP_FLAG_READ,
					.address = 0x40000000,
					.size = 4096,
					.page_size = 4096,
					.argsz = sizeof(map) - sizeof(map.hdr)};
	struct upcie_ipc_dma_unmap unmap = {.argsz = sizeof(unmap) - sizeof(unmap.hdr)};
	struct upcie_ipc_hdr detach;
	struct upcie_server_conn *a, *b, *c;
	struct upcie_server_map *held = NULL;
	int sv[2] = {-1, -1}, sv2[2] = {-1, -1}, sv3[2] = {-1, -1}, fd, n, ret = -1;
	uint64_t iova;
	uint8_t own;

	fd = memfd_create("upcie-test-detach", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv3) || upcie_server_adopt(&srv, sv[0]) ||
	    upcie_server_adopt(&srv, sv2[0]) || upcie_server_adopt(&srv, sv3[0])) {
		return -1;
	}
	a = &srv.conns[0];
	b = &srv.conns[1];
	c = &srv.conns[2];
	g_aspace_srv = &srv;
	g_shared_aspace = 0;
	g_detach_dev = 0;
	srv.ndevs = 2;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain.attach = aspace_attach_own;
	srv.domain.detach = aspace_detach_own;
	srv.domain.stop = aspace_stop_client;

	if ((conn_attach(&srv, a, 0, &attach) < 0) || !attach.aspace ||
	    (conn_cmd(&srv, a, &map.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(map), 0, fd) < 0)) {
		printf("# FAILED: attach in an address space of its own, and map\n");
		goto out;
	}
	own = attach.aspace;
	n = conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), 0, -1);
	if ((n != -EBUSY) || !(a->devs & 1) || (a->aspaces[0] != own) || !srv.aspaces[own].kind) {
		printf("# FAILED: detach with a mapping in the address space; n(%d)\n", n);
		goto out;
	}
	unmap.region = map.region;
	if ((conn_cmd(&srv, a, &unmap.hdr, UPCIE_IPC_OP_DMA_UNMAP, sizeof(unmap), 0, -1) < 0) ||
	    (upcie_server_aspace_remove(&srv, own) != -EBUSY)) {
		printf("# FAILED: unmap, and the attachment outside detach keeps the address "
		       "space\n");
		goto out;
	}

	// One at a time: another client's attachment, another client's mapping
	// after it detached, device 0 itself, the attachment to device 1, and the
	// attachment of a client kept for a held region
	g_shared_aspace = own;
	for (int other = 0; other < 5; ++other) {
		const char *what[] = {"another client", "another client's mapping", "device 0",
				      "device 1", "a kept client"};

		switch (other) {
		case 0:
			n = conn_attach(&srv, b, 0, &attach);
			break;
		case 1:
			// b's detach removes nothing, and b's mapping stays
			g_detach_dev = UINT32_MAX;
			n = conn_cmd(&srv, b, &map.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(map), 0, fd);
			if (n >= 0) {
				n = conn_cmd(&srv, b, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach),
					     0, -1);
			}
			g_detach_dev = 0;
			break;
		case 2:
			n = upcie_server_dev_aspace(&srv, 0, own);
			break;
		case 3:
			n = conn_attach(&srv, a, 1, &attach);
			break;
		default:
			// c's device stops, and c's mapping is unmapped
			n = conn_attach(&srv, c, 0, &attach);
			if (n >= 0) {
				n = conn_cmd(&srv, c, &map.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(map),
					     0, fd);
			}
			if ((n >= 0) &&
			    upcie_server_region_get(c,
						    &(struct upcie_ipc_ring_buf){
							    .region = map.region, .nbytes = 4096},
						    UPCIE_IPC_DMA_MAP_FLAG_READ, &iova, &held)) {
				n = -1;
			}
			if (n >= 0) {
				upcie_server_release(&srv, c);
				n = c->kept ? 0 : -1;
			}
			break;
		}
		if ((n < 0) || ((other == 0 || other >= 3) && (attach.aspace != own))) {
			printf("# FAILED: put %s in the address space; n(%d)\n", what[other], n);
			goto out;
		}
		n = conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), 0, -1);
		if ((n != -EBUSY) || !(a->devs & 1) || (a->aspaces[0] != own) ||
		    !srv.aspaces[own].kind) {
			printf("# FAILED: detach with %s in the address space; n(%d)\n",
			       what[other], n);
			goto out;
		}
		n = 0;
		switch (other) {
		case 0:
			break;
		case 1:
			upcie_server_release(&srv, b);
			break;
		case 2:
			n = upcie_server_dev_aspace(&srv, 0, 0);
			break;
		case 3:
			n = conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), 1, -1);
			break;
		default:
			upcie_server_region_put(held);
			srv.domain.detach = aspace_detach_reclaim;
			srv.domain.released = aspace_released;
			n = conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), 0, -1);
			srv.domain.detach = aspace_detach_own;
			srv.domain.released = NULL;
			if ((n != -EIO) || c->maps || !(a->devs & 1) || !srv.aspaces[own].kind) {
				printf("# FAILED: a detach that reclaims a kept client and fails; "
				       "n(%d) kind(%u)\n",
				       n, srv.aspaces[own].kind);
				goto out;
			}
			n = 0;
			break;
		}
		if (n < 0) {
			printf("# FAILED: take %s out of the address space; n(%d)\n", what[other],
			       n);
			goto out;
		}
	}

	n = conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), 0, -1);
	if ((n < 0) || (a->devs & 1) || (a->aspaces[0] != UPCIE_SERVER_ASPACE_NONE) ||
	    srv.aspaces[own].kind) {
		printf("# FAILED: detach removes the address space; n(%d) kind(%u)\n", n,
		       srv.aspaces[own].kind);
		goto out;
	}

	// Outside detach, the attachment counts again, and a detach ends only
	// the attachment to its own device
	g_shared_aspace = 0;
	if ((conn_attach(&srv, a, 0, &attach) < 0) || !attach.aspace ||
	    (upcie_server_aspace_remove(&srv, attach.aspace) != -EBUSY)) {
		printf("# FAILED: attach again, and the attachment outside detach\n");
		goto out;
	}
	own = attach.aspace;
	// The attachment to a lower device counts in the detach from a higher one
	g_shared_aspace = own;
	g_detach_dev = 1;
	if ((conn_attach(&srv, a, 1, &attach) < 0) || (attach.aspace != own)) {
		printf("# FAILED: attach device 1 in the address space of device 0\n");
		goto out;
	}
	n = conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), 1, -1);
	if ((n != -EBUSY) || !(a->devs & 2) || !srv.aspaces[own].kind) {
		printf("# FAILED: detach from device 1 with device 0 in the address space; "
		       "n(%d)\n",
		       n);
		goto out;
	}
	g_detach_dev = UINT32_MAX;
	n = conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), 1, -1);
	g_shared_aspace = 0;
	if ((n < 0) || (a->devs & 2) || !srv.aspaces[own].kind) {
		printf("# FAILED: detach from device 1, which leaves the address space; "
		       "n(%d)\n",
		       n);
		goto out;
	}
	if ((conn_attach(&srv, a, 1, &attach) < 0) || !attach.aspace || (attach.aspace == own)) {
		printf("# FAILED: attach device 1 in an address space of its own\n");
		goto out;
	}
	g_detach_dev = 1;
	n = conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), 1, -1);
	if ((n < 0) || srv.aspaces[attach.aspace].kind || !(a->devs & 1) ||
	    (a->aspaces[0] != own) || !srv.aspaces[own].kind) {
		printf("# FAILED: detach from device 1 removes its address space; n(%d)\n", n);
		goto out;
	}
	ret = 0;
out:
	for (int c = 0; c < UPCIE_SERVER_CONNS_MAX; ++c) {
		if (srv.conns[c].sock >= 0) {
			upcie_server_release(&srv, &srv.conns[c]);
		}
	}
	close(sv[1]);
	close(sv2[1]);
	close(sv3[1]);
	close(fd);
	upcie_server_term(&srv);
	return ret;
}

/** Put a client's attachment to device 1 in the address space g_reach_aspace */
static uint8_t g_reach_aspace;

static int
reach_attach(void *UPCIE_UNUSED(arg), struct upcie_server_conn *conn, uint32_t dev_index,
	     uint8_t UPCIE_UNUSED(arrangement))
{
	if (dev_index == 4) {
		upcie_server_conn_aspace(g_aspace_srv, conn, 4, g_reach_aspace);
		return -EPERM;
	}

	return (dev_index == 1) ? upcie_server_conn_aspace(g_aspace_srv, conn, 1, g_reach_aspace)
				: 0;
}

/**
 * upcie_server_region_get_dev() gives a device only the regions that the
 * client's attachment to it reaches: a mapping, a reported mapping and memory
 * the domain entered in the attachment's address space, which devices sharing
 * it reach too, and the heap in every address space that holds it. Device 0
 * and device 2 share address space 0, the client's attachment to device 1 is
 * in an address space of the device's own, and device 3 is in one that holds
 * the heap. The domain refuses the attachment to device 4 after putting it in
 * device 1's address space. A device that the client is not attached to, or
 * has detached from, reaches none
 */
static int
test_a_region_reaches_only_its_address_space(void)
{
	static struct upcie_server srv;
	static struct dmamem dmem;
	static struct dmamem_heap heap;
	struct upcie_ipc_attach attach = {0};
	struct upcie_server_conn *a;
	struct upcie_server_map *held;
	struct upcie_ipc_dma_map m0 = {.flags = UPCIE_IPC_DMA_MAP_FLAG_READ,
				       .address = 0x40000000,
				       .size = 4096,
				       .page_size = 4096,
				       .argsz = sizeof(m0) - sizeof(m0.hdr)};
	struct upcie_ipc_dma_map m1 = m0;
	struct upcie_ipc_map_report r0 = {
		.kind = UPCIE_IPC_MAP_KIND_HOST, .iova = 0x50000000, .nbytes = 4096};
	struct upcie_ipc_heap_alloc h = {.nbytes = 4096};
	uint64_t e1 = 0, iova;
	uint8_t heaped = 0;
	int sv[2] = {-1, -1}, fd, ret = -1;

	fd = memfd_create("upcie-test-reach", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0]) ||
	    dmamem_from_memfd(&dmem, NULL, SERVER_HEAP_NBYTES, 4096) ||
	    dmamem_heap_init(&heap, &dmem, 4096)) {
		return -1;
	}
	a = &srv.conns[0];
	a->fds_max = UPCIE_IPC_FDS_MAX;
	g_aspace_srv = &srv;
	srv.heap = &heap;
	srv.ndevs = 5;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.aspace_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain.attach = reach_attach;
	if (upcie_server_aspace_add(&srv, UPCIE_IPC_ASPACE_KIND_DEVICE, UPCIE_IPC_IOVA_POLICY_VA,
				    0, 0, &g_reach_aspace) ||
	    upcie_server_aspace_add(&srv, UPCIE_IPC_ASPACE_KIND_IOMMUFD, UPCIE_IPC_IOVA_POLICY_VA,
				    7, UPCIE_SERVER_ASPACE_HEAP, &heaped) ||
	    upcie_server_dev_aspace(&srv, 3, heaped)) {
		printf("# FAILED: adding address spaces\n");
		goto out;
	}
	for (uint16_t d = 0; d < 4; ++d) {
		if (conn_attach(&srv, a, d, &attach) < 0) {
			printf("# FAILED: attach to device %u\n", d);
			goto out;
		}
	}
	if (conn_attach(&srv, a, 4, &attach) != -EPERM) {
		printf("# FAILED: the domain refuses the attachment to device 4\n");
		goto out;
	}
	if ((a->aspaces[1] != g_reach_aspace) || srv.devs[1].status.aspace) {
		printf("# FAILED: device 1's attachment is not in an address space of its own\n");
		goto out;
	}
	if ((conn_cmd(&srv, a, &m0.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(m0), 0, fd) < 0) ||
	    (conn_cmd(&srv, a, &m1.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(m1), 1, fd) < 0) ||
	    (conn_cmd(&srv, a, &r0.hdr, UPCIE_IPC_OP_MAP_REPORT, sizeof(r0), 0, -1) < 0) ||
	    (conn_cmd(&srv, a, &h.hdr, UPCIE_IPC_OP_HEAP_ALLOC, sizeof(h), 0, -1) < 0) ||
	    upcie_server_region_enter(&srv, a, g_reach_aspace, 0x60000000, 4096,
				      UPCIE_IPC_DMA_MAP_NO_DESC, UPCIE_IPC_DMA_MAP_FLAG_READ,
				      &e1)) {
		printf("# FAILED: map, report, allocate from the heap, and enter\n");
		goto out;
	}

	{
		const struct {
			uint64_t region;
			int err[4];
		} cases[] = {
			{m0.region, {0, -EXDEV, 0, -EXDEV}},
			{m1.region, {-EXDEV, 0, -EXDEV, -EXDEV}},
			{r0.region, {0, -EXDEV, 0, -EXDEV}},
			{h.region, {0, -EXDEV, 0, 0}},
			{e1, {-EXDEV, 0, -EXDEV, -EXDEV}},
		};
		const uint32_t unattached[] = {4, 10, UPCIE_SERVER_DEVS_MAX - 1,
					       UPCIE_SERVER_DEVS_MAX};

		for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); ++i) {
			const struct upcie_ipc_ring_buf buf = {.region = cases[i].region,
							       .nbytes = 4096};

			for (uint32_t d = 0; d < 4; ++d) {
				int err = upcie_server_region_get_dev(&srv, a, d, &buf,
								      UPCIE_IPC_DMA_MAP_FLAG_READ,
								      &iova, &held);

				if (!err) {
					upcie_server_region_put(held);
				}
				if (err != cases[i].err[d]) {
					printf("# FAILED: case %zu, device %u; err(%d)\n", i, d,
					       err);
					goto out;
				}
			}
			for (size_t n = 0; n < sizeof(unattached) / sizeof(*unattached); ++n) {
				if (upcie_server_region_get_dev(&srv, a, unattached[n], &buf,
								UPCIE_IPC_DMA_MAP_FLAG_READ, &iova,
								&held) != -EXDEV) {
					printf("# FAILED: case %zu, device index %u\n", i,
					       unattached[n]);
					goto out;
				}
			}
		}
		for (uint16_t d = 1; d <= 2; ++d) {
			struct upcie_ipc_hdr detach = {0};

			if (conn_cmd(&srv, a, &detach, UPCIE_IPC_OP_DETACH, sizeof(detach), d,
				     -1) < 0) {
				printf("# FAILED: detach from device %u\n", d);
				goto out;
			}
		}
		for (size_t i = 0; i < sizeof(cases) / sizeof(*cases); ++i) {
			const struct upcie_ipc_ring_buf buf = {.region = cases[i].region,
							       .nbytes = 4096};

			for (uint32_t d = 1; d <= 2; ++d) {
				if (upcie_server_region_get_dev(&srv, a, d, &buf,
								UPCIE_IPC_DMA_MAP_FLAG_READ, &iova,
								&held) != -EXDEV) {
					printf("# FAILED: case %zu, detached device %u\n", i, d);
					goto out;
				}
			}
		}
	}
	// A refusal holds nothing, and upcie_server_region_get() checks no device
	for (uint32_t i = 0; i < a->maps_hi; ++i) {
		if (a->maps[i].region_state & UPCIE_SERVER_REGION_HELD_MASK) {
			printf("# FAILED: region %u is held\n", i);
			goto out;
		}
	}
	{
		const struct upcie_ipc_ring_buf buf = {.region = m1.region, .nbytes = 4096};

		if (upcie_server_region_get(a, &buf, UPCIE_IPC_DMA_MAP_FLAG_READ, &iova, &held)) {
			printf("# FAILED: upcie_server_region_get()\n");
			goto out;
		}
		upcie_server_region_put(held);
	}
	ret = 0;
out:
	if (a->sock >= 0) {
		upcie_server_release(&srv, a);
	}
	close(sv[1]);
	close(fd);
	close(srv.aspace_fd);
	upcie_server_term(&srv);
	dmamem_heap_term(&heap);
	dmamem_destroy(&dmem);
	return ret;
}

static int
early_open(void *UPCIE_UNUSED(arg), struct upcie_server_channel *UPCIE_UNUSED(ch),
	   struct upcie_ipc_channel_info *UPCIE_UNUSED(msg), size_t UPCIE_UNUSED(room))
{
	return 0;
}

static int
early_close(void *UPCIE_UNUSED(arg), struct upcie_server_channel *UPCIE_UNUSED(ch))
{
	return 0;
}

static int
early_release(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn))
{
	return 0;
}

/**
 * A domain that releases a client while a request holds one of its regions
 * breaks its contract; the base keeps the mapping and the channel, and the
 * late put and completion land in memory that is still theirs, not in the
 * next client's
 */
static int
test_a_late_put_outlives_the_client(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_channel_info cmd = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_CREATE}};
	struct upcie_server_channel *ch = NULL;
	struct cpl cpl = {.hdr = {.tag = 7}};
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	const struct upcie_ipc_ring_buf buf = {.offset = 0, .nbytes = 512};
	struct upcie_ipc_ring_buf named = buf;
	struct upcie_server_conn *conn, *next;
	struct upcie_server_map *map, *held = NULL;
	uint64_t iova;
	int sv[2], sv2[2], ret = -1;

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.ops.dma_unmap = failing_dma_unmap;
	g_failed_unmaps = 0;
	srv.domain = (struct upcie_server_domain){
		.release = early_release,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = early_close,
	};
	conn = &srv.conns[0];
	conn->fds_max = UPCIE_IPC_FDS_MAX;
	if (upcie_server_channel_create(&srv, conn, &cmd, sizeof(cmd), reply_fds, &reply_nfds) <
	    0) {
		goto out;
	}
	ch = conn->channels[0];
	map = upcie_server_map_add(conn, UPCIE_IPC_MAP_KIND_HOST_FD, 0x100000, 4096);
	if (!map) {
		goto out;
	}
	named.region = upcie_server_region_set(conn, map, UPCIE_IPC_DMA_MAP_FLAG_WRITE);
	if (upcie_server_region_get(conn, &named, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova, &held) ||
	    (held != map)) {
		printf("# FAILED: get\n");
		goto out;
	}

	upcie_server_release(&srv, conn);
	if ((conn->sock != -1) || !conn->kept || g_failed_unmaps || !map->used) {
		printf("# FAILED: the connection was not ended, or its slot or mapping not "
		       "kept\n");
		goto out;
	}
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) || upcie_server_adopt(&srv, sv2[0])) {
		goto out;
	}
	next = &srv.conns[1];
	map = upcie_server_map_add(next, UPCIE_IPC_MAP_KIND_HOST_FD, 0xdead0000, 4096);
	if ((next->sock != sv2[0]) || !map ||
	    (upcie_server_region_set(next, map, UPCIE_IPC_DMA_MAP_FLAG_WRITE) != named.region)) {
		printf("# FAILED: the next client's slot or handle\n");
		goto out;
	}
	ch->inflight = 1;
	upcie_server_region_put(held);
	upcie_server_channel_complete(ch, &cpl);
	upcie_server_channel_publish(ch);
	if ((__atomic_load_n(&held->region_state, __ATOMIC_ACQUIRE) &
	     UPCIE_SERVER_REGION_HELD_MASK) ||
	    (held->status.iova != 0x100000) || (ch->conn != conn) || (ch->cq->prod.tail != 1)) {
		printf("# FAILED: the put or the completion reached the wrong memory\n");
		goto out;
	}
	// A later request of the kept channel, with the same handle as the next
	// client's mapping
	if (upcie_server_region_get(ch->conn, &named, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova,
				    &held) != -ESTALE) {
		printf("# FAILED: a later request of the departed client's channel\n");
		goto out;
	}
	// A second put of the one hold takes nothing from the state
	{
		uint64_t state = __atomic_load_n(&held->region_state, __ATOMIC_ACQUIRE);

		upcie_server_region_put(held);
		if (__atomic_load_n(&held->region_state, __ATOMIC_ACQUIRE) != state) {
			printf("# FAILED: a put without a hold changed the state\n");
			goto out;
		}
	}
	// The domain let go of the memory: the rest of the release follows
	if ((upcie_server_reclaim(&srv) != 1) || conn->kept || conn->maps ||
	    (g_failed_unmaps != 1) || (upcie_server_reclaim(&srv) != 0)) {
		printf("# FAILED: reclaim; kept(%d) unmaps(%u)\n", conn->kept, g_failed_unmaps);
		goto out;
	}
	ch = NULL;
	close(sv2[1]);
	ret = 0;
out:
	close(sv[1]);
	upcie_server_term(&srv);
	// What the base kept for the late put and completion
	if (srv.conns[0].kept) {
		free(srv.conns[0].maps);
		if (ch) {
			munmap(ch->mem, ch->mem_nbytes);
			if (ch->memfd >= 0) {
				close(ch->memfd);
			}
			free(ch);
		}
	}
	return ret;
}

static int g_kept_release_err; ///< What kept_release() returns

static int
kept_release(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn))
{
	return g_kept_release_err;
}

/**
 * A client whose release failed, and whose device could not be stopped, with a
 * channel and a mapping in an address space that the domain gave the
 * attachment, is stranded while the device is present, and its slot is not
 * given to another client. Two clients in higher slots, stranded on another
 * device, are both ended by one upcie_server_reclaim() once that device is
 * removed, past the stranded client. Once device 0 is removed,
 * upcie_server_reclaim() ends the first client: its channel and region table
 * are freed, its mapping is unmapped, and released removes the address space. A
 * new client then takes the slot, and a later upcie_server_reclaim() leaves it
 * as it is
 */
static int
test_a_stranded_client_ends_once_its_device_is_removed(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_channel_info cmd = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_CREATE}};
	struct upcie_ipc_channel_info cmd2 = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_CREATE}};
	struct upcie_ipc_dma_map map = {.flags = UPCIE_IPC_DMA_MAP_FLAG_READ,
					.address = 0x40000000,
					.size = 4096,
					.page_size = 4096,
					.argsz = sizeof(map) - sizeof(map.hdr)};
	struct upcie_ipc_attach attach = {0}, attach2 = {0};
	struct upcie_server_conn *a;
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0, unmaps;
	int sv[2] = {-1, -1}, sv2[2] = {-1, -1}, sv3[2] = {-1, -1}, sv4[2] = {-1, -1};
	int fd, n, ret = -1;
	uint8_t own;

	fd = memfd_create("upcie-test-stranded", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	a = &srv.conns[0];
	a->fds_max = UPCIE_IPC_FDS_MAX;
	g_aspace_srv = &srv;
	g_released = g_aspaces_removed = 0;
	g_kept_release_err = -EIO;
	srv.ndevs = 3;
	// Bus Master Enable cannot be cleared either
	srv.pci_sysfs = "/nonexistent/upcie-test-sysfs";
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain = (struct upcie_server_domain){
		.attach = aspace_per_client,
		.release = kept_release,
		.released = aspace_released,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = early_close,
	};
	if ((conn_attach(&srv, a, 0, &attach) < 0) || !attach.aspace ||
	    (conn_cmd(&srv, a, &map.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(map), 0, fd) < 0) ||
	    (upcie_server_channel_create(&srv, a, &cmd, sizeof(cmd), reply_fds, &reply_nfds) <
	     0)) {
		printf("# FAILED: attach, map, and create a channel\n");
		goto out;
	}
	for (uint32_t i = 0; i < reply_nfds; ++i) {
		close(reply_fds[i]);
	}
	own = attach.aspace;
	upcie_server_release(&srv, a);
	pthread_mutex_lock(&g_dom.lock);
	unmaps = g_dom.counts.unmaps;
	pthread_mutex_unlock(&g_dom.lock);
	n = upcie_server_reclaim(&srv);
	if (n || !a->kept || !a->stranded || !a->channels[0] || !a->maps || g_released) {
		printf("# FAILED: the reclaim with the device present; n(%d) stranded(%d)\n", n,
		       a->stranded);
		goto out;
	}
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) || upcie_server_adopt(&srv, sv2[0]) ||
	    (srv.conns[1].sock != sv2[0])) {
		printf("# FAILED: a new client takes another slot than the stranded one\n");
		goto out;
	}
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv4) || upcie_server_adopt(&srv, sv4[0]) ||
	    (srv.conns[2].sock != sv4[0]) || (conn_attach(&srv, &srv.conns[1], 2, &attach2) < 0) ||
	    (conn_attach(&srv, &srv.conns[2], 2, &attach2) < 0)) {
		printf("# FAILED: two more clients attach to device 2\n");
		goto out;
	}
	upcie_server_release(&srv, &srv.conns[1]);
	upcie_server_release(&srv, &srv.conns[2]);
	upcie_server_dev_remove(&srv, 2);
	n = upcie_server_reclaim(&srv);
	if ((n != 2) || srv.conns[1].kept || srv.conns[1].maps || srv.conns[2].kept ||
	    srv.conns[2].maps || !a->stranded || !a->maps) {
		printf("# FAILED: the reclaim past a stranded client; n(%d) kept(%d %d)\n", n,
		       srv.conns[1].kept, srv.conns[2].kept);
		goto out;
	}
	g_released = 0;
	upcie_server_dev_remove(&srv, 0);
	n = upcie_server_reclaim(&srv);
	pthread_mutex_lock(&g_dom.lock);
	unmaps = g_dom.counts.unmaps - unmaps;
	pthread_mutex_unlock(&g_dom.lock);
	if ((n != 1) || a->kept || a->stranded || a->channels[0] || a->maps || (unmaps != 1) ||
	    (g_released != 1) || (g_aspaces_removed != 1) || srv.aspaces[own].kind ||
	    upcie_server_dev_held(&srv, 0)) {
		printf("# FAILED: the reclaim with the device removed; n(%d) unmaps(%u) "
		       "released(%u) removed(%u)\n",
		       n, unmaps, g_released, g_aspaces_removed);
		goto out;
	}
	reply_nfds = 0;
	g_kept_release_err = 0;
	memset(&attach, 0, sizeof(attach));
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv3) || upcie_server_adopt(&srv, sv3[0]) ||
	    (a->sock != sv3[0])) {
		printf("# FAILED: a new client takes the slot\n");
		goto out;
	}
	a->fds_max = UPCIE_IPC_FDS_MAX;
	if ((conn_attach(&srv, a, 1, &attach) < 0) ||
	    (upcie_server_channel_create(&srv, a, &cmd2, sizeof(cmd2), reply_fds, &reply_nfds) <
	     0)) {
		printf("# FAILED: attach the new client, and create a channel\n");
		goto out;
	}
	for (uint32_t i = 0; i < reply_nfds; ++i) {
		close(reply_fds[i]);
	}
	n = upcie_server_reclaim(&srv);
	if (n || (a->sock != sv3[0]) || !a->channels[0] || !a->maps || a->kept) {
		printf("# FAILED: the reclaim with the slot taken; n(%d)\n", n);
		goto out;
	}
	ret = 0;
out:
	close(sv[1]);
	if (sv2[1] >= 0) {
		close(sv2[1]);
	}
	if (sv3[1] >= 0) {
		close(sv3[1]);
	}
	if (sv4[1] >= 0) {
		close(sv4[1]);
	}
	close(fd);
	upcie_server_term(&srv);
	return ret;
}

/**
 * The end of the server and a client kept by its release, whose devices could
 * not be stopped, with a channel and a mapping in an address space that the
 * domain gave the attachment. A client whose release failed is released: its
 * channel and region table are freed, its mapping is left in place, and
 * released removes the address space. A client kept for a region held, whose
 * hold is put or not, stays as it is: its channel, its region table and its
 * address space stay, and released is not called. A client that
 * upcie_server_reclaim() ended before is not there to end
 */
static int
test_a_kept_client_at_the_end_of_the_server(void)
{
	static struct upcie_server srv;

	for (int kind = 0; kind < 4; ++kind) {
		const int stranded = (kind == 0), put = (kind >= 2), reclaim = (kind == 3);
		const int left = !stranded && !reclaim;
		struct upcie_ipc_channel_info cmd = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_CREATE}};
		struct upcie_ipc_dma_map map = {.flags = UPCIE_IPC_DMA_MAP_FLAG_READ,
						.address = 0x40000000,
						.size = 4096,
						.page_size = 4096,
						.argsz = sizeof(map) - sizeof(map.hdr)};
		struct upcie_ipc_attach attach = {0};
		struct upcie_server_map *hold = NULL;
		struct upcie_server_channel *ch;
		struct upcie_server_conn *a;
		int reply_fds[UPCIE_IPC_FDS_MAX];
		uint32_t reply_nfds = 0, unmaps;
		int sv[2], fd, ended, err = 0;
		uint64_t iova;
		uint8_t own;

		fd = memfd_create("upcie-test-kept", MFD_CLOEXEC);
		if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv) ||
		    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
		    upcie_server_adopt(&srv, sv[0])) {
			return -1;
		}
		a = &srv.conns[0];
		a->fds_max = UPCIE_IPC_FDS_MAX;
		g_aspace_srv = &srv;
		g_released = g_aspaces_removed = 0;
		g_kept_release_err = stranded ? -EIO : 0;
		srv.ndevs = 1;
		// Bus Master Enable cannot be cleared, so the device is not stopped
		srv.pci_sysfs = "/nonexistent/upcie-test-sysfs";
		srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
		srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
		srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
							   .dma_unmap = test_dma_unmap};
		srv.domain = (struct upcie_server_domain){
			.attach = aspace_per_client,
			.release = kept_release,
			.released = aspace_released,
			.sq_slot_nbytes = sizeof(struct req),
			.cq_slot_nbytes = sizeof(struct cpl),
			.channel_open = early_open,
			.channel_close = early_close,
		};
		if ((conn_attach(&srv, a, 0, &attach) < 0) || !attach.aspace ||
		    (conn_cmd(&srv, a, &map.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(map), 0, fd) < 0) ||
		    (upcie_server_channel_create(&srv, a, &cmd, sizeof(cmd), reply_fds,
						 &reply_nfds) < 0)) {
			printf("# FAILED: attach, map, and create a channel\n");
			err = -1;
		}
		for (uint32_t i = 0; i < reply_nfds; ++i) {
			close(reply_fds[i]);
		}
		own = attach.aspace;
		ch = a->channels[0];
		if (!err && !stranded &&
		    upcie_server_region_get(
			    a, &(struct upcie_ipc_ring_buf){.region = map.region, .nbytes = 16},
			    UPCIE_IPC_DMA_MAP_FLAG_READ, &iova, &hold)) {
			printf("# FAILED: hold the mapping\n");
			err = -1;
		}
		if (!err) {
			upcie_server_release(&srv, a);
			if (!a->kept || (a->stranded != stranded) || g_released) {
				printf("# FAILED: kind(%d) the client was not kept\n", kind);
				err = -1;
			}
		}
		if (!err && put) {
			upcie_server_region_put(hold);
		}
		if (!err && reclaim && (upcie_server_reclaim(&srv) != 1)) {
			printf("# FAILED: the reclaim\n");
			err = -1;
		}
		pthread_mutex_lock(&g_dom.lock);
		unmaps = g_dom.counts.unmaps;
		pthread_mutex_unlock(&g_dom.lock);
		close(sv[1]);
		close(fd);
		upcie_server_term(&srv);
		if (err) {
			return -1;
		}
		ended = !a->maps && !a->channels[0] && !a->kept;
		if ((ended == left) || (g_released != (uint32_t)!left) ||
		    (g_aspaces_removed != (uint32_t)!left) || (!srv.aspaces[own].kind != !left) ||
		    (g_dom.counts.unmaps != unmaps)) {
			printf("# FAILED: kind(%d) at the end; ended(%d) released(%u) removed(%u) "
			       "unmaps(%u)\n",
			       kind, ended, g_released, g_aspaces_removed,
			       g_dom.counts.unmaps - unmaps);
			return -1;
		}
		if (left) {
			// upcie_server_term() left the channel and the region table allocated
			upcie_server_channel_free(ch);
			free(a->maps);
		}
	}

	return 0;
}

static int g_term_peer = -1;   ///< The client's end, which term_release() reads
static int g_term_saw_eof;     ///< term_release() found the client's end at its end

static int
term_release(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn))
{
	char byte;

	g_term_saw_eof = recv(g_term_peer, &byte, 1, MSG_DONTWAIT) == 0;
	return 0;
}

struct done_later {
	struct upcie_server *srv;
	struct upcie_server_conn *conn;
	int err;
};

static void *
done_main(void *arg)
{
	struct done_later *d = arg;

	usleep(20000);
	d->err = upcie_server_done(d->srv, d->conn, 0);
	return NULL;
}

/**
 * The server's end shuts down every client's socket before the domain
 * releases the client, so the client fails its work before its queues go. A
 * second client, owed an answer, sees its connection end and not the answer
 */
static int
test_term_tells_clients_before_release(void)
{
	static struct upcie_server srv;
	struct done_later d = {.srv = &srv};
	struct upcie_ipc_hdr hdr;
	pthread_t thr;
	int sv[2], sv2[2];
	ssize_t got;

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0]) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) ||
	    upcie_server_adopt(&srv, sv2[0])) {
		return -1;
	}
	srv.domain.release = term_release;
	g_term_peer = sv[1];
	g_term_saw_eof = 0;
	d.conn = &srv.conns[1];
	d.conn->owed = 1;
	d.conn->owed_cmd = (struct upcie_ipc_hdr){.op = UPCIE_IPC_OP_DEVICE_GET_INFO,
						  .msg_id = 7,
						  .nbytes = sizeof(struct upcie_ipc_hdr)};
	if (pthread_create(&thr, NULL, done_main, &d)) {
		return -1;
	}
	upcie_server_term(&srv);
	pthread_join(thr, NULL);
	got = recv(sv2[1], &hdr, sizeof(hdr), MSG_DONTWAIT);
	close(sv[1]);
	close(sv2[1]);
	if (!g_term_saw_eof) {
		printf("# FAILED: the client was released before it saw the end\n");
		return -1;
	}
	if ((d.err != -EPIPE) || (got != 0)) {
		printf("# FAILED: the owed client; done(%d) recv(%zd)\n", d.err, got);
		return -1;
	}

	return 0;
}

static uint32_t g_stops;      ///< Calls of early_stop()
static int g_stop_err;        ///< What early_stop() returns
static struct upcie_server_map *g_stop_put; ///< A hold early_stop() puts, then reclaims

static int
early_stop(void *arg, struct upcie_server_conn *UPCIE_UNUSED(conn),
	   uint32_t UPCIE_UNUSED(dev_index))
{
	g_stops += 1;
	if (g_stop_put) {
		upcie_server_region_put(g_stop_put);
		g_stop_put = NULL;
		upcie_server_reclaim(arg);
	}
	return g_stop_err;
}

static int
early_reset(void *UPCIE_UNUSED(arg), uint32_t UPCIE_UNUSED(dev_index))
{
	return 0;
}

struct recover_later {
	struct upcie_server *srv;
	int err;
};

static void *
recover_main(void *arg)
{
	struct recover_later *r = arg;

	r->err = upcie_server_dev_recovered(r->srv, 0);
	return NULL;
}

/**
 * A client that goes while the device holds its memory has the device
 * stopped and marked failed, and its memory freed; the device takes no
 * attachment until a reset, and the slot waits for the domain's put. When the
 * stop fails, the memory is kept
 */
static int
test_a_stopped_device_frees_the_memory(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_attach attach = {.hdr = {.op = UPCIE_IPC_OP_ATTACH}};
	struct upcie_ipc_hdr reset = {.op = UPCIE_IPC_OP_DEVICE_RESET};
	const struct upcie_ipc_ring_buf buf = {.offset = 0, .nbytes = 512};
	struct upcie_ipc_ring_buf named = buf;
	struct upcie_server_conn *conn, *other;
	struct upcie_server_map *map, *held = NULL;
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	uint64_t iova;
	int sv[2], sv2[2], ret = -1;

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0]) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) ||
	    upcie_server_adopt(&srv, sv2[0])) {
		return -1;
	}
	srv.ndevs = 1;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.ops.dma_unmap = failing_dma_unmap;
	srv.domain = (struct upcie_server_domain){
		.arg = &srv,
		.release = early_release,
		.stop = early_stop,
		.reset = early_reset,
	};
	g_failed_unmaps = 0;
	g_stops = 0;
	g_stop_err = UPCIE_SERVER_STOPPED;
	conn = &srv.conns[0];
	other = &srv.conns[1];
	conn->devs = 1;
	conn->aspaces[0] = 0;
	map = upcie_server_map_add(conn, UPCIE_IPC_MAP_KIND_HOST_FD, 0x100000, 4096);
	if (!map) {
		goto out;
	}
	named.region = upcie_server_region_set(conn, map, UPCIE_IPC_DMA_MAP_FLAG_WRITE);
	if (upcie_server_region_get(conn, &named, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova, &held)) {
		goto out;
	}
	other->version_done = 1;
	upcie_server_release(&srv, conn);
	if ((g_stops != 1) || (g_failed_unmaps != 1) || map->used || !conn->kept ||
	    !(srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: release; stops(%u) unmaps(%u) used(%d) kept(%d)\n", g_stops,
		       g_failed_unmaps, map->used, conn->kept);
		goto out;
	}
	{
		struct upcie_ipc_device_event ev = {0};

		if ((recv(sv2[1], &ev, sizeof(ev), MSG_DONTWAIT) != sizeof(ev)) ||
		    (ev.hdr.op != UPCIE_IPC_OP_DEVICE_EVENT) ||
		    (ev.event != UPCIE_IPC_DEVICE_EVENT_FAILED)) {
			printf("# FAILED: the other client was not told the device failed\n");
			goto out;
		}
	}
	attach.hdr.nbytes = sizeof(attach);
	if (upcie_server_dispatch(&srv, other, &attach.hdr, NULL, 0, reply_fds, &reply_nfds) !=
	    -EIO) {
		printf("# FAILED: attached to a failed device\n");
		goto out;
	}
	// A failed device resets though another client is attached, by a client
	// that could not attach to it
	srv.conns[2].sock = sv2[1];
	srv.conns[2].devs = 1;
	srv.conns[2].aspaces[0] = 0;
	reset.nbytes = sizeof(reset);
	if ((upcie_server_dispatch(&srv, other, &reset, NULL, 0, reply_fds, &reply_nfds) < 0) ||
	    (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: the reset left the device failed\n");
		goto out;
	}
	if ((upcie_server_dispatch(&srv, other, &attach.hdr, NULL, 0, reply_fds, &reply_nfds) <
	     0) ||
	    !(other->devs & 1)) {
		printf("# FAILED: attach after the reset\n");
		goto out;
	}
	for (uint32_t i = 0; i < reply_nfds; ++i) {
		close(reply_fds[i]);
	}
	reply_nfds = 0;
	// A domain that set the device up again itself
	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	if (upcie_server_dev_recovered(&srv, 0) ||
	    (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED) ||
	    (upcie_server_dev_recovered(&srv, 1) != -ENODEV)) {
		printf("# FAILED: the domain's recovery\n");
		goto out;
	}
	// From a callback, under the base's lock, and from a thread of the
	// domain's, which waits for it
	{
		struct recover_later r = {.srv = &srv};
		pthread_t thread;
		int still_failed;

		srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
		pthread_mutex_lock(&srv.lock);
		r.err = upcie_server_dev_recovered(&srv, 0);
		still_failed = srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED;
		srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
		if (r.err || still_failed || pthread_create(&thread, NULL, recover_main, &r)) {
			pthread_mutex_unlock(&srv.lock);
			printf("# FAILED: recovery under the lock; err(%d)\n", r.err);
			goto out;
		}
		usleep(50000);
		still_failed = srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED;
		pthread_mutex_unlock(&srv.lock);
		pthread_join(thread, NULL);
		if (!still_failed || r.err ||
		    (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
			printf("# FAILED: recovery from another thread; err(%d)\n", r.err);
			goto out;
		}
	}
	srv.conns[2].sock = -1;
	srv.conns[2].devs = 0;
	upcie_server_region_put(held);
	if ((upcie_server_reclaim(&srv) != 1) || conn->kept || conn->maps) {
		printf("# FAILED: reclaim after the stop\n");
		goto out;
	}

	// A domain that aborts only the client's queues: the device goes on
	g_stop_err = 0;
	g_failed_unmaps = 0;
	{
		struct upcie_server_conn *third;
		int sv3[2];

		if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv3) || upcie_server_adopt(&srv, sv3[0])) {
			goto out;
		}
		third = &srv.conns[0];
		third->devs = 1;
		third->aspaces[0] = 0;
		map = upcie_server_map_add(third, UPCIE_IPC_MAP_KIND_HOST_FD, 0x300000, 4096);
		named.region = upcie_server_region_set(third, map, UPCIE_IPC_DMA_MAP_FLAG_WRITE);
		if (upcie_server_region_get(third, &named, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova,
					    &held)) {
			goto out;
		}
		upcie_server_release(&srv, third);
		close(sv3[1]);
		if ((g_failed_unmaps != 1) || map->used ||
		    (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
			printf("# FAILED: a stop of one client's use; unmaps(%u)\n",
			       g_failed_unmaps);
			goto out;
		}
		upcie_server_region_put(held);
		upcie_server_reclaim(&srv);
	}

	// A stop that puts the last hold and reclaims: the release frees the slot
	{
		struct upcie_server_conn *fourth;
		int sv4[2];

		if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv4) || upcie_server_adopt(&srv, sv4[0])) {
			goto out;
		}
		fourth = &srv.conns[0];
		fourth->devs = 1;
		fourth->aspaces[0] = 0;
		map = upcie_server_map_add(fourth, UPCIE_IPC_MAP_KIND_HOST_FD, 0x400000, 4096);
		named.region = upcie_server_region_set(fourth, map, UPCIE_IPC_DMA_MAP_FLAG_WRITE);
		if (upcie_server_region_get(fourth, &named, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova,
					    &g_stop_put)) {
			goto out;
		}
		upcie_server_release(&srv, fourth);
		close(sv4[1]);
		if (fourth->kept || fourth->maps || g_stop_put || upcie_server_reclaim(&srv)) {
			printf("# FAILED: a stop that reclaims; kept(%d)\n", fourth->kept);
			goto out;
		}
	}

	// A domain that cannot stop the device: the base clears Bus Master Enable
	{
		char dir[] = "/tmp/upcie-test-sysfs-XXXXXX", path[256];
		uint8_t config[64] = {0};
		uint16_t command = PCI_COMMAND_MASTER | PCI_COMMAND_MEMORY;
		int fd;

		if (!mkdtemp(dir)) {
			goto out;
		}
		snprintf(srv.devs[0].status.bdf, sizeof(srv.devs[0].status.bdf), "0000:00:01.0");
		snprintf(path, sizeof(path), "%s/0000:00:01.0", dir);
		mkdir(path, 0700);
		snprintf(path, sizeof(path), "%s/0000:00:01.0/config", dir);
		memcpy(&config[PCI_COMMAND], &command, sizeof(command));
		fd = open(path, O_RDWR | O_CREAT, 0600);
		if ((fd < 0) || (write(fd, config, sizeof(config)) != (ssize_t)sizeof(config))) {
			goto out;
		}
		srv.pci_sysfs = dir;
		g_stop_err = -EIO;
		g_failed_unmaps = 0;
		other->devs = 1;
		other->aspaces[0] = 0;
		map = upcie_server_map_add(other, UPCIE_IPC_MAP_KIND_HOST_FD, 0x200000, 4096);
		named.region = upcie_server_region_set(other, map, UPCIE_IPC_DMA_MAP_FLAG_WRITE);
		if (upcie_server_region_get(other, &named, UPCIE_IPC_DMA_MAP_FLAG_WRITE, &iova,
					    &held)) {
			goto out;
		}
		upcie_server_release(&srv, other);
		command = 0;
		if ((pread(fd, &command, sizeof(command), PCI_COMMAND) != sizeof(command)) ||
		    (command != PCI_COMMAND_MEMORY) || (g_failed_unmaps != 1) || map->used ||
		    !(srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
			printf("# FAILED: bus master clear; command(0x%x) unmaps(%u)\n", command,
			       g_failed_unmaps);
			goto out;
		}
		upcie_server_region_put(held);
		upcie_server_reclaim(&srv);
		close(fd);
		unlink(path);
		snprintf(path, sizeof(path), "%s/0000:00:01.0", dir);
		rmdir(path);
		rmdir(dir);
		srv.pci_sysfs = NULL;
	}
	ret = 0;
out:
	close(sv[1]);
	close(sv2[1]);
	upcie_server_term(&srv);
	return ret;
}

struct wait_later {
	struct upcie_ipc_channel *chan;
	uint64_t count; ///< For upcie_ipc_channel_wait_for(), or 0 for upcie_ipc_channel_wait()
	int err;
	int done;
};

static void *
wait_main(void *arg)
{
	struct wait_later *w = arg;

	w->err = w->count ? upcie_ipc_channel_wait_for(w->chan, w->count, 5000)
			  : upcie_ipc_channel_wait(w->chan, 5000);
	__atomic_store_n(&w->done, 1, __ATOMIC_RELEASE);
	return NULL;
}

struct waker {
	int fd;
	int stop;
};

/** Send a wake-up every 50 ms for a second, or until told to stop */
static void *
waker_main(void *arg)
{
	struct waker *w = arg;

	for (int i = 0; (i < 20) && !__atomic_load_n(&w->stop, __ATOMIC_ACQUIRE); ++i) {
		ssize_t UPCIE_UNUSED(rc) = send(w->fd, "", 1, MSG_DONTWAIT | MSG_NOSIGNAL);

		usleep(50 * 1000);
	}
	return NULL;
}

static int64_t
now_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/**
 * A wait times out once in all, however often the server wakes the client,
 * and ends when the server shuts down its end of the wake socket
 */
static int
test_a_wait_ends_at_its_deadline_or_the_servers_close(void)
{
	static struct upcie_ring cq __attribute__((aligned(64)));
	struct upcie_ipc_channel chan = {0};
	struct waker w = {0};
	pthread_t thr;
	int64_t t0, took;
	int sv[2], err, ret = -1;

	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv)) {
		return -1;
	}
	chan.cq = &cq;
	chan.wake_fd = sv[1];
	chan.info.cq_nslots = 8;
	w.fd = sv[0];

	if (pthread_create(&thr, NULL, waker_main, &w)) {
		goto out;
	}
	t0 = now_ms();
	err = upcie_ipc_channel_wait(&chan, 200);
	took = now_ms() - t0;
	__atomic_store_n(&w.stop, 1, __ATOMIC_RELEASE);
	pthread_join(thr, NULL);
	if ((err != -ETIMEDOUT) || (took > 600)) {
		printf("# FAILED: woken every 50 ms; err(%d) after %" PRId64 " ms of 200\n", err,
		       took);
		goto out;
	}

	shutdown(sv[0], SHUT_WR);
	err = upcie_ipc_channel_wait(&chan, 200);
	if (err != -ENOTCONN) {
		printf("# FAILED: wait after the server's shutdown; err(%d)\n", err);
		goto out;
	}
	ret = 0;
out:
	close(sv[0]);
	close(sv[1]);
	return ret;
}

struct closer {
	int fd;
	struct upcie_ring *cq;
};

/** Publish one completion, wake the client and shut down, as a server that ends does */
static void *
closer_main(void *arg)
{
	struct closer *c = arg;

	usleep(1000);
	__atomic_store_n(&c->cq->prod.tail, 1, __ATOMIC_RELEASE);
	{
		ssize_t UPCIE_UNUSED(rc) = send(c->fd, "", 1, MSG_NOSIGNAL);
	}
	shutdown(c->fd, SHUT_WR);
	return NULL;
}

/**
 * A wait that the server's close ends returns 0 when the completions it waited for were
 * published before the close
 */
static int
test_a_wait_takes_the_completions_before_the_close(void)
{
	static struct upcie_ring cq __attribute__((aligned(64)));
	int failed = 0;

	for (int i = 0; i < 100; ++i) {
		struct upcie_ipc_channel chan = {0};
		struct closer c = {.cq = &cq};
		pthread_t thr;
		int sv[2], err;

		if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv)) {
			return -1;
		}
		memset(&cq, 0, sizeof(cq));
		chan.cq = &cq;
		chan.wake_fd = sv[1];
		chan.info.cq_nslots = 8;
		c.fd = sv[0];
		if (pthread_create(&thr, NULL, closer_main, &c)) {
			close(sv[0]);
			close(sv[1]);
			return -1;
		}
		err = upcie_ipc_channel_wait(&chan, 5000);
		pthread_join(thr, NULL);
		close(sv[0]);
		close(sv[1]);
		failed += err ? 1 : 0;
	}
	if (failed) {
		printf("# FAILED: %d of 100 waits failed with the completion published\n", failed);
		return -1;
	}

	return 0;
}

enum { RING_NSLOTS = 4, RING_SLOT_NBYTES = 64, RING_ENTRY_SLOTS_MAX = 2 };

/** Both ends of a channel over rings in this process, with no wake socket */
struct ring_pair {
	struct upcie_ring sq __attribute__((aligned(64)));
	struct upcie_ring cq __attribute__((aligned(64)));
	uint8_t sq_slots[RING_NSLOTS * RING_SLOT_NBYTES];
	uint8_t cq_slots[RING_NSLOTS * RING_SLOT_NBYTES];
	struct upcie_ipc_channel chan;
	struct upcie_server_channel ch;
};

static void
ring_pair_init(struct ring_pair *p)
{
	memset(p, 0, sizeof(*p));
	p->chan.sq = &p->sq;
	p->chan.cq = &p->cq;
	p->chan.sq_slots = p->sq_slots;
	p->chan.cq_slots = p->cq_slots;
	p->chan.wake_fd = -1;
	p->chan.info.sq_nslots = RING_NSLOTS;
	p->chan.info.cq_nslots = RING_NSLOTS;
	p->chan.info.sq_slot_nbytes = RING_SLOT_NBYTES;
	p->chan.info.cq_slot_nbytes = RING_SLOT_NBYTES;
	p->chan.info.sq_entry_slots_max = RING_ENTRY_SLOTS_MAX;
	p->ch.sq = &p->sq;
	p->ch.cq = &p->cq;
	p->ch.sq_slots = p->sq_slots;
	p->ch.cq_slots = p->cq_slots;
	p->ch.sq_nslots = RING_NSLOTS;
	p->ch.cq_nslots = RING_NSLOTS;
	p->ch.sq_slot_nbytes = RING_SLOT_NBYTES;
	p->ch.cq_slot_nbytes = RING_SLOT_NBYTES;
	p->ch.sq_entry_slots_max = RING_ENTRY_SLOTS_MAX;
	p->ch.wake_fd = -1;
}

/** Place n one-slot requests tagged first, first + 1, and so on */
static int
ring_pair_place(struct ring_pair *p, uint64_t first, uint32_t n)
{
	static uint8_t reqs[8 * RING_SLOT_NBYTES];

	memset(reqs, 0, sizeof(reqs));
	for (uint32_t i = 0; i < n; ++i) {
		struct upcie_ring_req req = {.tag = first + i, .nslots = 1};

		memcpy(&reqs[i * RING_SLOT_NBYTES], &req, sizeof(req));
	}
	return upcie_ipc_channel_place(&p->chan, reqs, n);
}

/**
 * A client places no more requests than the submission ring has room for, and
 * overwrites none the server has not taken
 */
static int
test_place_stops_at_a_full_ring(void)
{
	static struct ring_pair p;
	struct upcie_ring_req first;
	int n;

	ring_pair_init(&p);
	n = ring_pair_place(&p, 1, RING_NSLOTS + 1);
	memcpy(&first, p.sq_slots, sizeof(first));
	if ((n != RING_NSLOTS) || (first.tag != 1) || (p.sq.prod.tail != RING_NSLOTS)) {
		printf("# FAILED: placed(%d) first tag(%" PRIu64 ") tail(%" PRIu64 ")\n", n,
		       first.tag, p.sq.prod.tail);
		return -1;
	}

	return 0;
}

/**
 * The taker gets -EPROTO for a submission tail more than the ring ahead, a
 * completion head ahead of the completions placed, and a request whose slots
 * run past the submission tail, and takes nothing
 */
static int
test_take_sees_a_client_break_its_rings(void)
{
	static uint8_t entries[RING_NSLOTS * RING_ENTRY_SLOTS_MAX * RING_SLOT_NBYTES];
	static struct ring_pair p;
	struct upcie_ring_req req = {.tag = 1, .nslots = 2};
	int n;

	ring_pair_init(&p);
	if (ring_pair_place(&p, 1, RING_NSLOTS) != RING_NSLOTS) {
		return -1;
	}
	p.sq.prod.tail = RING_NSLOTS + 1;
	n = upcie_server_channel_take(&p.ch, entries, RING_NSLOTS);
	if (n != -EPROTO) {
		printf("# FAILED: a tail the ring and one ahead; take(%d)\n", n);
		return -1;
	}

	ring_pair_init(&p);
	p.cq.cons.head = 1;
	n = upcie_server_channel_take(&p.ch, entries, RING_NSLOTS);
	if (n != -EPROTO) {
		printf("# FAILED: a completion head ahead of the tail; take(%d)\n", n);
		return -1;
	}

	ring_pair_init(&p);
	memcpy(p.sq_slots, &req, sizeof(req));
	p.sq.prod.tail = 1;
	n = upcie_server_channel_take(&p.ch, entries, RING_NSLOTS);
	if ((n != -EPROTO) || p.ch.sq_head || p.sq.cons.head) {
		printf("# FAILED: two slots with one placed; take(%d) head(%" PRIu64 ")\n", n,
		       p.ch.sq_head);
		return -1;
	}

	return 0;
}

/**
 * A taker that holds every credit takes nothing more, and idles with
 * UPCIE_RING_FLAG_NEED_WAKEUP in the completion ring's producer line, though
 * requests wait in the submission ring
 */
static int
test_a_taker_without_credits_asks_for_a_wakeup(void)
{
	static uint8_t entries[RING_NSLOTS * RING_ENTRY_SLOTS_MAX * RING_SLOT_NBYTES];
	static struct ring_pair p;
	int n, idle;

	ring_pair_init(&p);
	p.ch.cq_nslots = 2;
	if (ring_pair_place(&p, 1, 3) != 3) {
		return -1;
	}
	n = upcie_server_channel_take(&p.ch, entries, RING_NSLOTS);
	idle = (n == 2) ? upcie_server_channel_idle(&p.ch) : -1;
	if ((n != 2) || (idle != 1) || !(p.cq.prod.flags & UPCIE_RING_FLAG_NEED_WAKEUP) ||
	    (p.sq.cons.flags & UPCIE_RING_FLAG_NEED_WAKEUP)) {
		printf("# FAILED: take(%d) idle(%d) cq flags(0x%x) sq flags(0x%x)\n", n, idle,
		       p.cq.prod.flags, p.sq.cons.flags);
		return -1;
	}

	return 0;
}

/**
 * A completion ring tail behind the completions taken, or more than the
 * ring's slots ahead of them, is the server's error, and nothing is taken
 */
static int
test_reap_takes_no_more_than_the_ring_holds(void)
{
	static struct upcie_ring cq __attribute__((aligned(64)));
	static uint8_t slots[4 * 16];
	struct upcie_ipc_channel chan = {0};
	uint8_t cpls[8 * 16];
	const struct {
		uint64_t tail;
		int expect;
	} cases[] = {{7, -EPROTO}, {8 + 5, -EPROTO}, {8 + 4, 4}, {8, 0}};

	chan.cq = &cq;
	chan.cq_slots = slots;
	chan.wake_fd = -1;
	chan.info.cq_nslots = 4;
	chan.info.cq_slot_nbytes = 16;

	for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
		int n;

		chan.cq_head = 8;
		__atomic_store_n(&cq.prod.tail, cases[i].tail, __ATOMIC_RELEASE);
		n = upcie_ipc_channel_reap(&chan, cpls, 8);
		if ((n != cases[i].expect) || (chan.cq_head != 8 + (uint64_t)(n > 0 ? n : 0))) {
			printf("# FAILED: tail(%" PRIu64 ") head(8); reap(%d) cq_head(%" PRIu64
			       ")\n",
			       cases[i].tail, n, chan.cq_head);
			return -1;
		}
	}
	return 0;
}

/**
 * Publish one completion and return the wake-ups that reached the client
 */
static int
publish_one(struct upcie_server_channel *ch, int client_fd)
{
	char byte;
	int n = 0;

	ch->cq_tail += 1;
	upcie_server_channel_publish(ch);
	while (recv(client_fd, &byte, 1, MSG_DONTWAIT) == 1) {
		n += 1;
	}
	return n;
}

/**
 * A client that waits for the last of 8 requests in flight is woken once, at
 * the 8th completion, also past 2^32 completions; without
 * UPCIE_RING_FLAG_WAKE_AT, at every completion
 */
static int
test_a_waiting_client_is_woken_once(void)
{
	static struct upcie_ring cq __attribute__((aligned(64)));
	struct upcie_server_channel ch = {0};
	struct upcie_ipc_channel chan = {0};
	struct wait_later w = {.chan = &chan};
	const uint32_t m = 8;
	uint32_t wakes, at;
	pthread_t thr;
	int sv[2], ret = -1;

	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv)) {
		return -1;
	}
	ch.cq = &cq;
	ch.wake_fd = sv[0];
	chan.cq = &cq;
	chan.wake_fd = sv[1];
	chan.info.cq_nslots = m;

	cq.cons.flags = UPCIE_RING_FLAG_NEED_WAKEUP;
	wakes = 0;
	for (uint32_t i = 0; i < m; ++i) {
		wakes += (uint32_t)publish_one(&ch, sv[1]);
	}
	if (wakes != m) {
		printf("# FAILED: without the flag; wakes(%u)\n", wakes);
		goto out;
	}

	ch.cq_tail = UINT32_MAX - 3;
	ch.cq_published = ch.cq_tail;
	cq.cons.wake_at = ch.cq_tail + m;
	cq.cons.flags = UPCIE_RING_FLAG_NEED_WAKEUP | UPCIE_RING_FLAG_WAKE_AT;
	wakes = 0;
	at = 0;
	for (uint32_t i = 1; i <= m; ++i) {
		int n = publish_one(&ch, sv[1]);

		wakes += (uint32_t)n;
		at = (n && !at) ? i : at;
	}
	if ((wakes != 1) || (at != m)) {
		printf("# FAILED: with the flag; wakes(%u) at(%u)\n", wakes, at);
		goto out;
	}

	cq.cons.flags = 0;
	chan.cq_head = ch.cq_tail;
	w.count = chan.cq_head + m;
	if (pthread_create(&thr, NULL, wait_main, &w)) {
		goto out;
	}
	for (int i = 0; (i < 1000) && !(__atomic_load_n(&cq.cons.flags, __ATOMIC_ACQUIRE) &
					UPCIE_RING_FLAG_WAKE_AT);
	     ++i) {
		usleep(1000);
	}
	if (!(cq.cons.flags & UPCIE_RING_FLAG_WAKE_AT) || (cq.cons.wake_at != w.count)) {
		printf("# FAILED: wait_for asked for no threshold; wake_at(%" PRIu64 ")\n",
		       cq.cons.wake_at);
		ch.cq_tail += m;
		upcie_server_channel_publish(&ch);
		pthread_join(thr, NULL);
		goto out;
	}
	for (uint32_t i = 1; i < m; ++i) {
		ch.cq_tail += 1;
		upcie_server_channel_publish(&ch);
	}
	usleep(20000);
	if (__atomic_load_n(&w.done, __ATOMIC_ACQUIRE)) {
		printf("# FAILED: wait_for returned before the last completion\n");
		pthread_join(thr, NULL);
		goto out;
	}
	ch.cq_tail += 1;
	upcie_server_channel_publish(&ch);
	pthread_join(thr, NULL);
	if (w.err || cq.cons.flags) {
		printf("# FAILED: wait_for; err(%d) flags(0x%x)\n", w.err, cq.cons.flags);
		goto out;
	}
	chan.cq_head = ch.cq_tail;

	if ((upcie_ipc_channel_wait_for(&chan, chan.cq_head - 1, 10) != 0) ||
	    (upcie_ipc_channel_wait_for(&chan, chan.cq_head + m + 1, 10) != -EINVAL) ||
	    (upcie_ipc_channel_wait_for(&chan, chan.cq_head + 1, 10) != -ETIMEDOUT) ||
	    cq.cons.flags) {
		printf("# FAILED: wait_for beyond the ring, or a timeout\n");
		goto out;
	}
	ch.cq_tail += m - 1;
	upcie_server_channel_publish(&ch);
	if ((upcie_ipc_channel_wait_for(&chan, chan.cq_head + m, 10) != -ETIMEDOUT) ||
	    (upcie_ipc_channel_wait_for(&chan, chan.cq_head + m - 1, 10) != 0)) {
		printf("# FAILED: wait_for with completions short of the count\n");
		goto out;
	}
	ch.cq_tail += 1;
	upcie_server_channel_publish(&ch);
	chan.cq_head = ch.cq_tail;

	// upcie_ipc_channel_wait() still returns at the first completion
	w = (struct wait_later){.chan = &chan};
	if (pthread_create(&thr, NULL, wait_main, &w)) {
		goto out;
	}
	usleep(20000);
	ch.cq_tail += 1;
	upcie_server_channel_publish(&ch);
	pthread_join(thr, NULL);
	if (w.err) {
		printf("# FAILED: wait; err(%d)\n", w.err);
		goto out;
	}
	ret = 0;
out:
	close(sv[0]);
	close(sv[1]);
	return ret;
}

static int g_release_err; ///< What failing_release() returns

static int
failing_release(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn))
{
	return g_release_err;
}

/**
 * A release that fails, at once or later, has the base stop the client's
 * devices before it frees the client's memory, as a held region does; when
 * the stop fails too, the memory and the slot stay until the server ends, which
 * frees what it kept of the client
 */
static int
test_a_failed_release_stops_the_device(void)
{
	static struct upcie_server srv;
	const struct {
		const char *name;
		int release_err, done_err, stop_err, stops, kept;
	} cases[] = {
		{"a release that succeeds", 0, 0, 0, 0, 0},
		{"a release that fails", -EIO, 0, 0, 1, 0},
		{"a release that fails later", -EINPROGRESS, -EIO, 0, 1, 0},
		{"a release that succeeds later", -EINPROGRESS, 0, 0, 0, 0},
		{"a release and a stop that fail", -EIO, 0, -EIO, 1, 1},
	};
	struct upcie_server_conn *conn = NULL;
	struct upcie_server_map *map;
	int ret = -1;

	if (upcie_server_init(&srv)) {
		return -1;
	}
	srv.ndevs = 1;
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.ops.dma_unmap = failing_dma_unmap;
	srv.pci_sysfs = "/nonexistent/upcie-test-sysfs";
	srv.domain = (struct upcie_server_domain){
		.arg = &srv,
		.release = failing_release,
		.stop = early_stop,
		.reset = early_reset,
	};
	for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
		int sv[2];

		if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
		    upcie_server_adopt(&srv, sv[0])) {
			goto out;
		}
		close(sv[1]);
		conn = NULL;
		for (int c = 0; c < UPCIE_SERVER_CONNS_MAX; ++c) {
			conn = (srv.conns[c].sock == sv[0]) ? &srv.conns[c] : conn;
		}
		conn->devs = 1;
		conn->aspaces[0] = 0;
		map = upcie_server_map_add(conn, UPCIE_IPC_MAP_KIND_HOST_FD, 0x100000, 4096);
		if (!map) {
			goto out;
		}
		g_release_err = cases[i].release_err;
		g_stop_err = cases[i].stop_err;
		g_stops = 0;
		g_failed_unmaps = 0;
		upcie_server_release(&srv, conn);
		if ((cases[i].release_err == -EINPROGRESS) &&
		    upcie_server_done(&srv, conn, cases[i].done_err)) {
			goto out;
		}
		upcie_server_reclaim(&srv);
		if ((g_stops != (uint32_t)cases[i].stops) || (conn->kept != cases[i].kept) ||
		    (g_failed_unmaps != (uint32_t)!cases[i].kept) ||
		    (cases[i].kept && !conn->maps)) {
			printf("# FAILED: %s; stops(%u) kept(%d) unmaps(%u)\n", cases[i].name,
			       g_stops, conn->kept, g_failed_unmaps);
			goto out;
		}
		upcie_server_dev_recovered(&srv, 0);
	}
	// The last case's client stays kept until the server ends
	upcie_server_term(&srv);
	if (conn->maps || conn->kept) {
		printf("# FAILED: the server ended with the kept client's mappings\n");
		return -1;
	}
	return 0;
out:
	upcie_server_term(&srv);
	return ret;
}

/**
 * A TCP socket whose close() waits LINGER_SECONDS, as a peer can send one:
 * its send buffer is full, its peer reads nothing, and it is set to linger
 */
#define LINGER_SECONDS 3

static int
lingering_socket(int *listener, int *accepted)
{
	struct sockaddr_in addr = {.sin_family = AF_INET,
				   .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
	struct linger lg = {.l_onoff = 1, .l_linger = LINGER_SECONDS};
	socklen_t addrlen = sizeof(addr);
	static char buf[65536];
	int rcvbuf = 4096, sock;

	*listener = socket(AF_INET, SOCK_STREAM, 0);
	if ((*listener < 0) ||
	    setsockopt(*listener, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf)) ||
	    bind(*listener, (struct sockaddr *)&addr, sizeof(addr)) || listen(*listener, 1) ||
	    getsockname(*listener, (struct sockaddr *)&addr, &addrlen)) {
		return -1;
	}
	sock = socket(AF_INET, SOCK_STREAM, 0);
	if ((sock < 0) || connect(sock, (struct sockaddr *)&addr, sizeof(addr))) {
		return -1;
	}
	*accepted = accept(*listener, NULL, NULL);
	if ((*accepted < 0) || fcntl(sock, F_SETFL, O_NONBLOCK)) {
		return -1;
	}
	while (write(sock, buf, sizeof(buf)) > 0) {
	}
	if (setsockopt(sock, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg))) {
		return -1;
	}

	return sock;
}

static int g_closed[UPCIE_SERVER_PARKED_MAX];
static uint32_t g_nclosed;
static uint32_t g_close_owners_wrong; ///< Closes whose owner was not the peer's uid

/** The server's fd_close; the test closes them, once it no longer waits */
static void
record_close(void *UPCIE_UNUSED(arg), int fd, uid_t owner)
{
	g_closed[g_nclosed++] = fd;
	g_close_owners_wrong += (owner != getuid()) ? 1 : 0;
}

/** The uid whose closes are at the bound, for full_closes() */
static uid_t g_full_owner = (uid_t)-1;

static int
full_closes(void *UPCIE_UNUSED(arg), uid_t owner)
{
	return owner == g_full_owner;
}

/**
 * The base keeps room for descriptors it may park only when it parks, with
 * fd_close_full, so that a server without it gives channels at the default
 * limit of 1024
 */
static int
test_room_for_parked_descriptors_only_with_fd_close_full(void)
{
	static struct upcie_server srv;
	struct rlimit was, rl;
	int without, with;

	if (upcie_server_init(&srv) || getrlimit(RLIMIT_NOFILE, &was)) {
		return -1;
	}
	rl = was;
	rl.rlim_cur = (was.rlim_max < 1024) ? was.rlim_max : 1024;
	if (setrlimit(RLIMIT_NOFILE, &rl)) {
		upcie_server_term(&srv);
		return -1;
	}
	without = upcie_server_fds_room(&srv);
	srv.fd_close_full = full_closes;
	with = upcie_server_fds_room(&srv);
	setrlimit(RLIMIT_NOFILE, &was);
	upcie_server_term(&srv);
	if (!without || with) {
		printf("# FAILED: room at 1024 without fd_close_full(%d), with it(%d)\n", without,
		       with);
		return -1;
	}
	return 0;
}

/**
 * The base reads no connection whose owner's closes are at the bound, and
 * reads the others; it reads none while what it keeps of owners at their
 * bound could fill with one message
 */
static int
test_an_owner_at_its_close_bound_is_not_read(void)
{
	static struct upcie_server srv;
	struct pollfd pfds[UPCIE_SERVER_POLLFDS_MAX];
	struct upcie_ipc_hdr msg = {.op = UPCIE_IPC_OP_STATUS, .nbytes = sizeof(msg)};
	struct pollfd left;
	int sv[2] = {-1, -1}, sv2[2] = {-1, -1}, n, ret = -1;
	short events[2] = {0, 0};

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0]) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) ||
	    upcie_server_adopt(&srv, sv2[0])) {
		return -1;
	}
	srv.fd_close_full = full_closes;
	srv.conns[1].cred.uid = 4243;
	g_full_owner = 4243;
	n = upcie_server_pollfds(&srv, pfds, UPCIE_SERVER_POLLFDS_MAX);
	for (int i = 0; i < n; ++i) {
		events[0] |= (pfds[i].fd == sv[0]) ? pfds[i].events : 0;
		events[1] |= (pfds[i].fd == sv2[0]) ? pfds[i].events : 0;
	}
	if (!(events[0] & POLLIN) || (events[1] & POLLIN)) {
		printf("# FAILED: polled for reading; 0x%x 0x%x\n", events[0], events[1]);
		goto out;
	}
	if (upcie_ipc_send(sv2[1], &msg, NULL, 0) || upcie_server_step(&srv, sv2[0], POLLIN)) {
		goto out;
	}
	left = (struct pollfd){.fd = sv2[0], .events = POLLIN};
	if ((poll(&left, 1, 0) != 1) || !(left.revents & POLLIN)) {
		printf("# FAILED: the server read an owner at its bound\n");
		goto out;
	}

	g_full_owner = (uid_t)-1;
	srv.nparked = UPCIE_SERVER_PARKED_MAX - UPCIE_SERVER_CONNS_MAX - UPCIE_IPC_RECV_FDS_MAX;
	for (uint32_t i = 0; i < srv.nparked; ++i) {
		srv.parked[i].fd = -1;
	}
	events[0] = 0;
	n = upcie_server_pollfds(&srv, pfds, UPCIE_SERVER_POLLFDS_MAX);
	for (int i = 0; i < n; ++i) {
		events[0] |= (pfds[i].fd == sv[0]) ? pfds[i].events : 0;
	}
	if ((events[0] & POLLIN) || upcie_ipc_send(sv[1], &msg, NULL, 0) ||
	    upcie_server_step(&srv, sv[0], POLLIN)) {
		printf("# FAILED: polled for reading with the parked nearly full; 0x%x\n",
		       events[0]);
		goto out;
	}
	left = (struct pollfd){.fd = sv[0], .events = POLLIN};
	if ((poll(&left, 1, 0) != 1) || !(left.revents & POLLIN)) {
		printf("# FAILED: the server read with the parked nearly full\n");
		goto out;
	}
	srv.nparked -= 1;
	if (upcie_server_step(&srv, sv[0], POLLIN) ||
	    (recv(sv[1], &msg, sizeof(msg), MSG_DONTWAIT) <= 0)) {
		printf("# FAILED: the server did not read with room in the parked\n");
		goto out;
	}
	ret = 0;
out:
	srv.nparked = 0;
	g_full_owner = (uid_t)-1;
	close(sv[1]);
	close(sv2[1]);
	upcie_server_term(&srv);
	return ret;
}

/**
 * What an owner at its close bound closes stays with the base until the owner
 * is below it, and the base accepts no connection while what it keeps could
 * fill
 */
static int
test_the_base_keeps_what_an_owner_at_its_bound_closes(void)
{
	static struct upcie_server srv;
	char path[108];
	struct pollfd pfds[UPCIE_SERVER_POLLFDS_MAX];
	uid_t owner = 4244;
	int sv[2] = {-1, -1}, n, listening, ret = -1;

	g_nclosed = 0;
	g_close_owners_wrong = 0;
	snprintf(path, sizeof(path), "/tmp/upcie-test-parked-%d.sock", (int)getpid());
	if (upcie_server_init(&srv) || upcie_server_listen(&srv, path)) {
		return -1;
	}
	srv.fd_close = record_close;
	srv.fd_close_full = full_closes;
	g_full_owner = owner;
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv)) {
		goto out;
	}
	upcie_server_fd_close(&srv, sv[0], owner);
	sv[0] = -1;
	if (g_nclosed || (srv.nparked != 1)) {
		printf("# FAILED: a close past the bound; nclosed(%u) nparked(%u)\n", g_nclosed,
		       srv.nparked);
		goto out;
	}
	// Fill what the base keeps, up to where accepting would overflow it
	while (upcie_server_parking_room(&srv)) {
		int fd = open("/dev/null", O_RDONLY);

		if (fd < 0) {
			goto out;
		}
		upcie_server_fd_close(&srv, fd, owner);
	}
	n = upcie_server_pollfds(&srv, pfds, UPCIE_SERVER_POLLFDS_MAX);
	listening = 0;
	for (int i = 0; i < n; ++i) {
		listening |= (pfds[i].fd == srv.sock);
	}
	if (listening) {
		printf("# FAILED: the base accepts with %u descriptors kept\n", srv.nparked);
		goto out;
	}
	// The owner's closes are done: the base hands over what it kept
	g_full_owner = (uid_t)-1;
	upcie_server_wake(&srv);
	if (upcie_server_step(&srv, srv.wake[0], POLLIN) || srv.nparked ||
	    !upcie_server_parking_room(&srv)) {
		printf("# FAILED: after the owner's closes; nparked(%u)\n", srv.nparked);
		goto out;
	}
	ret = 0;
out:
	g_full_owner = (uid_t)-1;
	upcie_server_term(&srv);
	if (sv[1] >= 0) {
		close(sv[1]);
	}
	for (uint32_t i = 0; i < g_nclosed; ++i) {
		close(g_closed[i]);
	}
	g_nclosed = 0;
	g_close_owners_wrong = 0;
	return ret;
}

/**
 * Send a message of the given type with nfds descriptors attached, bypassing
 * the cap of upcie_ipc_send(), as a hostile peer would
 */
static int
send_with_fds(int sock, uint32_t type, const int *fds, uint32_t nfds)
{
	char control[CMSG_SPACE(sizeof(int) * UPCIE_IPC_RECV_FDS_MAX)] = {0};
	struct upcie_ipc_hdr msg = {
		.op = UPCIE_IPC_OP_STATUS, .nbytes = sizeof(msg), .flags = type, .nfds = nfds};
	struct iovec iov = {.iov_base = &msg, .iov_len = sizeof(msg)};
	struct msghdr hdr = {.msg_iov = &iov, .msg_iovlen = 1};
	struct cmsghdr *cmsg;

	if (nfds) {
		hdr.msg_control = control;
		hdr.msg_controllen = CMSG_SPACE(sizeof(int) * nfds);
		cmsg = CMSG_FIRSTHDR(&hdr);
		cmsg->cmsg_level = SOL_SOCKET;
		cmsg->cmsg_type = SCM_RIGHTS;
		cmsg->cmsg_len = CMSG_LEN(sizeof(int) * nfds);
		memcpy(CMSG_DATA(cmsg), fds, sizeof(int) * nfds);
	}

	return (sendmsg(sock, &hdr, 0) == (ssize_t)sizeof(msg)) ? 0 : -errno;
}

/**
 * A message with more descriptors than agreed ends the connection unanswered,
 * as one with more than the protocol allows does
 */
static int
test_more_descriptors_than_agreed_end_the_connection(void)
{
	static struct upcie_server srv;
	uint8_t reply[UPCIE_IPC_MSG_NBYTES_BASE];
	struct upcie_server_conn *conn;
	int fds[2] = {-1, -1}, sv[2] = {-1, -1};
	int ret = -1;

	fds[0] = open("/dev/null", O_RDONLY);
	fds[1] = open("/dev/null", O_RDONLY);
	if ((fds[0] < 0) || (fds[1] < 0) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0])) {
		goto out;
	}
	conn = &srv.conns[0];
	conn->version_done = 1;
	conn->fds_max = 1;
	if (send_with_fds(sv[1], UPCIE_IPC_HDR_TYPE_COMMAND, fds, 1)) {
		goto out;
	}
	upcie_server_step(&srv, sv[0], POLLIN);
	if ((conn->sock < 0) || (recv(sv[1], reply, sizeof(reply), MSG_DONTWAIT) <= 0)) {
		printf("# FAILED: a message with the agreed descriptors\n");
		goto out;
	}
	if (send_with_fds(sv[1], UPCIE_IPC_HDR_TYPE_COMMAND, fds, 2)) {
		goto out;
	}
	upcie_server_step(&srv, sv[0], POLLIN);
	if ((conn->sock >= 0) || (recv(sv[1], reply, sizeof(reply), MSG_DONTWAIT) > 0)) {
		printf("# FAILED: a message with more descriptors than agreed\n");
		goto out;
	}
	ret = 0;
out:
	for (int i = 0; i < 2; ++i) {
		if (fds[i] >= 0) {
			close(fds[i]);
		}
	}
	if (sv[1] >= 0) {
		close(sv[1]);
	}
	upcie_server_term(&srv);
	return ret;
}

/**
 * Send cmd on sock, step the server once, and receive its reply into reply
 */
static ssize_t
step_reply(struct upcie_server *srv, int server_end, int sock, const void *cmd, size_t cmd_nbytes,
	   void *reply, size_t reply_nbytes)
{
	if (send(sock, cmd, cmd_nbytes, 0) != (ssize_t)cmd_nbytes) {
		return -1;
	}
	upcie_server_step(srv, server_end, POLLIN);

	return recv(sock, reply, reply_nbytes, MSG_DONTWAIT);
}

/**
 * A failed VERSION carries the server's version and limits, whether the
 * command was short or came after the first
 */
static int
test_a_failed_version_carries_the_servers_limits(void)
{
	static struct upcie_server srv;
	uint8_t reply[UPCIE_IPC_MSG_NBYTES_BASE];
	const struct upcie_ipc_version *got = (void *)reply;
	struct upcie_ipc_version version = {.hdr = {.op = UPCIE_IPC_OP_VERSION,
						    .nbytes = sizeof(version),
						    .flags = UPCIE_IPC_HDR_TYPE_COMMAND},
					    .major = UPCIE_IPC_VERSION_MAJOR,
					    .minor = UPCIE_IPC_VERSION_MINOR,
					    .msg_nbytes_max = UPCIE_IPC_MSG_NBYTES_MAX,
					    .fds_max = UPCIE_IPC_FDS_MAX};
	struct upcie_ipc_hdr hdr = version.hdr;
	int sv[2] = {-1, -1}, ret = -1;
	ssize_t n;

	hdr.nbytes = sizeof(hdr);
	if (upcie_server_init(&srv)) {
		return -1;
	}
	for (int i = 0; i < 2; ++i) {
		const uint32_t want = i ? EPROTO : EINVAL;

		if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
		    upcie_server_adopt(&srv, sv[0])) {
			goto out;
		}
		if (i && (step_reply(&srv, sv[0], sv[1], &version, sizeof(version), reply,
				     sizeof(reply)) < (ssize_t)sizeof(*got))) {
			goto out;
		}
		n = i ? step_reply(&srv, sv[0], sv[1], &version, sizeof(version), reply,
				   sizeof(reply))
		      : step_reply(&srv, sv[0], sv[1], &hdr, sizeof(hdr), reply, sizeof(reply));
		if ((n < (ssize_t)sizeof(*got)) || !(got->hdr.flags & UPCIE_IPC_HDR_FLAG_ERROR) ||
		    (got->hdr.error != want) || (got->major != UPCIE_IPC_VERSION_MAJOR) ||
		    !got->msg_nbytes_max || !got->fds_max) {
			printf("# FAILED: a VERSION failed with %u; n(%zd) error(%u)\n", want, n,
			       (n >= (ssize_t)sizeof(hdr)) ? got->hdr.error : 0);
			goto out;
		}
		close(sv[1]);
		sv[1] = -1;
	}
	ret = 0;
out:
	if (sv[1] >= 0) {
		close(sv[1]);
	}
	upcie_server_term(&srv);
	return ret;
}

static enum upcie_server_admit
refuse_all(void *UPCIE_UNUSED(arg), const struct ucred *UPCIE_UNUSED(cred))
{
	return UPCIE_SERVER_ADMIT_REFUSE;
}

/**
 * Step the server on fd and return the milliseconds it took
 */
static long
timed_step(struct upcie_server *srv, int fd)
{
	long start = ms_now();

	upcie_server_step(srv, fd, POLLIN);

	return ms_now() - start;
}

/**
 * Nothing a peer sends is closed on the thread that steps: a received socket
 * stops lingering and goes to fd_close, so do the descriptors of a message
 * refused for carrying too many, and a connection's socket, whose unreceived
 * messages can carry a lingering socket, also when admit refuses the peer
 */
static int
test_a_peers_descriptors_go_to_fd_close(void)
{
	static struct upcie_server srv;
	const long slow = LINGER_SECONDS * 1000 / 2;
	struct sockaddr_un addr = {.sun_family = AF_UNIX};
	int fds[UPCIE_IPC_FDS_MAX + 1];
	int sv[2] = {-1, -1}, listener = -1, accepted = -1, peer = -1, sock;
	struct linger lg = {0};
	socklen_t lg_nbytes = sizeof(lg);
	long elapsed;
	int ret = -1;

	g_nclosed = 0;
	snprintf(addr.sun_path, sizeof(addr.sun_path), "/tmp/upcie-test-fdclose-%d.sock",
		 (int)getpid());
	if (upcie_server_init(&srv)) {
		return -1;
	}
	srv.fd_close = record_close;

	// A lingering socket the server receives
	sock = lingering_socket(&listener, &accepted);
	if ((sock < 0) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0]) ||
	    send_with_fds(sv[1], UPCIE_IPC_HDR_TYPE_COMMAND, &sock, 1)) {
		printf("# FAILED: setup\n");
		goto out;
	}
	close(sock);
	elapsed = timed_step(&srv, sv[0]);
	if ((elapsed >= slow) || (g_nclosed < 1) ||
	    getsockopt(g_closed[0], SOL_SOCKET, SO_LINGER, &lg, &lg_nbytes) || lg.l_onoff) {
		printf("# FAILED: a received socket; %ld ms, nclosed(%u) linger(%d)\n", elapsed,
		       g_nclosed, lg.l_onoff);
		goto out;
	}
	close(accepted);
	close(listener);
	close(sv[1]);
	sv[1] = -1;

	// Too many descriptors
	g_nclosed = 0;
	for (int i = 0; i < UPCIE_IPC_FDS_MAX + 1; ++i) {
		fds[i] = open("/dev/null", O_RDONLY);
	}
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0]) ||
	    send_with_fds(sv[1], UPCIE_IPC_HDR_TYPE_COMMAND, fds, UPCIE_IPC_FDS_MAX + 1)) {
		printf("# FAILED: setup of too many\n");
		goto out;
	}
	for (int i = 0; i < UPCIE_IPC_FDS_MAX + 1; ++i) {
		close(fds[i]);
	}
	timed_step(&srv, sv[0]);
	// And the connection's socket
	if ((g_nclosed != UPCIE_IPC_FDS_MAX + 2) || g_close_owners_wrong) {
		printf("# FAILED: too many descriptors; nclosed(%u)\n", g_nclosed);
		goto out;
	}
	close(sv[1]);
	sv[1] = -1;

	// An admitted client's refused message, then one the server never receives
	sock = lingering_socket(&listener, &accepted);
	if ((sock < 0) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0]) ||
	    send_with_fds(sv[1], UPCIE_IPC_HDR_TYPE_REPLY, NULL, 0) ||
	    send_with_fds(sv[1], UPCIE_IPC_HDR_TYPE_COMMAND, &sock, 1)) {
		printf("# FAILED: setup of an unreceived message\n");
		goto out;
	}
	close(sock);
	elapsed = timed_step(&srv, sv[0]);
	if (elapsed >= slow) {
		printf("# FAILED: closing a client's socket took %ld ms\n", elapsed);
		goto out;
	}
	close(accepted);
	close(listener);
	listener = accepted = -1;

	// A peer that admit refuses, with a message waiting before it is accepted
	srv.admit = refuse_all;
	sock = lingering_socket(&listener, &accepted);
	peer = socket(AF_UNIX, SOCK_SEQPACKET, 0);
	if ((sock < 0) || upcie_server_listen(&srv, addr.sun_path) || (peer < 0) ||
	    connect(peer, (struct sockaddr *)&addr, sizeof(addr)) ||
	    send_with_fds(peer, UPCIE_IPC_HDR_TYPE_COMMAND, &sock, 1)) {
		printf("# FAILED: setup of a refused peer\n");
		goto out;
	}
	close(sock);
	elapsed = timed_step(&srv, srv.sock);
	if (elapsed >= slow) {
		printf("# FAILED: closing a refused peer's socket took %ld ms\n", elapsed);
		goto out;
	}
	ret = 0;
out:
	// A lingering socket's peer goes first, so that closing it does not wait
	close(accepted);
	close(listener);
	for (uint32_t i = 0; i < g_nclosed; ++i) {
		close(g_closed[i]);
	}
	close(peer);
	close(sv[1]);
	upcie_server_term(&srv);
	unlink(addr.sun_path);
	return ret;
}

static int
failing_close(void *UPCIE_UNUSED(arg), struct upcie_server_channel *UPCIE_UNUSED(ch))
{
	return -EBUSY;
}

/**
 * A domain that fails to close a channel may still take from it, so the
 * channel stays until the client is released
 */
static int
test_a_channel_the_domain_did_not_close_stays(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_channel_info cmd = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_CREATE}};
	struct upcie_ipc_channel_info destroy = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_DESTROY,
							 .nbytes = sizeof(destroy),
							 .flags = UPCIE_IPC_HDR_TYPE_COMMAND}};
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	struct upcie_server_conn *conn;
	int sv[2], n, ret = -1;

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.domain = (struct upcie_server_domain){
		.release = early_release,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = failing_close,
	};
	conn = &srv.conns[0];
	// A client that agreed to one descriptor gets no channel, and none is opened
	if ((upcie_server_channel_create(&srv, conn, &cmd, sizeof(cmd), reply_fds, &reply_nfds) !=
	     -EMSGSIZE) ||
	    conn->channels[0] || reply_nfds) {
		printf("# FAILED: a channel for a client that agreed to one descriptor\n");
		goto out;
	}
	conn->fds_max = UPCIE_IPC_FDS_MAX;
	if (upcie_server_channel_create(&srv, conn, &cmd, sizeof(cmd), reply_fds, &reply_nfds) <
	    0) {
		goto out;
	}
	for (uint32_t i = 0; i < reply_nfds; ++i) {
		close(reply_fds[i]);
	}
	reply_nfds = 0;
	destroy.channel_id = conn->channels[0]->id;
	n = upcie_server_dispatch(&srv, conn, &destroy.hdr, NULL, 0, reply_fds, &reply_nfds);
	if ((n != -EBUSY) || !conn->channels[0]) {
		printf("# FAILED: destroy gave n(%d), channel(%p)\n", n, (void *)conn->channels[0]);
		goto out;
	}
	ret = 0;
out:
	// The release frees the channel; the leak check of ASan sees one it did not
	upcie_server_release(&srv, conn);
	close(sv[1]);
	upcie_server_term(&srv);
	return ret;
}

static int
later_close(void *UPCIE_UNUSED(arg), struct upcie_server_channel *UPCIE_UNUSED(ch))
{
	return -EINPROGRESS;
}

static int
later_reset(void *UPCIE_UNUSED(arg), uint32_t UPCIE_UNUSED(dev_index))
{
	return -EINPROGRESS;
}

/** Dispatch cmd as a step does, owing the answer when the domain gives it later */
static int
dispatch_owed(struct upcie_server *srv, struct upcie_server_conn *conn, struct upcie_ipc_hdr *cmd)
{
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	int n;

	n = upcie_server_dispatch(srv, conn, cmd, NULL, 0, reply_fds, &reply_nfds);
	if (n == -EINPROGRESS) {
		conn->owed = 1;
		conn->owed_cmd = *cmd;
	}
	return n;
}

static int g_reset_ret; ///< What reset_ret() returns

static int
reset_ret(void *UPCIE_UNUSED(arg), uint32_t UPCIE_UNUSED(dev_index))
{
	return g_reset_ret;
}

/**
 * A client whose release failed, and whose devices 0 and 1 could not be
 * stopped, stays stranded through a reset of device 1 that fails and through a
 * reset of device 0 that succeeds, since device 1 may still reach its memory.
 * A reset of device 1 that the domain answers later, with success, ends the
 * client when answered: its channel and region table are freed, its mapping is
 * unmapped, and released is called
 */
static int
test_a_stranded_client_ends_once_its_devices_are_reset(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_channel_info cmd = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_CREATE}};
	struct upcie_ipc_dma_map map = {.flags = UPCIE_IPC_DMA_MAP_FLAG_READ,
					.address = 0x40000000,
					.size = 4096,
					.page_size = 4096,
					.argsz = sizeof(map) - sizeof(map.hdr)};
	struct upcie_ipc_hdr reset = {0};
	struct upcie_ipc_attach attach = {0};
	struct upcie_server_conn *a, *b;
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0, unmaps;
	int sv[2] = {-1, -1}, sv2[2] = {-1, -1};
	int fd, n, ret = -1;

	fd = memfd_create("upcie-test-stranded-reset", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0]) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv2) || upcie_server_adopt(&srv, sv2[0])) {
		return -1;
	}
	a = &srv.conns[0];
	b = &srv.conns[1];
	a->fds_max = UPCIE_IPC_FDS_MAX;
	g_aspace_srv = &srv;
	g_released = g_aspaces_removed = 0;
	g_kept_release_err = -EIO;
	srv.ndevs = 2;
	// Bus Master Enable cannot be cleared either
	srv.pci_sysfs = "/nonexistent/upcie-test-sysfs";
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain = (struct upcie_server_domain){
		.attach = aspace_per_client,
		.release = kept_release,
		.released = aspace_released,
		.reset = reset_ret,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = early_close,
	};
	if ((conn_attach(&srv, a, 0, &attach) < 0) || (conn_attach(&srv, a, 1, &attach) < 0) ||
	    (conn_cmd(&srv, a, &map.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(map), 0, fd) < 0) ||
	    (upcie_server_channel_create(&srv, a, &cmd, sizeof(cmd), reply_fds, &reply_nfds) <
	     0)) {
		printf("# FAILED: attach, map, and create a channel\n");
		goto out;
	}
	for (uint32_t i = 0; i < reply_nfds; ++i) {
		close(reply_fds[i]);
	}
	upcie_server_release(&srv, a);
	if ((conn_attach(&srv, b, 0, &attach) < 0) || (conn_attach(&srv, b, 1, &attach) < 0) ||
	    !a->stranded) {
		printf("# FAILED: another client attaches to both devices; stranded(%d)\n",
		       a->stranded);
		goto out;
	}
	pthread_mutex_lock(&g_dom.lock);
	unmaps = g_dom.counts.unmaps;
	pthread_mutex_unlock(&g_dom.lock);

	g_reset_ret = -EIO;
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 1, -1);
	if ((n != -EIO) || !a->stranded || !a->maps || g_released) {
		printf("# FAILED: a reset of device 1 that failed; n(%d) stranded(%d)\n", n,
		       a->stranded);
		goto out;
	}
	g_reset_ret = 0;
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 0, -1);
	if ((n < 0) || !a->stranded || !a->kept || !a->maps || !a->channels[0] || g_released ||
	    (upcie_server_reclaim(&srv) != 0) || !a->stranded) {
		printf("# FAILED: a reset of device 0 alone; n(%d) stranded(%d)\n", n,
		       a->stranded);
		goto out;
	}
	g_reset_ret = -EINPROGRESS;
	reset = (struct upcie_ipc_hdr){.op = UPCIE_IPC_OP_DEVICE_RESET,
				       .nbytes = sizeof(reset),
				       .flags = UPCIE_IPC_HDR_TYPE_COMMAND,
				       .dev_index = 1};
	n = dispatch_owed(&srv, b, &reset);
	if ((n != -EINPROGRESS) || !a->stranded || g_released) {
		printf("# FAILED: a reset of device 1 answered later; n(%d)\n", n);
		goto out;
	}
	n = upcie_server_done(&srv, b, 0);
	pthread_mutex_lock(&g_dom.lock);
	unmaps = g_dom.counts.unmaps - unmaps;
	pthread_mutex_unlock(&g_dom.lock);
	if (n || a->kept || a->stranded || a->unstopped || a->channels[0] || a->maps ||
	    (unmaps != 1) || (g_released != 1) || (g_aspaces_removed != 1)) {
		printf("# FAILED: the reset of device 1 answered; n(%d) stranded(%d) unmaps(%u) "
		       "released(%u) removed(%u)\n",
		       n, a->stranded, unmaps, g_released, g_aspaces_removed);
		goto out;
	}
	ret = 0;
out:
	g_kept_release_err = 0;
	g_reset_ret = 0;
	upcie_server_release(&srv, b);
	close(sv[1]);
	close(sv2[1]);
	close(fd);
	upcie_server_term(&srv);
	return ret;
}

static uint32_t g_stops;   ///< Calls of counted_stop()
static uint64_t g_stop_ok; ///< The devices, a bit per index, that counted_stop() stops

static int
counted_stop(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn),
	     uint32_t dev_index)
{
	g_stops += 1;
	return (g_stop_ok & (1ULL << dev_index)) ? 0 : -EIO;
}

/** Adopt one end of a new socket pair, and give the client's slot */
static struct upcie_server_conn *
reset_client(struct upcie_server *srv, int sv[2])
{
	if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(srv, sv[0])) {
		return NULL;
	}
	for (int i = 0; i < UPCIE_SERVER_CONNS_MAX; ++i) {
		if (srv->conns[i].sock == sv[0]) {
			srv->conns[i].fds_max = UPCIE_IPC_FDS_MAX;
			return &srv->conns[i];
		}
	}
	return NULL;
}

/** Attach a client to dev_index, map fd there, and release the client */
static int
reset_strand(struct upcie_server *srv, struct upcie_server_conn *conn, uint16_t dev_index, int fd,
	     uint64_t *region)
{
	struct upcie_ipc_dma_map map = {.flags = UPCIE_IPC_DMA_MAP_FLAG_READ,
					.address = 0x40000000,
					.size = 4096,
					.page_size = 4096,
					.argsz = sizeof(map) - sizeof(map.hdr)};
	struct upcie_ipc_attach attach = {0};

	if ((conn_attach(srv, conn, dev_index, &attach) < 0) ||
	    (conn_cmd(srv, conn, &map.hdr, UPCIE_IPC_OP_DMA_MAP, sizeof(map), dev_index,
		      fd) < 0)) {
		return -1;
	}
	if (region) {
		*region = map.region;
	}
	return 0;
}

/**
 * Which clients a reset frees, for clients whose release and stop failed. A
 * reset that the reset callback answers with 0 at once frees a client
 * stranded on the device. A client stranded on devices 1 and 2 is freed by a
 * reset of device 1 once device 2 is removed. A client whose release failed
 * with a region held stays kept through the reset, and the put and
 * upcie_server_reclaim() then free it, as the reset cleared what the device
 * may reach. A client stranded while a reset is owed stays stranded when the
 * reset is answered with success, and a later reset frees it. An owed reset
 * that upcie_server_send() answers with -EMSGSIZE frees nothing, and one it
 * answers with success frees the client and clears the device's failure. A
 * client whose device 0 was stopped and whose device 1 was not is freed by a
 * reset of device 1 alone, and one whose device 0 was not stopped has device 1
 * stopped all the same and is freed by a reset of device 0 alone. A client
 * stranded on devices 0 and 1 stays stranded through a reset of device 0, and
 * the upcie_server_reclaim() after device 1 is removed frees it. The reset with
 * a region held does not stop the devices again. A kept client whose last
 * region is put before a reset, with no upcie_server_reclaim() between, stays
 * kept through the reset, and the next upcie_server_reclaim() frees it.
 * upcie_server_dev_recovered() frees no stranded client
 */
static int
test_a_reset_frees_the_clients_stranded_before_it(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_attach attach = {0};
	struct upcie_ipc_hdr reset = {0};
	struct upcie_server_conn *a, *b = NULL, *c, *d, *e, *f, *g, *h, *k, *q, *r;
	struct upcie_server_map *held = NULL;
	struct upcie_ipc_hdr reply = {0};
	union {
		struct upcie_ipc_hdr hdr;
		uint8_t bytes[UPCIE_IPC_MSG_NBYTES_BASE + 64];
	} big = {0};
	int sva[2] = {-1, -1}, svb[2] = {-1, -1}, svc[2] = {-1, -1}, svd[2] = {-1, -1},
	    sve[2] = {-1, -1}, svf[2] = {-1, -1}, svg[2] = {-1, -1}, svh[2] = {-1, -1},
	    svk[2] = {-1, -1}, svq[2] = {-1, -1}, svr[2] = {-1, -1};
	uint64_t region = 0, iova;
	uint32_t stops, released;
	int fd, n, m, ret = -1;

	fd = memfd_create("upcie-test-reset-frees", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv)) {
		return -1;
	}
	g_aspace_srv = &srv;
	g_released = g_aspaces_removed = 0;
	g_kept_release_err = -EIO;
	g_reset_ret = 0;
	g_stops = 0;
	g_stop_ok = 0;
	srv.ndevs = 3;
	// Bus Master Enable cannot be cleared either
	srv.pci_sysfs = "/nonexistent/upcie-test-sysfs";
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain = (struct upcie_server_domain){
		.attach = aspace_per_client,
		.release = kept_release,
		.released = aspace_released,
		.reset = reset_ret,
		.stop = counted_stop,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = early_close,
	};
	b = reset_client(&srv, svb);
	if (!b || (conn_attach(&srv, b, 0, &attach) < 0) ||
	    (conn_attach(&srv, b, 1, &attach) < 0)) {
		printf("# FAILED: the client that resets attaches\n");
		goto out;
	}

	a = reset_client(&srv, sva);
	if (!a || reset_strand(&srv, a, 0, fd, NULL)) {
		printf("# FAILED: a client on device 0\n");
		goto out;
	}
	upcie_server_release(&srv, a);
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 0, -1);
	if ((n < 0) || a->kept || a->stranded || a->maps || (g_released != 1)) {
		printf("# FAILED: a reset answered at once; n(%d) stranded(%d) released(%u)\n", n,
		       a->stranded, g_released);
		goto out;
	}

	c = reset_client(&srv, svc);
	if (!c || reset_strand(&srv, c, 1, fd, NULL) || (conn_attach(&srv, c, 2, &attach) < 0)) {
		printf("# FAILED: a client on devices 1 and 2\n");
		goto out;
	}
	upcie_server_release(&srv, c);
	upcie_server_dev_remove(&srv, 2);
	if ((upcie_server_reclaim(&srv) != 0) || !c->stranded) {
		printf("# FAILED: device 1 is present; stranded(%d)\n", c->stranded);
		goto out;
	}
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 1, -1);
	if ((n < 0) || c->kept || c->stranded || c->maps || (g_released != 2)) {
		printf("# FAILED: a reset of device 1 with device 2 removed; n(%d) stranded(%d)\n",
		       n, c->stranded);
		goto out;
	}

	d = reset_client(&srv, svd);
	if (!d || reset_strand(&srv, d, 0, fd, &region) ||
	    upcie_server_region_get(
		    d, &(struct upcie_ipc_ring_buf){.region = region, .offset = 0, .nbytes = 512},
		    UPCIE_IPC_DMA_MAP_FLAG_READ, &iova, &held)) {
		printf("# FAILED: a client with a region held\n");
		goto out;
	}
	upcie_server_release(&srv, d);
	stops = g_stops;
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 0, -1);
	if ((n < 0) || !d->kept || d->stranded || !d->maps || d->unstopped ||
	    (g_released != 2) || (g_stops != stops)) {
		printf("# FAILED: a reset with a region held; n(%d) kept(%d) unstopped(%" PRIu64
		       ")\n",
		       n, d->kept, d->unstopped);
		goto out;
	}
	upcie_server_region_put(held);
	held = NULL;
	n = upcie_server_reclaim(&srv);
	if ((n != 1) || d->kept || d->maps || (g_released != 3)) {
		printf("# FAILED: the put and the reclaim after the reset; n(%d)\n", n);
		goto out;
	}

	g_reset_ret = -EINPROGRESS;
	reset = (struct upcie_ipc_hdr){.op = UPCIE_IPC_OP_DEVICE_RESET,
				       .nbytes = sizeof(reset),
				       .flags = UPCIE_IPC_HDR_TYPE_COMMAND,
				       .dev_index = 0};
	n = dispatch_owed(&srv, b, &reset);
	e = reset_client(&srv, sve);
	if ((n != -EINPROGRESS) || !e || reset_strand(&srv, e, 0, fd, NULL)) {
		printf("# FAILED: a client on device 0 while its reset is owed; n(%d)\n", n);
		goto out;
	}
	upcie_server_release(&srv, e);
	n = upcie_server_done(&srv, b, 0);
	if (n || !e->stranded || !e->maps || (g_released != 3)) {
		printf("# FAILED: the owed reset answered; n(%d) stranded(%d)\n", n, e->stranded);
		goto out;
	}
	g_reset_ret = 0;
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 0, -1);
	if ((n < 0) || e->kept || e->stranded || e->maps || (g_released != 4)) {
		printf("# FAILED: a later reset; n(%d) stranded(%d)\n", n, e->stranded);
		goto out;
	}

	f = reset_client(&srv, svf);
	if (!f || reset_strand(&srv, f, 0, fd, NULL)) {
		printf("# FAILED: a client on device 0 before resets answered by send\n");
		goto out;
	}
	upcie_server_release(&srv, f);
	g_reset_ret = -EINPROGRESS;
	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	n = dispatch_owed(&srv, b, &reset);
	m = upcie_server_send(&srv, b, &big.hdr, sizeof(big), NULL, 0);
	if ((n != -EINPROGRESS) || (m != -EMSGSIZE) || !f->stranded || !f->maps ||
	    !(srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: a reset answered by send with -EMSGSIZE; n(%d) m(%d) "
		       "stranded(%d)\n",
		       n, m, f->stranded);
		goto out;
	}
	n = dispatch_owed(&srv, b, &reset);
	m = upcie_server_send(&srv, b, &reply, sizeof(reply), NULL, 0);
	if ((n != -EINPROGRESS) || m || f->stranded || f->maps || (g_released != 5) ||
	    (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: a reset answered by send; n(%d) m(%d) stranded(%d)\n", n, m,
		       f->stranded);
		goto out;
	}

	g_reset_ret = 0;
	g_stop_ok = 1;
	h = reset_client(&srv, svh);
	if (!h || reset_strand(&srv, h, 0, fd, NULL) || (conn_attach(&srv, h, 1, &attach) < 0)) {
		printf("# FAILED: a client on devices 0 and 1, of which 0 stops\n");
		goto out;
	}
	upcie_server_release(&srv, h);
	if (!h->stranded || (h->unstopped != 2)) {
		printf("# FAILED: device 0 was stopped; unstopped(%" PRIu64 ")\n", h->unstopped);
		goto out;
	}
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 1, -1);
	if ((n < 0) || h->stranded || h->maps || (g_released != 6)) {
		printf("# FAILED: a reset of device 1, the one not stopped; n(%d) stranded(%d)\n",
		       n, h->stranded);
		goto out;
	}
	g_stop_ok = 2;
	k = reset_client(&srv, svk);
	if (!k || reset_strand(&srv, k, 0, fd, NULL) || (conn_attach(&srv, k, 1, &attach) < 0)) {
		printf("# FAILED: a client on devices 0 and 1, of which 1 stops\n");
		goto out;
	}
	stops = g_stops;
	upcie_server_release(&srv, k);
	if (!k->stranded || (k->unstopped != 1) || (g_stops != stops + 2)) {
		printf("# FAILED: device 1 was stopped; unstopped(%" PRIu64 ") stops(%u)\n",
		       k->unstopped, g_stops - stops);
		goto out;
	}
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 0, -1);
	if ((n < 0) || k->stranded || k->maps || (g_released != 7)) {
		printf("# FAILED: a reset of device 0, the one not stopped; n(%d) stranded(%d)\n",
		       n, k->stranded);
		goto out;
	}
	g_stop_ok = 0;

	g = reset_client(&srv, svg);
	if (!g || reset_strand(&srv, g, 0, fd, NULL) || (conn_attach(&srv, g, 1, &attach) < 0)) {
		printf("# FAILED: a client on devices 0 and 1\n");
		goto out;
	}
	upcie_server_release(&srv, g);
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 0, -1);
	if ((n < 0) || !g->stranded || !g->maps || (g_released != 7)) {
		printf("# FAILED: a reset of device 0 alone; n(%d) stranded(%d)\n", n,
		       g->stranded);
		goto out;
	}
	upcie_server_dev_remove(&srv, 1);
	n = upcie_server_reclaim(&srv);
	if ((n != 1) || g->stranded || g->maps || (g_released != 8)) {
		printf("# FAILED: the reclaim with device 1 removed; n(%d) stranded(%d)\n", n,
		       g->stranded);
		goto out;
	}

	q = reset_client(&srv, svq);
	if (!q || reset_strand(&srv, q, 0, fd, &region) ||
	    upcie_server_region_get(
		    q, &(struct upcie_ipc_ring_buf){.region = region, .offset = 0, .nbytes = 512},
		    UPCIE_IPC_DMA_MAP_FLAG_READ, &iova, &held)) {
		printf("# FAILED: a client whose region is put before the reset\n");
		goto out;
	}
	upcie_server_release(&srv, q);
	upcie_server_region_put(held);
	held = NULL;
	released = g_released;
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 0, -1);
	if ((n < 0) || !q->kept || !q->maps || (g_released != released)) {
		printf("# FAILED: the reset after the put; n(%d) kept(%d)\n", n, q->kept);
		goto out;
	}
	n = upcie_server_reclaim(&srv);
	if ((n != 1) || q->kept || q->maps || (g_released != released + 1)) {
		printf("# FAILED: the reclaim after the put and the reset; n(%d)\n", n);
		goto out;
	}

	r = reset_client(&srv, svr);
	if (!r || reset_strand(&srv, r, 0, fd, NULL)) {
		printf("# FAILED: a client stranded before the domain recovers the device\n");
		goto out;
	}
	upcie_server_release(&srv, r);
	released = g_released;
	if (!r->stranded || upcie_server_dev_recovered(&srv, 0) ||
	    (upcie_server_reclaim(&srv) != 0) || !r->stranded || !r->maps ||
	    (g_released != released)) {
		printf("# FAILED: upcie_server_dev_recovered(); stranded(%d)\n", r->stranded);
		goto out;
	}
	ret = 0;
out:
	if (held) {
		upcie_server_region_put(held);
	}
	g_kept_release_err = 0;
	g_reset_ret = 0;
	// upcie_server_term() waits for what is still owed
	if (b && b->owed) {
		upcie_server_done(&srv, b, -EIO);
	}
	if (b) {
		upcie_server_release(&srv, b);
	}
	g_stop_ok = 0;
	for (int *sv[] = {sva, svb, svc, svd, sve, svf, svg, svh, svk, svq, svr}, i = 0;
	     i < 11; ++i) {
		if (sv[i][1] >= 0) {
			close(sv[i][1]);
		}
	}
	close(fd);
	upcie_server_term(&srv);
	return ret;
}

/**
 * Resets of a failed device 0 from client b1 attached to it and client b2
 * attached to device 1 alone. While b1 is owed the answer to a reset, a reset
 * from b2 is answered EBUSY. A reset that began before a client's release
 * failed leaves the client stranded when answered with success, also when a
 * reset of device 1 began after the release failed and before the answer, and
 * the reset from b2 that began after frees it. A reset that fails frees
 * nothing, and a later reset frees the client. A release of b1 that is owed
 * after b1's reset was answered with failure does not count as a reset when
 * answered. A reset owed to b2 after b2 hung up still answers another reset
 * EBUSY until the domain answers it
 */
static int
test_one_reset_of_a_device_is_owed_at_a_time(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_attach attach = {0};
	struct upcie_ipc_hdr reset = {.op = UPCIE_IPC_OP_DEVICE_RESET,
				      .nbytes = sizeof(reset),
				      .flags = UPCIE_IPC_HDR_TYPE_COMMAND,
				      .dev_index = 0};
	struct upcie_ipc_hdr reset_now = {0};
	struct upcie_server_conn *a, *b1 = NULL, *b2 = NULL;
	int sva[2] = {-1, -1}, sva2[2] = {-1, -1}, sva3[2] = {-1, -1}, svb1[2] = {-1, -1},
	    svb2[2] = {-1, -1}, svc[2] = {-1, -1};
	struct upcie_server_conn *c;
	int fd, n, m, ret = -1;

	fd = memfd_create("upcie-test-owed-resets", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv)) {
		return -1;
	}
	g_aspace_srv = &srv;
	g_released = g_aspaces_removed = 0;
	srv.ndevs = 2;
	// Bus Master Enable cannot be cleared either
	srv.pci_sysfs = "/nonexistent/upcie-test-sysfs";
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain = (struct upcie_server_domain){
		.attach = aspace_per_client,
		.release = kept_release,
		.released = aspace_released,
		.reset = reset_ret,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = early_close,
	};
	g_reset_ret = -EINPROGRESS;
	b1 = reset_client(&srv, svb1);
	b2 = reset_client(&srv, svb2);
	if (!b1 || !b2 || (conn_attach(&srv, b1, 0, &attach) < 0) ||
	    (conn_attach(&srv, b2, 1, &attach) < 0)) {
		printf("# FAILED: the clients that reset\n");
		goto out;
	}

	n = dispatch_owed(&srv, b1, &reset);
	a = reset_client(&srv, sva);
	g_kept_release_err = -EIO;
	if ((n != -EINPROGRESS) || !a || reset_strand(&srv, a, 0, fd, NULL)) {
		printf("# FAILED: a client stranded after the first reset began; n(%d)\n", n);
		goto out;
	}
	upcie_server_release(&srv, a);
	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	n = dispatch_owed(&srv, b2, &reset);
	if ((n != -EBUSY) || b2->owed) {
		printf("# FAILED: a second reset while one is owed; n(%d)\n", n);
		goto out;
	}
	reset.dev_index = 1;
	n = dispatch_owed(&srv, b2, &reset);
	reset.dev_index = 0;
	m = upcie_server_done(&srv, b1, 0);
	if ((n != -EINPROGRESS) || m || !a->stranded || !a->maps || g_released) {
		printf("# FAILED: the reset that began first answered; n(%d) m(%d) stranded(%d)\n",
		       n, m, a->stranded);
		goto out;
	}
	if (upcie_server_done(&srv, b2, 0) || !a->stranded || g_released) {
		printf("# FAILED: the reset of device 1 answered; stranded(%d)\n", a->stranded);
		goto out;
	}
	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	n = dispatch_owed(&srv, b2, &reset);
	m = upcie_server_done(&srv, b2, 0);
	if ((n != -EINPROGRESS) || m || a->stranded || a->maps || (g_released != 1)) {
		printf("# FAILED: the reset that began after answered; n(%d) m(%d) stranded(%d)\n",
		       n, m, a->stranded);
		goto out;
	}

	a = reset_client(&srv, sva2);
	if (!a || reset_strand(&srv, a, 0, fd, NULL)) {
		printf("# FAILED: a client stranded before both resets\n");
		goto out;
	}
	upcie_server_release(&srv, a);
	n = dispatch_owed(&srv, b1, &reset);
	if ((n != -EINPROGRESS) || upcie_server_done(&srv, b1, -EIO) || !a->stranded) {
		printf("# FAILED: a reset that failed; n(%d) stranded(%d)\n", n, a->stranded);
		goto out;
	}
	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	n = dispatch_owed(&srv, b2, &reset);
	if ((n != -EINPROGRESS) || upcie_server_done(&srv, b2, 0) || a->stranded || a->maps ||
	    (g_released != 2)) {
		printf("# FAILED: the reset after the one that failed; n(%d) stranded(%d)\n", n,
		       a->stranded);
		goto out;
	}

	a = reset_client(&srv, sva3);
	if (!a || reset_strand(&srv, a, 0, fd, NULL)) {
		printf("# FAILED: a client stranded before a reset that fails\n");
		goto out;
	}
	upcie_server_release(&srv, a);
	n = dispatch_owed(&srv, b1, &reset);
	if ((n != -EINPROGRESS) || upcie_server_done(&srv, b1, -EIO)) {
		printf("# FAILED: a reset that fails; n(%d)\n", n);
		goto out;
	}
	g_kept_release_err = -EINPROGRESS;
	upcie_server_release(&srv, b1);
	g_kept_release_err = -EIO;
	if (!b1->owed || !b1->closing || upcie_server_done(&srv, b1, 0) || !a->stranded ||
	    !a->maps || (g_released != 3)) {
		printf("# FAILED: the owed release after the failed reset; stranded(%d) "
		       "released(%u)\n",
		       a->stranded, g_released);
		goto out;
	}
	g_reset_ret = 0;
	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	n = conn_cmd(&srv, b2, &reset_now, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset_now), 0, -1);
	if ((n < 0) || a->stranded || a->maps || (g_released != 4)) {
		printf("# FAILED: a later reset; n(%d) stranded(%d)\n", n, a->stranded);
		goto out;
	}

	g_reset_ret = -EINPROGRESS;
	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	n = dispatch_owed(&srv, b2, &reset);
	close(svb2[1]);
	svb2[1] = -1;
	upcie_server_step(&srv, svb2[0], POLLHUP);
	c = reset_client(&srv, svc);
	m = c ? dispatch_owed(&srv, c, &reset) : -1;
	if ((n != -EINPROGRESS) || !b2->owed || b2->closing || (m != -EBUSY) ||
	    !upcie_server_dev_held(&srv, 0)) {
		printf("# FAILED: a reset owed to a client that hung up; n(%d) m(%d)\n", n, m);
		goto out;
	}
	// The answer cannot reach b2, so the send's errno comes back
	n = upcie_server_done(&srv, b2, 0);
	b2 = NULL;
	if ((n > 0) || (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: the answer to a client that hung up; n(%d)\n", n);
		goto out;
	}
	ret = 0;
out:
	g_kept_release_err = 0;
	g_reset_ret = 0;
	// upcie_server_term() waits for what is still owed
	if (b1 && b1->owed) {
		upcie_server_done(&srv, b1, -EIO);
	}
	if (b2 && b2->owed) {
		upcie_server_done(&srv, b2, -EIO);
	}
	if (b2) {
		upcie_server_release(&srv, b2);
	}
	for (int *sv[] = {sva, sva2, sva3, svb1, svb2, svc}, i = 0; i < 6; ++i) {
		if (sv[i][1] >= 0) {
			close(sv[i][1]);
		}
	}
	close(fd);
	upcie_server_term(&srv);
	return ret;
}

static int
stopped_stop(void *UPCIE_UNUSED(arg), struct upcie_server_conn *UPCIE_UNUSED(conn),
	     uint32_t UPCIE_UNUSED(dev_index))
{
	return UPCIE_SERVER_STOPPED;
}

/**
 * A failure marked while a reset is owed outlasts the reset's answer. Client a
 * attaches to device 0 while client b's reset of device 0 is owed, and a's
 * release fails, so the domain's stop stops the device and the base marks it
 * failed; the answer to b's reset leaves the device failed, and a later reset
 * clears the failure. A device already failed and marked failed again while
 * a reset is owed stays failed too. upcie_server_dev_recovered() clears a
 * failure marked while a reset is owed
 */
static int
test_a_failure_marked_during_a_reset_outlasts_it(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_attach attach = {0};
	struct upcie_ipc_hdr reset = {.op = UPCIE_IPC_OP_DEVICE_RESET,
				      .nbytes = sizeof(reset),
				      .flags = UPCIE_IPC_HDR_TYPE_COMMAND,
				      .dev_index = 0};
	struct upcie_ipc_hdr reset_now = {0};
	struct upcie_server_conn *a, *b = NULL;
	int sva[2] = {-1, -1}, svb[2] = {-1, -1};
	int fd, n, m, ret = -1;

	fd = memfd_create("upcie-test-failure-during-reset", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv)) {
		return -1;
	}
	g_aspace_srv = &srv;
	g_released = g_aspaces_removed = 0;
	g_kept_release_err = -EIO;
	g_reset_ret = -EINPROGRESS;
	srv.ndevs = 1;
	srv.pci_sysfs = "/nonexistent/upcie-test-sysfs";
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain = (struct upcie_server_domain){
		.attach = aspace_per_client,
		.release = kept_release,
		.released = aspace_released,
		.reset = reset_ret,
		.stop = stopped_stop,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = early_close,
	};
	b = reset_client(&srv, svb);
	if (!b || (conn_attach(&srv, b, 0, &attach) < 0)) {
		printf("# FAILED: the client that resets\n");
		goto out;
	}

	n = dispatch_owed(&srv, b, &reset);
	a = reset_client(&srv, sva);
	if ((n != -EINPROGRESS) || !a || reset_strand(&srv, a, 0, fd, NULL)) {
		printf("# FAILED: a client attached while the reset is owed; n(%d)\n", n);
		goto out;
	}
	upcie_server_release(&srv, a);
	m = upcie_server_done(&srv, b, 0);
	if (!(srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED) || m || (g_released != 1)) {
		printf("# FAILED: the answer to the reset; m(%d) flags(0x%x)\n", m,
		       srv.devs[0].status.flags);
		goto out;
	}
	g_reset_ret = 0;
	n = conn_cmd(&srv, b, &reset_now, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset_now), 0, -1);
	if ((n < 0) || (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: a later reset; n(%d)\n", n);
		goto out;
	}

	upcie_server_dev_fail(&srv, 0);
	g_reset_ret = -EINPROGRESS;
	n = dispatch_owed(&srv, b, &reset);
	upcie_server_dev_fail(&srv, 0);
	m = upcie_server_done(&srv, b, 0);
	if ((n != -EINPROGRESS) || m || !(srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: a failed device marked again; n(%d) m(%d)\n", n, m);
		goto out;
	}
	n = dispatch_owed(&srv, b, &reset);
	upcie_server_dev_fail(&srv, 0);
	m = upcie_server_dev_recovered(&srv, 0);
	if ((n != -EINPROGRESS) || m || (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: recovered while a reset is owed; n(%d) m(%d)\n", n, m);
		goto out;
	}
	m = upcie_server_done(&srv, b, 0);
	if (m || (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: the answer to the reset after the recovery\n");
		goto out;
	}
	ret = 0;
out:
	g_kept_release_err = 0;
	g_reset_ret = 0;
	// upcie_server_term() waits for what is still owed
	if (b && b->owed) {
		upcie_server_done(&srv, b, -EIO);
	}
	if (b) {
		upcie_server_release(&srv, b);
	}
	for (int *sv[] = {sva, svb}, i = 0; i < 2; ++i) {
		if (sv[i][1] >= 0) {
			close(sv[i][1]);
		}
	}
	upcie_server_term(&srv);
	close(fd);
	return ret;
}

/** What the main thread of reset_answered_on_another_thread() shares with overlap_done_main() */
static struct overlap {
	struct upcie_server *srv;
	struct upcie_server_conn *conn;
	int err;
	int answered; ///< Set once upcie_server_done() or upcie_server_send() returned
	int overlapped; ///< Set when the main thread served 10 commands before the answer
	int waited; ///< Set by the first call of overlap_released(), which waits
	int unlocked; ///< Set when the main thread served two commands during that wait
	int failed; ///< Set when the main thread failed and joins overlap_done_main()
	int by_send; ///< Answer with upcie_server_send() rather than upcie_server_done()
	uint32_t served; ///< Commands the main thread has served
	uint32_t released_off_main; ///< Calls of overlap_released() not on the main thread
	pthread_t main; ///< The main thread
} g_overlap;

/**
 * Call upcie_server_done(), or upcie_server_send() with g_overlap.by_send set, once the main
 * thread has served 10 commands, has failed, or has served fewer after 10000 calls of
 * usleep(1000)
 */
static void *
overlap_done_main(void *UPCIE_UNUSED(arg))
{
	for (int i = 0; i < 10000; ++i) {
		if (__atomic_load_n(&g_overlap.served, __ATOMIC_ACQUIRE) >= 10) {
			g_overlap.overlapped = 1;
			break;
		}
		if (__atomic_load_n(&g_overlap.failed, __ATOMIC_ACQUIRE)) {
			break;
		}
		usleep(1000);
	}
	if (g_overlap.by_send) {
		struct upcie_server_conn *conn = g_overlap.conn;
		struct upcie_ipc_hdr reply = {0};

		g_overlap.err =
			upcie_server_send(g_overlap.srv, conn, &reply, sizeof(reply), NULL, 0);
	} else {
		g_overlap.err = upcie_server_done(g_overlap.srv, g_overlap.conn, 0);
	}
	__atomic_store_n(&g_overlap.answered, 1, __ATOMIC_RELEASE);
	return NULL;
}

/**
 * Count the call in g_overlap.released_off_main when it is not on the main thread, then call
 * aspace_released(). The first call waits, for 50 calls of usleep(1000), for the main thread to
 * serve two commands. upcie_server_done() and upcie_server_send() call domain.released() with
 * srv->lock held, so the main thread serves at most the one command it had already finished, and
 * the first call waits all 50 calls. If the answer frees the clients without srv->lock, the main
 * thread is not blocked, and the first call sets g_overlap.unlocked once the main thread has
 * served two commands within the 50 calls.
 */
static void
overlap_released(void *arg, struct upcie_server_conn *conn)
{
	g_overlap.released_off_main += !pthread_equal(pthread_self(), g_overlap.main);
	if (!g_overlap.waited) {
		uint32_t from = __atomic_load_n(&g_overlap.served, __ATOMIC_ACQUIRE);

		g_overlap.waited = 1;
		for (int i = 0; i < 50; ++i) {
			if (__atomic_load_n(&g_overlap.served, __ATOMIC_ACQUIRE) >= from + 2) {
				g_overlap.unlocked = 1;
				break;
			}
			usleep(1000);
		}
	}
	aspace_released(arg, conn);
}

/**
 * upcie_server_done(), or upcie_server_send() when by_send is set, called on a second thread for
 * an owed UPCIE_IPC_OP_DEVICE_RESET frees, on that thread, the clients stranded before the reset
 * began. A domain that resets a device on a thread of its own answers the reset on that thread
 * while its main thread serves other clients. In the test, the main thread serves
 * UPCIE_IPC_OP_STATUS, which reads every connection and lists every mapping, and calls
 * upcie_server_reclaim(). The test fails when the main thread serves two commands during the
 * first call of overlap_released(), which the main thread can do only when the answer frees the
 * clients without srv->lock. The test also fails when fewer than 4 calls of domain.released()
 * are made off the main thread, which is the case when upcie_server_reclaim() on the main thread
 * frees the clients instead. The test is run under ThreadSanitizer to find any other access made
 * without srv->lock.
 */
static int
reset_answered_on_another_thread(int by_send)
{
	static struct upcie_server srv;
	static uint8_t buf[UPCIE_IPC_MSG_NBYTES_MAX] __attribute__((aligned(8)));
	struct upcie_ipc_attach attach = {0};
	struct upcie_ipc_hdr reset = {.op = UPCIE_IPC_OP_DEVICE_RESET,
				      .nbytes = sizeof(reset),
				      .flags = UPCIE_IPC_HDR_TYPE_COMMAND,
				      .dev_index = 0};
	struct upcie_server_conn *stranded[4], *b = NULL, *c;
	int sv[4][2], svb[2] = {-1, -1}, svc[2] = {-1, -1};
	int fd, n, ret = -1, started = 0;
	pthread_t thr;

	for (int i = 0; i < 4; ++i) {
		sv[i][0] = sv[i][1] = -1;
	}
	fd = memfd_create("upcie-test-reset-thread", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || upcie_server_init(&srv)) {
		return -1;
	}
	g_aspace_srv = &srv;
	g_released = g_aspaces_removed = 0;
	g_overlap = (struct overlap){
		.srv = &srv, .err = 1, .by_send = by_send, .main = pthread_self()};
	g_kept_release_err = -EIO;
	g_reset_ret = -EINPROGRESS;
	srv.ndevs = 1;
	// Bus Master Enable cannot be cleared either
	srv.pci_sysfs = "/nonexistent/upcie-test-sysfs";
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain = (struct upcie_server_domain){
		.attach = aspace_per_client,
		.release = kept_release,
		.released = overlap_released,
		.reset = reset_ret,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = early_close,
	};
	for (int i = 0; i < 4; ++i) {
		stranded[i] = reset_client(&srv, sv[i]);
		if (!stranded[i] || reset_strand(&srv, stranded[i], 0, fd, NULL)) {
			printf("# FAILED: stranded client %d\n", i);
			goto out;
		}
		upcie_server_release(&srv, stranded[i]);
		if (!stranded[i]->stranded) {
			printf("# FAILED: client %d is not stranded\n", i);
			goto out;
		}
	}
	b = reset_client(&srv, svb);
	c = reset_client(&srv, svc);
	if (!b || !c || (conn_attach(&srv, b, 0, &attach) < 0)) {
		printf("# FAILED: the clients that reset and that asks for the status\n");
		goto out;
	}
	// As after UPCIE_IPC_OP_VERSION
	c->version_done = 1;
	n = dispatch_owed(&srv, b, &reset);
	g_overlap.conn = b;
	if ((n != -EINPROGRESS) || pthread_create(&thr, NULL, overlap_done_main, NULL)) {
		printf("# FAILED: the owed reset; n(%d)\n", n);
		goto out;
	}
	started = 1;
	// Until the answer is in, and 200 commands past it
	for (int i = 0, after = 0; after < 200; ++i) {
		struct upcie_ipc_hdr status = {.op = UPCIE_IPC_OP_STATUS,
					       .nbytes = sizeof(status),
					       .flags = UPCIE_IPC_HDR_TYPE_COMMAND,
					       .msg_id = (uint16_t)i};
		const struct upcie_ipc_hdr *reply = (void *)buf;

		if (upcie_ipc_send(svc[1], &status, NULL, 0) ||
		    upcie_server_step(&srv, svc[0], POLLIN) ||
		    (recv(svc[1], buf, sizeof(buf), 0) <= 0) ||
		    (reply->flags & UPCIE_IPC_HDR_FLAG_ERROR) ||
		    (upcie_server_reclaim(&srv) < 0)) {
			printf("# FAILED: the status during the answer; i(%d) error(%u)\n", i,
			       reply->error);
			goto out;
		}
		__atomic_add_fetch(&g_overlap.served, 1, __ATOMIC_RELEASE);
		after += __atomic_load_n(&g_overlap.answered, __ATOMIC_ACQUIRE);
	}
	pthread_join(thr, NULL);
	started = 0;
	if (g_overlap.err || !g_overlap.overlapped || g_overlap.unlocked || (g_released != 4) ||
	    (g_overlap.released_off_main != 4)) {
		printf("# FAILED: the answer; err(%d) overlap(%d) unlocked(%d) released(%u) "
		       "off_main(%u)\n",
		       g_overlap.err, g_overlap.overlapped, g_overlap.unlocked, g_released,
		       g_overlap.released_off_main);
		goto out;
	}
	for (int i = 0; i < 4; ++i) {
		if (stranded[i]->stranded || stranded[i]->maps) {
			printf("# FAILED: client %d is still stranded\n", i);
			goto out;
		}
	}
	ret = 0;
out:
	if (started) {
		__atomic_store_n(&g_overlap.failed, 1, __ATOMIC_RELEASE);
		pthread_join(thr, NULL);
	}
	g_kept_release_err = 0;
	g_reset_ret = 0;
	// upcie_server_term() waits for what is still owed
	if (b && b->owed) {
		upcie_server_done(&srv, b, -EIO);
	}
	if (b) {
		upcie_server_release(&srv, b);
	}
	for (int i = 0; i < 4; ++i) {
		if (sv[i][1] >= 0) {
			close(sv[i][1]);
		}
	}
	for (int *s2[] = {svb, svc}, i = 0; i < 2; ++i) {
		if (s2[i][1] >= 0) {
			close(s2[i][1]);
		}
	}
	upcie_server_term(&srv);
	close(fd);
	return ret;
}

static int
test_a_reset_answered_on_another_thread_frees_clients(void)
{
	return reset_answered_on_another_thread(0);
}

/** As test_a_reset_answered_on_another_thread_frees_clients(), answered by upcie_server_send() */
static int
test_a_reset_sent_on_another_thread_frees_clients(void)
{
	return reset_answered_on_another_thread(1);
}

/**
 * A client attached to devices 0 and 1, whose release fails and whose stop
 * fails for both. The base clears Bus Master Enable of device 0, which has a
 * configuration space, and marks it failed; device 1 has none, so device 1 is
 * the one device in unstopped, and a reset of device 1 alone frees the client
 */
static int
test_a_device_whose_bus_master_was_cleared_is_stopped(void)
{
	static struct upcie_server srv;
	char dir[] = "/tmp/upcie-test-sysfs-XXXXXX", path[320], devdir[256];
	uint8_t config[64] = {0};
	uint16_t command = PCI_COMMAND_MASTER | PCI_COMMAND_MEMORY;
	struct upcie_ipc_attach attach = {0};
	struct upcie_ipc_hdr reset = {0};
	struct upcie_server_conn *a, *b = NULL;
	int sva[2] = {-1, -1}, svb[2] = {-1, -1};
	int cfd = -1, fd, n, ret = -1;

	fd = memfd_create("upcie-test-bus-master", MFD_CLOEXEC);
	if ((fd < 0) || ftruncate(fd, 4096) || !mkdtemp(dir) || upcie_server_init(&srv)) {
		return -1;
	}
	snprintf(devdir, sizeof(devdir), "%s/0000:00:01.0", dir);
	snprintf(path, sizeof(path), "%s/config", devdir);
	memcpy(&config[PCI_COMMAND], &command, sizeof(command));
	if (mkdir(devdir, 0700) || ((cfd = open(path, O_RDWR | O_CREAT, 0600)) < 0) ||
	    (write(cfd, config, sizeof(config)) != (ssize_t)sizeof(config))) {
		goto out;
	}
	g_aspace_srv = &srv;
	g_released = g_aspaces_removed = 0;
	g_kept_release_err = -EIO;
	g_reset_ret = 0;
	g_stop_ok = 0;
	srv.ndevs = 2;
	srv.pci_sysfs = dir;
	snprintf(srv.devs[0].status.bdf, sizeof(srv.devs[0].status.bdf), "0000:00:01.0");
	snprintf(srv.devs[1].status.bdf, sizeof(srv.devs[1].status.bdf), "0000:00:02.0");
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.aspaces[0].iova_policy = UPCIE_IPC_IOVA_POLICY_VA;
	srv.ops = (struct upcie_server_aspace_ops){.dma_map = va_dma_map,
						   .dma_unmap = test_dma_unmap};
	srv.domain = (struct upcie_server_domain){
		.attach = aspace_per_client,
		.release = kept_release,
		.released = aspace_released,
		.reset = reset_ret,
		.stop = counted_stop,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = early_close,
	};
	a = reset_client(&srv, sva);
	if (!a || reset_strand(&srv, a, 0, fd, NULL) || (conn_attach(&srv, a, 1, &attach) < 0)) {
		printf("# FAILED: a client on devices 0 and 1\n");
		goto out;
	}
	upcie_server_release(&srv, a);
	command = 0;
	if (!a->stranded || (a->unstopped != 2) ||
	    !(srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED) ||
	    (srv.devs[1].status.flags & UPCIE_IPC_DEV_FLAG_FAILED) ||
	    (pread(cfd, &command, sizeof(command), PCI_COMMAND) != sizeof(command)) ||
	    (command != PCI_COMMAND_MEMORY)) {
		printf("# FAILED: the release; unstopped(%" PRIu64 ") command(0x%x)\n",
		       a->unstopped, command);
		goto out;
	}
	b = reset_client(&srv, svb);
	if (!b || (conn_attach(&srv, b, 1, &attach) < 0)) {
		printf("# FAILED: the client that resets device 1\n");
		goto out;
	}
	n = conn_cmd(&srv, b, &reset, UPCIE_IPC_OP_DEVICE_RESET, sizeof(reset), 1, -1);
	if ((n < 0) || a->stranded || a->maps || (g_released != 1)) {
		printf("# FAILED: a reset of device 1; n(%d) stranded(%d)\n", n, a->stranded);
		goto out;
	}
	ret = 0;
out:
	g_kept_release_err = 0;
	if (b) {
		upcie_server_release(&srv, b);
	}
	for (int *sv[] = {sva, svb}, i = 0; i < 2; ++i) {
		if (sv[i][1] >= 0) {
			close(sv[i][1]);
		}
	}
	upcie_server_term(&srv);
	if (cfd >= 0) {
		close(cfd);
	}
	unlink(path);
	rmdir(devdir);
	rmdir(dir);
	close(fd);
	return ret;
}

/**
 * A client that is not attached to a failed device, and that is owed the
 * answer to a reset of it, keeps the device's index from being given to
 * another device until the reset is answered, and not the index of another
 * device. The client's release, owed after that, does not keep the index, and
 * neither does another command owed for the device
 */
static int
test_an_owed_reset_holds_the_device_index(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_hdr reset = {.op = UPCIE_IPC_OP_DEVICE_RESET,
				      .nbytes = sizeof(reset),
				      .flags = UPCIE_IPC_HDR_TYPE_COMMAND};
	struct upcie_server_conn *conn, *other = NULL;
	int sv[2] = {-1, -1}, sv2[2] = {-1, -1}, n, ret = -1;

	if (upcie_server_init(&srv)) {
		return -1;
	}
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.ndevs = 2;
	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	g_reset_ret = -EINPROGRESS;
	srv.domain = (struct upcie_server_domain){.release = kept_release, .reset = reset_ret};
	conn = reset_client(&srv, sv);
	if (!conn) {
		goto out;
	}
	n = dispatch_owed(&srv, conn, &reset);
	if ((n != -EINPROGRESS) || !upcie_server_dev_held(&srv, 0) ||
	    upcie_server_dev_held(&srv, 1)) {
		printf("# FAILED: the owed reset; n(%d) held(%d)\n", n,
		       upcie_server_dev_held(&srv, 0));
		goto out;
	}
	if (upcie_server_done(&srv, conn, 0) || upcie_server_dev_held(&srv, 0) ||
	    (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: the reset answered; held(%d)\n", upcie_server_dev_held(&srv, 0));
		goto out;
	}
	g_kept_release_err = -EINPROGRESS;
	upcie_server_release(&srv, conn);
	g_kept_release_err = 0;
	if (!conn->owed || !conn->closing || upcie_server_dev_held(&srv, 0) ||
	    upcie_server_done(&srv, conn, 0)) {
		printf("# FAILED: the owed release; held(%d)\n", upcie_server_dev_held(&srv, 0));
		goto out;
	}
	conn = NULL;
	// Owed by hand, as a domain that answers a destroy later leaves it
	other = reset_client(&srv, sv2);
	if (!other) {
		goto out;
	}
	other->owed = 1;
	other->owed_cmd = (struct upcie_ipc_hdr){.op = UPCIE_IPC_OP_CHANNEL_DESTROY};
	if (upcie_server_dev_held(&srv, 0)) {
		printf("# FAILED: another owed command holds the index\n");
		goto out;
	}
	ret = 0;
out:
	g_reset_ret = 0;
	g_kept_release_err = 0;
	if (other) {
		other->owed = 0;
		upcie_server_release(&srv, other);
	}
	// upcie_server_term() waits for what is still owed
	if (conn && conn->owed) {
		upcie_server_done(&srv, conn, -EIO);
	}
	if (conn) {
		upcie_server_release(&srv, conn);
	}
	if (sv[1] >= 0) {
		close(sv[1]);
	}
	if (sv2[1] >= 0) {
		close(sv2[1]);
	}
	upcie_server_term(&srv);
	return ret;
}

/**
 * A domain that answers a reset or a channel's destroy later has the same
 * effect as one that answers at once: a failed destroy keeps the channel, and
 * a reset that succeeded clears the device's failure
 */
static int
test_an_answer_given_later_acts_as_one_given_at_once(void)
{
	static struct upcie_server srv;
	struct upcie_ipc_channel_info cmd = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_CREATE}};
	struct upcie_ipc_channel_info destroy = {.hdr = {.op = UPCIE_IPC_OP_CHANNEL_DESTROY,
							 .nbytes = sizeof(destroy),
							 .flags = UPCIE_IPC_HDR_TYPE_COMMAND}};
	struct upcie_ipc_hdr reset = {.op = UPCIE_IPC_OP_DEVICE_RESET,
				      .nbytes = sizeof(reset),
				      .flags = UPCIE_IPC_HDR_TYPE_COMMAND};
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	struct upcie_server_conn *conn;
	int sv[2], n, ret = -1;

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	srv.aspaces[0].kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	srv.ndevs = 1;
	srv.domain = (struct upcie_server_domain){
		.release = early_release,
		.reset = later_reset,
		.sq_slot_nbytes = sizeof(struct req),
		.cq_slot_nbytes = sizeof(struct cpl),
		.channel_open = early_open,
		.channel_close = later_close,
	};
	conn = &srv.conns[0];
	conn->fds_max = UPCIE_IPC_FDS_MAX;
	conn->devs = 1;
	conn->aspaces[0] = 0;
	if (upcie_server_channel_create(&srv, conn, &cmd, sizeof(cmd), reply_fds, &reply_nfds) <
	    0) {
		goto out;
	}
	for (uint32_t i = 0; i < reply_nfds; ++i) {
		close(reply_fds[i]);
	}
	destroy.channel_id = conn->channels[0]->id;

	n = dispatch_owed(&srv, conn, &destroy.hdr);
	if ((n != -EINPROGRESS) || upcie_server_done(&srv, conn, -EIO) || !conn->channels[0]) {
		printf("# FAILED: a destroy that failed later; n(%d) channel(%p)\n", n,
		       (void *)conn->channels[0]);
		goto out;
	}
	n = dispatch_owed(&srv, conn, &destroy.hdr);
	if ((n != -EINPROGRESS) || upcie_server_done(&srv, conn, 0) || conn->channels[0]) {
		printf("# FAILED: a destroy that succeeded later; n(%d)\n", n);
		goto out;
	}

	srv.devs[0].status.flags |= UPCIE_IPC_DEV_FLAG_FAILED;
	n = dispatch_owed(&srv, conn, &reset);
	if ((n != -EINPROGRESS) || upcie_server_done(&srv, conn, -EIO) ||
	    !(srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: a reset that failed later; n(%d)\n", n);
		goto out;
	}
	n = dispatch_owed(&srv, conn, &reset);
	if ((n != -EINPROGRESS) || upcie_server_done(&srv, conn, 0) ||
	    (srv.devs[0].status.flags & UPCIE_IPC_DEV_FLAG_FAILED)) {
		printf("# FAILED: a reset that succeeded later; n(%d)\n", n);
		goto out;
	}
	ret = 0;
out:
	upcie_server_release(&srv, conn);
	close(sv[1]);
	upcie_server_term(&srv);
	return ret;
}

#define BLOB_NBYTES 64

static int
blob_status(void *UPCIE_UNUSED(arg), void *buf, size_t nbytes)
{
	if (nbytes < BLOB_NBYTES) {
		return -EMSGSIZE;
	}
	memset(buf, 0xb1, BLOB_NBYTES);
	return BLOB_NBYTES;
}

/**
 * The map entries give way to the room the domain's blob needs, so that a
 * status with more mappings than fit still carries the blob whole
 */
static int
test_maps_give_way_to_the_domains_blob(void)
{
	static struct upcie_server srv;
	static uint8_t buf[UPCIE_IPC_MSG_NBYTES_MAX], scratch[UPCIE_IPC_MSG_NBYTES_MAX];
	struct upcie_ipc_status *status = (void *)(buf + sizeof(struct upcie_ipc_hdr));
	const uint32_t nmaps = 8;
	struct upcie_server_conn *conn;
	size_t need;
	int sv[2], n, ret = -1;

	if (upcie_server_init(&srv) || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) ||
	    upcie_server_adopt(&srv, sv[0])) {
		return -1;
	}
	srv.ndevs = 1;
	srv.domain.status = blob_status;
	srv.domain.status_nbytes = BLOB_NBYTES;
	conn = &srv.conns[0];
	for (uint32_t i = 0; i < nmaps; ++i) {
		if (!upcie_server_map_add(conn, UPCIE_IPC_MAP_KIND_HOST, 0x100000 + i * 4096,
					  4096)) {
			goto out;
		}
	}
	if (upcie_ipc_status_init((void *)scratch, sizeof(scratch), 1, srv.naspaces, nmaps, 1)) {
		goto out;
	}
	need = ((struct upcie_ipc_status *)scratch)->nbytes;

	n = upcie_server_status_fill(&srv, conn, (void *)buf,
				     sizeof(struct upcie_ipc_hdr) + need + BLOB_NBYTES - 1);
	if ((n < 0) || (status->domain_nbytes != BLOB_NBYTES) || (status->nmaps >= nmaps) ||
	    !(status->flags & UPCIE_IPC_STATUS_FLAG_MAPS_CUT)) {
		printf("# FAILED: maps and the blob; n(%d) blob(%u) nmaps(%u)\n", n,
		       (n < 0) ? 0 : status->domain_nbytes, (n < 0) ? 0 : status->nmaps);
		goto out;
	}
	n = upcie_server_status_fill(&srv, conn, (void *)buf,
				     sizeof(struct upcie_ipc_hdr) + need + BLOB_NBYTES);
	if ((n < 0) || (status->nmaps != nmaps) || (status->domain_nbytes != BLOB_NBYTES)) {
		printf("# FAILED: room for both; n(%d)\n", n);
		goto out;
	}
	ret = 0;
out:
	upcie_server_release(&srv, conn);
	close(sv[1]);
	upcie_server_term(&srv);
	return ret;
}

/**
 * A server that opened its device itself serves it through the device: region
 * information, reset and Bus Master. A memfd stands in for the configuration
 * space and for BAR 0 of a function reached through uio.
 */
static int
test_a_device_the_server_opened_serves_itself(void)
{
	static struct upcie_server srv;
	static uint8_t buf[UPCIE_IPC_MSG_NBYTES_MAX] __attribute__((aligned(8)));
	struct upcie_ipc_region_info *ri = (void *)buf;
	struct upcie_ipc_hdr reset = {.op = UPCIE_IPC_OP_DEVICE_RESET, .nbytes = sizeof(reset)};
	struct upcie_aspace aspace = {.kind = UPCIE_IPC_ASPACE_KIND_TYPE1};
	struct upcie_device dev;
	struct upcie_server_conn *conn;
	int reply_fds[UPCIE_IPC_FDS_MAX];
	uint32_t reply_nfds = 0;
	uint16_t cmd = PCI_COMMAND_MEMORY | PCI_COMMAND_MASTER;
	int sv[2], ret = -1, n, bar_fd;

	upcie_device_init(&dev);
	snprintf(dev.func.bdf, sizeof(dev.func.bdf), "0000:ff:1f.7");
	dev.func.ident.vendor_id = 0x144d;
	dev.backend = UPCIE_IPC_BACKEND_UIO;
	dev.config_fd = memfd_create("config", MFD_CLOEXEC);
	bar_fd = memfd_create("bar0", MFD_CLOEXEC);
	dev.func.bars[0].fd = bar_fd;
	dev.func.bars[0].size = 16384;
	if ((dev.config_fd < 0) || ftruncate(dev.config_fd, 256) || (bar_fd < 0) ||
	    ftruncate(bar_fd, 16384) ||
	    upcie_device_config_write(&dev, PCI_COMMAND, &cmd, sizeof(cmd))) {
		return -1;
	}
	dev.func.bars[0].region = mmap(NULL, 16384, PROT_READ | PROT_WRITE, MAP_SHARED, bar_fd, 0);
	if ((dev.func.bars[0].region == MAP_FAILED) || upcie_server_init(&srv) ||
	    socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) || upcie_server_adopt(&srv, sv[0])) {
		dev.func.bars[0].region = NULL;
		goto out;
	}
	conn = &srv.conns[0];
	conn->devs = 1;
	conn->aspaces[0] = 0;

	if ((upcie_server_dev_add(&srv, &dev) != 0) || (srv.ndevs != 1) ||
	    (srv.devs[0].device != &dev) || strcmp(srv.devs[0].status.bdf, dev.func.bdf) ||
	    (srv.devs[0].status.vendor_id != 0x144d) || (srv.devs[0].props.vendor_id != 0x144d) ||
	    (srv.devs[0].status.backend != UPCIE_IPC_BACKEND_UIO) ||
	    (srv.devs[0].status.iommu_group != -1) ||
	    (srv.devs[0].status.bars[0].nbytes != 16384) || !srv.devs[0].status.bars[0].mapped ||
	    srv.devs[0].status.bars[1].nbytes ||
	    (srv.devs[0].info.num_regions != VFIO_PCI_NUM_REGIONS)) {
		printf("# FAILED: dev_add\n");
		goto out;
	}

	ri->hdr = (struct upcie_ipc_hdr){.op = UPCIE_IPC_OP_DEVICE_GET_REGION_INFO,
					 .nbytes = sizeof(*ri)};
	ri->info.argsz = sizeof(ri->info);
	ri->info.index = VFIO_PCI_BAR0_REGION_INDEX;
	n = upcie_server_dispatch(&srv, conn, &ri->hdr, NULL, 0, reply_fds, &reply_nfds);
	if ((n != (int)sizeof(*ri)) || (ri->info.size != 16384) || (reply_nfds != 1) ||
	    (reply_fds[0] != bar_fd)) {
		printf("# FAILED: region info; n(%d) nfds(%u)\n", n, reply_nfds);
		goto out;
	}
	reply_nfds = 0;

	// Through vfio the reset is VFIO_DEVICE_RESET, which a memfd does not know
	dev.backend = UPCIE_IPC_BACKEND_VFIO_CDEV;
	dev.device_fd = bar_fd;
	n = upcie_server_dispatch(&srv, conn, &reset, NULL, 0, reply_fds, &reply_nfds);
	dev.backend = UPCIE_IPC_BACKEND_UIO;
	dev.device_fd = -1;
	if (n != -ENOTTY) {
		printf("# FAILED: reset; n(%d)\n", n);
		goto out;
	}

	if (upcie_server_bus_master_clear(&srv, 0) ||
	    upcie_device_config_read(&dev, PCI_COMMAND, &cmd, sizeof(cmd)) ||
	    (cmd != PCI_COMMAND_MEMORY)) {
		printf("# FAILED: bus master clear; cmd(0x%x)\n", cmd);
		goto out;
	}

	srv.aspace_fd = 3;
	upcie_server_use_aspace(&srv, &aspace, UPCIE_IPC_IOVA_POLICY_ALLOC, 0);
	if ((srv.aspaces[0].kind != UPCIE_IPC_ASPACE_KIND_TYPE1) ||
	    (srv.aspaces[0].iova_policy != UPCIE_IPC_IOVA_POLICY_VA) || (srv.aspace_fd != -1) ||
	    (srv.ops.dma_map != upcie_server_type1_dma_map) || !srv.ops.holds_pages ||
	    (srv.container != &aspace.container)) {
		printf("# FAILED: use_aspace(TYPE1)\n");
		goto out;
	}
	// A heap at an IOVA other than its address is served under ALLOC
	aspace.iova_where = UPCIE_ASPACE_IOVA_BASE;
	upcie_server_use_aspace(&srv, &aspace, UPCIE_IPC_IOVA_POLICY_VA, 0);
	if (srv.aspaces[0].iova_policy != UPCIE_IPC_IOVA_POLICY_ALLOC) {
		printf("# FAILED: use_aspace(TYPE1) of a heap at its base\n");
		goto out;
	}
	aspace.iova_where = UPCIE_ASPACE_IOVA_VA_OR_BASE;
	aspace.kind = UPCIE_IPC_ASPACE_KIND_IOMMUFD;
	aspace.mem.dmem.size = 2 << 20;
	aspace.mem.dmem.base_va = (void *)(uintptr_t)(64ULL << 30);
	aspace.mem.dmem.base_iova = 64ULL << 30;
	upcie_server_use_aspace(&srv, &aspace, UPCIE_IPC_IOVA_POLICY_VA, 0);
	if (srv.aspaces[0].iova_policy != UPCIE_IPC_IOVA_POLICY_VA) {
		printf("# FAILED: use_aspace(IOMMUFD) of a heap at its address\n");
		goto out;
	}
	aspace.mem.dmem.base_iova = 4ULL << 30;
	upcie_server_use_aspace(&srv, &aspace, UPCIE_IPC_IOVA_POLICY_VA, 0);
	if (srv.aspaces[0].iova_policy != UPCIE_IPC_IOVA_POLICY_ALLOC) {
		printf("# FAILED: use_aspace(IOMMUFD) of a heap moved to its base\n");
		goto out;
	}
	memset(&aspace.mem.dmem, 0, sizeof(aspace.mem.dmem));
	aspace.mem.dmem.fd = -1;
	aspace.iova_where = UPCIE_ASPACE_IOVA_VA;
	srv.aspace_fd = -1;
	aspace.kind = UPCIE_IPC_ASPACE_KIND_NONE;
	upcie_server_use_aspace(&srv, &aspace, UPCIE_IPC_IOVA_POLICY_ALLOC, 0);
	if ((srv.aspaces[0].kind != UPCIE_IPC_ASPACE_KIND_NONE) ||
	    (srv.aspaces[0].iova_policy != UPCIE_IPC_IOVA_POLICY_PHYS) || srv.ops.dma_map) {
		printf("# FAILED: use_aspace(NONE)\n");
		goto out;
	}

	// A device the base does not hold leaves both to the domain
	srv.devs[0].device = NULL;
	ri->hdr.nbytes = sizeof(*ri);
	if ((upcie_server_dispatch(&srv, conn, &ri->hdr, NULL, 0, reply_fds, &reply_nfds) !=
	     -ENOSYS) ||
	    (upcie_server_dispatch(&srv, conn, &reset, NULL, 0, reply_fds, &reply_nfds) !=
	     -ENOSYS)) {
		printf("# FAILED: a device the base does not hold\n");
		goto out;
	}
	ret = 0;
out:
	upcie_server_term(&srv);
	close(sv[1]);
	upcie_device_close(&dev);
	return ret;
}

/**
 * The type1 mapper maps a memfd through a mapping of the server's, and answers
 * a dma-buf with -EOPNOTSUPP; the iommufd mapper hands both to the kernel. A
 * memfd stands in for the container and the iommufd, so the kernel's answer is
 * -ENOTTY.
 */
static int
test_the_mappers_of_an_address_space(void)
{
	static struct upcie_server srv;
	struct vfio_container container = {.fd = memfd_create("container", MFD_CLOEXEC)};
	struct iommufd iommufd = {.fd = container.fd};
	struct upcie_ipc_dma_map cmd = {.flags = UPCIE_IPC_DMA_MAP_FLAG_READ, .size = 8192};
	int fd = memfd_create("client", MFD_CLOEXEC);
	uint64_t iova = 0, desc = 0, cookie = 0;
	const struct {
		const char *name;
		uint32_t flags;
		uint64_t offset;
		int want;
	} cases[] = {
		{"a dma-buf", UPCIE_IPC_DMA_MAP_FLAG_READ | UPCIE_IPC_DMA_MAP_FLAG_DMABUF, 0,
		 -EOPNOTSUPP},
		{"no access", 0, 0, -EINVAL},
		{"an offset within a page", UPCIE_IPC_DMA_MAP_FLAG_READ, 512, -EINVAL},
		{"a memfd", UPCIE_IPC_DMA_MAP_FLAG_READ | UPCIE_IPC_DMA_MAP_FLAG_WRITE, 0,
		 -ENOTTY},
	};
	int err;

	if ((container.fd < 0) || (fd < 0) || ftruncate(fd, 8192)) {
		return -1;
	}
	srv.container = &container;
	srv.iommufd = &iommufd;
	for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
		cmd.flags = cases[i].flags;
		cmd.offset = cases[i].offset;
		err = upcie_server_type1_dma_map(&srv, fd, &cmd, 0, UPCIE_IPC_IOVA_POLICY_VA,
						 &iova, &desc, &cookie);
		if ((err != cases[i].want) || cookie) {
			printf("# FAILED: type1, %s; err(%d) want(%d)\n", cases[i].name, err,
			       cases[i].want);
			return -1;
		}
	}

	cmd.flags = UPCIE_IPC_DMA_MAP_FLAG_READ | UPCIE_IPC_DMA_MAP_FLAG_DMABUF;
	cmd.offset = 0;
	err = upcie_server_iommufd_dma_map(&srv, fd, &cmd, 0, UPCIE_IPC_IOVA_POLICY_ALLOC, &iova,
					   &desc, &cookie);
#ifdef IOMMU_IOAS_MAP_FILE
	if ((err == -EOPNOTSUPP) || !err) {
#else
	// Headers without the ioctl give iommufd_ioas_map_file() a stub that returns -ENOTSUP
	if (err != -ENOTSUP) {
#endif
		printf("# FAILED: iommufd, a dma-buf; err(%d)\n", err);
		return -1;
	}

	// An unmap the container fails leaves the mapping for DMA_UNMAP to try again
	{
		struct upcie_server_type1_map *m = calloc(1, sizeof(*m));
		struct upcie_server_map map = {.used = 1};
		unsigned char resident;

		assert(m);
		m->nbytes = 8192;
		m->va = mmap(NULL, m->nbytes, PROT_READ, MAP_SHARED, fd, 0);
		assert(m->va != MAP_FAILED);
		map.cookie = (uint64_t)(uintptr_t)m;
		map.status.iova = 0x100000;
		map.status.nbytes = m->nbytes;
		for (int i = 0; i < 2; ++i) {
			err = upcie_server_type1_dma_unmap(&srv, &map);
			if ((err != -ENOTTY) || mincore(m->va, 4096, &resident)) {
				printf("# FAILED: a failed unmap %d; err(%d) errno(%d)\n", i, err,
				       errno);
				return -1;
			}
		}
		munmap(m->va, m->nbytes);
		free(m);
		map.cookie = 0;
		err = upcie_server_type1_dma_unmap(&srv, &map);
		if (err != -EINVAL) {
			printf("# FAILED: an unmap of no mapping; err(%d)\n", err);
			return -1;
		}
	}
	close(fd);
	close(container.fd);

	return 0;
}

int
main(void)
{
	struct {
		const char *name;
		int (*fn)(void);
	} tests[] = {
		{"mediated_attach_gives_nothing_of_the_device",
		 test_mediated_attach_gives_nothing_of_the_device},
		{"a_delegated_client_is_told_so", test_a_delegated_client_is_told_so},
		{"a_client_has_32_channels", test_a_client_has_32_channels},
		{"channels_leave_descriptors_for_others",
		 test_channels_leave_descriptors_for_others},
		{"the_base_keeps_what_an_owner_at_its_bound_closes",
		 test_the_base_keeps_what_an_owner_at_its_bound_closes},
		{"a_stopped_device_frees_the_memory", test_a_stopped_device_frees_the_memory},
		{"term_tells_clients_before_release", test_term_tells_clients_before_release},
		{"an_owner_at_its_close_bound_is_not_read",
		 test_an_owner_at_its_close_bound_is_not_read},
		{"room_for_parked_descriptors_only_with_fd_close_full",
		 test_room_for_parked_descriptors_only_with_fd_close_full},
		{"a_mediated_client_gets_no_physical_address",
		 test_a_mediated_client_gets_no_physical_address},
		{"dma_map_needs_the_device_and_its_policy",
		 test_dma_map_needs_the_device_and_its_policy},
		{"the_status_hides_other_users", test_the_status_hides_other_users},
		{"a_channel_carries_the_domains_payload",
		 test_a_channel_carries_the_domains_payload},
		{"a_channel_is_in_order_when_the_domain_says_so",
		 test_a_channel_is_in_order_when_the_domain_says_so},
		{"channels_need_attach_and_powers_of_two",
		 test_channels_need_attach_and_powers_of_two},
		{"channel_memory_is_sealed", test_channel_memory_is_sealed},
		{"requests_complete_with_their_tags", test_requests_complete_with_their_tags},
		{"a_stale_handle_reaches_no_device", test_a_stale_handle_reaches_no_device},
		{"ranges_outside_the_region_are_refused",
		 test_ranges_outside_the_region_are_refused},
		{"access_follows_the_mapping", test_access_follows_the_mapping},
		{"operations_follow_the_domain", test_operations_follow_the_domain},
		{"a_held_region_is_not_unmapped", test_a_held_region_is_not_unmapped},
		{"credits_bound_what_is_taken", test_credits_bound_what_is_taken},
		{"a_broken_ring_ends_the_connection", test_a_broken_ring_ends_the_connection},
		{"a_request_takes_several_slots", test_a_request_takes_several_slots},
		{"a_client_that_does_not_reap_stalls_only_itself",
		 test_a_client_that_does_not_reap_stalls_only_itself},
		{"wakes_go_both_ways", test_wakes_go_both_ways},
		{"destroy_waits_for_the_device", test_destroy_waits_for_the_device},
		{"destroy_aborts_what_the_device_holds",
		 test_destroy_aborts_what_the_device_holds},
		{"a_departed_client_is_unmapped_after_the_device",
		 test_a_departed_client_is_unmapped_after_the_device},
		{"pinning_is_limited", test_pinning_is_limited},
		{"a_closed_wake_socket_ends_the_connection",
		 test_a_closed_wake_socket_ends_the_connection},
		{"mapping_needs_the_clients_access", test_mapping_needs_the_clients_access},
		{"a_full_map_table_holds_back_only_its_client",
		 test_a_full_map_table_holds_back_only_its_client},
		{"the_domain_holds_and_enters_regions", test_the_domain_holds_and_enters_regions},
		{"wake_notices_do_not_pile_up", test_wake_notices_do_not_pile_up},
		{"reaping_wakes_only_a_server_short_of_credits",
		 test_reaping_wakes_only_a_server_short_of_credits},
		{"a_client_may_ask_for_its_arrangement",
		 test_a_client_may_ask_for_its_arrangement},
		{"mediated_needs_a_pin_limit", test_mediated_needs_a_pin_limit},
		{"address_spaces_of_attachments_and_devices",
		 test_address_spaces_of_attachments_and_devices},
		{"an_attachment_s_address_space_ends_with_it",
		 test_an_attachment_s_address_space_ends_with_it},
		{"a_region_reaches_only_its_address_space",
		 test_a_region_reaches_only_its_address_space},
		{"a_delegated_client_lets_the_server_choose",
		 test_a_delegated_client_lets_the_server_choose},
		{"a_late_put_outlives_the_client", test_a_late_put_outlives_the_client},
		{"a_stranded_client_ends_once_its_device_is_removed",
		 test_a_stranded_client_ends_once_its_device_is_removed},
		{"a_stranded_client_ends_once_its_devices_are_reset",
		 test_a_stranded_client_ends_once_its_devices_are_reset},
		{"a_reset_frees_the_clients_stranded_before_it",
		 test_a_reset_frees_the_clients_stranded_before_it},
		{"a_reset_answered_on_another_thread_frees_clients",
		 test_a_reset_answered_on_another_thread_frees_clients},
		{"a_reset_sent_on_another_thread_frees_clients",
		 test_a_reset_sent_on_another_thread_frees_clients},
		{"a_failure_marked_during_a_reset_outlasts_it",
		 test_a_failure_marked_during_a_reset_outlasts_it},
		{"a_device_whose_bus_master_was_cleared_is_stopped",
		 test_a_device_whose_bus_master_was_cleared_is_stopped},
		{"an_owed_reset_holds_the_device_index",
		 test_an_owed_reset_holds_the_device_index},
		{"one_reset_of_a_device_is_owed_at_a_time",
		 test_one_reset_of_a_device_is_owed_at_a_time},
		{"a_kept_client_at_the_end_of_the_server",
		 test_a_kept_client_at_the_end_of_the_server},
		{"a_peers_descriptors_go_to_fd_close", test_a_peers_descriptors_go_to_fd_close},
		{"more_descriptors_than_agreed_end_the_connection",
		 test_more_descriptors_than_agreed_end_the_connection},
		{"a_failed_version_carries_the_servers_limits",
		 test_a_failed_version_carries_the_servers_limits},
		{"maps_give_way_to_the_domains_blob", test_maps_give_way_to_the_domains_blob},
		{"a_wait_ends_at_its_deadline_or_the_servers_close",
		 test_a_wait_ends_at_its_deadline_or_the_servers_close},
		{"a_wait_takes_the_completions_before_the_close",
		 test_a_wait_takes_the_completions_before_the_close},
		{"reap_takes_no_more_than_the_ring_holds",
		 test_reap_takes_no_more_than_the_ring_holds},
		{"place_stops_at_a_full_ring", test_place_stops_at_a_full_ring},
		{"take_sees_a_client_break_its_rings", test_take_sees_a_client_break_its_rings},
		{"a_taker_without_credits_asks_for_a_wakeup",
		 test_a_taker_without_credits_asks_for_a_wakeup},
		{"a_device_the_server_opened_serves_itself",
		 test_a_device_the_server_opened_serves_itself},
		{"the_mappers_of_an_address_space", test_the_mappers_of_an_address_space},
		{"a_waiting_client_is_woken_once", test_a_waiting_client_is_woken_once},
		{"a_failed_release_stops_the_device", test_a_failed_release_stops_the_device},
		{"dma_map_arguments_are_checked", test_dma_map_arguments_are_checked},
		{"an_answer_given_later_acts_as_one_given_at_once",
		 test_an_answer_given_later_acts_as_one_given_at_once},
		{"a_channel_the_domain_did_not_close_stays",
		 test_a_channel_the_domain_did_not_close_stays},
	};
	char dir[] = "/tmp/upcie-test-channel-XXXXXX";
	int nfailed = 0, status = 0;
	pid_t pid;

	assert(mkdtemp(dir));
	snprintf(g_path, sizeof(g_path), "%s/server.sock", dir);

	pid = fork();
	assert(pid >= 0);
	if (!pid) {
		serve();
	}
	for (int i = 0; (i < 1000) && access(g_path, F_OK); ++i) {
		usleep(1000);
	}

	for (size_t i = 0; i < sizeof(tests) / sizeof(*tests); ++i) {
		int err = tests[i].fn();

		printf("%s - %s\n", err ? "not ok" : "ok", tests[i].name);
		nfailed += err ? 1 : 0;
	}

	if (domain_say(DOMAIN_QUIT)) {
		kill(pid, SIGTERM);
	}
	assert(waitpid(pid, &status, 0) == pid);
	if (!WIFEXITED(status) || WEXITSTATUS(status)) {
		printf("# FAILED: the server exited with status(0x%x)\n", status);
		nfailed += 1;
	}
	rmdir(dir);

	return nfailed ? 1 : 0;
}
