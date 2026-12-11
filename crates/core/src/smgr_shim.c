#include "postgres.h"

#include "catalog/pg_tablespace_d.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/aio.h"
#include "storage/latch.h"
#include "storage/shmem.h"
#include "storage/smgr.h"
#include "utils/injection_point.h"
#include "utils/wait_event.h"

#if !defined(PG_SPD_SMGR_API_VERSION) || PG_SPD_SMGR_API_VERSION != 2
#error "pg_spd requires its patched PG19 smgr API; rebuild PostgreSQL with just init"
#endif

typedef enum SpdOperation
{
	SPD_OPEN,
	SPD_CLOSE,
	SPD_CREATE,
	SPD_EXISTS,
	SPD_UNLINK,
	SPD_EXTEND,
	SPD_ZEROEXTEND,
	SPD_PREFETCH,
	SPD_MAXCOMBINE,
	SPD_READV,
	SPD_STARTREADV,
	SPD_WRITEV,
	SPD_WRITEBACK,
	SPD_NBLOCKS,
	SPD_TRUNCATE,
	SPD_IMMEDSYNC,
	SPD_REGISTERSYNC,
	SPD_FD,
	SPD_SYNC_READV,
	SPD_OPERATION_COUNT
} SpdOperation;

typedef struct SpdCounter
{
	pg_atomic_uint64 calls;
	pg_atomic_uint64 blocks;
	pg_atomic_uint64 checkpointer_calls;
	pg_atomic_uint64 startup_calls;
} SpdCounter;

/* Plain snapshot layout shared with Rust; PostgreSQL atomics remain in C. */
typedef struct SpdCounterSnapshot
{
	uint64		calls;
	uint64		blocks;
	uint64		checkpointer_calls;
	uint64		startup_calls;
} SpdCounterSnapshot;

static const char *const operation_names[] = {
	"open", "close", "create", "exists", "unlink", "extend", "zeroextend",
	"prefetch", "maxcombine", "readv", "startreadv", "writev", "writeback",
	"nblocks", "truncate", "immedsync", "registersync", "fd", "sync_readv"
};
StaticAssertDecl(lengthof(operation_names) == SPD_OPERATION_COUNT,
				 "operation names and counters must match");

static SpdCounter *counters;
static f_smgr md;
static int *tablespace_oid;
static bool *sync_reads;

void pg_spd_smgr_install(int *target, bool *enable_sync_reads);
int pg_spd_smgr_stats_count(void);
const char *pg_spd_smgr_stats_read(int operation, SpdCounterSnapshot *snapshot);
bool pg_spd_ipc_wait(int fd, long timeout_ms);

bool
pg_spd_ipc_wait(int fd, long timeout_ms)
{
	static uint32 wait_event;
	int			events;

	if (wait_event == 0)
		wait_event = WaitEventExtensionNew("PgSpdIpc");
	ResetLatch(MyLatch);
	CHECK_FOR_INTERRUPTS();
	events = WaitLatchOrSocket(MyLatch,
							   WL_LATCH_SET | WL_SOCKET_READABLE |
							   WL_TIMEOUT | WL_POSTMASTER_DEATH,
							   fd, timeout_ms, wait_event);
	return (events & WL_POSTMASTER_DEATH) == 0;
}

static void
spd_shmem_request(void *arg)
{
	(void) arg;
	ShmemRequestStruct(.name = "pg_spd smgr counters",
					   .size = sizeof(SpdCounter) * SPD_OPERATION_COUNT,
					   .ptr = (void **) &counters);
}

static void
spd_shmem_init(void *arg)
{
	(void) arg;
	for (int i = 0; i < SPD_OPERATION_COUNT; i++)
	{
		pg_atomic_init_u64(&counters[i].calls, 0);
		pg_atomic_init_u64(&counters[i].blocks, 0);
		pg_atomic_init_u64(&counters[i].checkpointer_calls, 0);
		pg_atomic_init_u64(&counters[i].startup_calls, 0);
	}
}

static const ShmemCallbacks spd_shmem_callbacks = {
	.request_fn = spd_shmem_request,
	.init_fn = spd_shmem_init,
};

static void
spd_count(SpdOperation operation, BlockNumber blocks)
{
	if (counters == NULL)
		elog(PANIC, "pg_spd counters are not initialized");
	pg_atomic_fetch_add_u64(&counters[operation].calls, 1);
	pg_atomic_fetch_add_u64(&counters[operation].blocks, blocks);
	if (AmCheckpointerProcess())
		pg_atomic_fetch_add_u64(&counters[operation].checkpointer_calls, 1);
	if (AmStartupProcess())
		pg_atomic_fetch_add_u64(&counters[operation].startup_calls, 1);
}

static bool
spd_owns(RelFileLocatorBackend rlocator)
{
	return *tablespace_oid > 0 &&
		rlocator.locator.spcOid == (Oid) *tablespace_oid &&
		!RelFileLocatorBackendIsTemp(rlocator);
}

/* Count attempts, preserving md's return values, errors, and AIO completion. */
#define SPD_VOID(name, operation, blocks, parameters, arguments) \
	static void spd_##name parameters \
	{ \
		spd_count(operation, blocks); \
		md.smgr_##name arguments; \
	}

#define SPD_RETURN(type, name, operation, parameters, arguments) \
	static type spd_##name parameters \
	{ \
		spd_count(operation, 0); \
		return md.smgr_##name arguments; \
	}

SPD_VOID(open, SPD_OPEN, 0,
		 (SMgrRelation reln), (reln))
SPD_VOID(close, SPD_CLOSE, 0,
		 (SMgrRelation reln, ForkNumber forknum), (reln, forknum))
SPD_VOID(create, SPD_CREATE, 0,
		 (SMgrRelation reln, ForkNumber forknum, bool isRedo),
		 (reln, forknum, isRedo))
SPD_RETURN(bool, exists, SPD_EXISTS,
		   (SMgrRelation reln, ForkNumber forknum), (reln, forknum))
SPD_VOID(unlink, SPD_UNLINK, 0,
		 (RelFileLocatorBackend rlocator, ForkNumber forknum, bool isRedo),
		 (rlocator, forknum, isRedo))
SPD_VOID(extend, SPD_EXTEND, 1,
		 (SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		  const void *buffer, bool skipFsync),
		 (reln, forknum, blocknum, buffer, skipFsync))
SPD_VOID(zeroextend, SPD_ZEROEXTEND, nblocks,
		 (SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		  int nblocks, bool skipFsync),
		 (reln, forknum, blocknum, nblocks, skipFsync))
SPD_RETURN(bool, prefetch, SPD_PREFETCH,
		   (SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, int nblocks),
		   (reln, forknum, blocknum, nblocks))
SPD_RETURN(uint32, maxcombine, SPD_MAXCOMBINE,
		   (SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum),
		   (reln, forknum, blocknum))
SPD_VOID(readv, SPD_READV, nblocks,
		 (SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		  void **buffers, BlockNumber nblocks),
		 (reln, forknum, blocknum, buffers, nblocks))
SPD_VOID(writev, SPD_WRITEV, nblocks,
		 (SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		  const void **buffers, BlockNumber nblocks, bool skipFsync),
		 (reln, forknum, blocknum, buffers, nblocks, skipFsync))
SPD_VOID(writeback, SPD_WRITEBACK, nblocks,
		 (SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum,
		  BlockNumber nblocks),
		 (reln, forknum, blocknum, nblocks))
SPD_RETURN(BlockNumber, nblocks, SPD_NBLOCKS,
		   (SMgrRelation reln, ForkNumber forknum), (reln, forknum))
SPD_VOID(truncate, SPD_TRUNCATE, 0,
		 (SMgrRelation reln, ForkNumber forknum, BlockNumber old_blocks,
		  BlockNumber nblocks),
		 (reln, forknum, old_blocks, nblocks))
SPD_VOID(immedsync, SPD_IMMEDSYNC, 0,
		 (SMgrRelation reln, ForkNumber forknum), (reln, forknum))
SPD_VOID(registersync, SPD_REGISTERSYNC, 0,
		 (SMgrRelation reln, ForkNumber forknum), (reln, forknum))
SPD_RETURN(int, fd, SPD_FD,
		   (SMgrRelation reln, ForkNumber forknum, BlockNumber blocknum, uint32 *off),
		   (reln, forknum, blocknum, off))

static void
spd_startreadv(PgAioHandle *ioh, SMgrRelation reln, ForkNumber forknum,
			  BlockNumber blocknum, void **buffers, BlockNumber nblocks)
{
	spd_count(SPD_STARTREADV, nblocks);
	if (!*sync_reads)
	{
		md.smgr_startreadv(ioh, reln, forknum, blocknum, buffers, nblocks);
		return;
	}

	pgaio_io_set_target_smgr(ioh, reln, forknum, blocknum, nblocks, false);
	/* This spike retains md's byte-result conversion and error reporter. */
	pgaio_io_register_callbacks(ioh, PGAIO_HCB_MD_READV, 0);
	spd_count(SPD_SYNC_READV, nblocks);
	INJECTION_POINT("pg-spd-sync-read-before", NULL);
	INJECTION_POINT("pg-spd-sync-read-error", NULL);
	md.smgr_readv(reln, forknum, blocknum, buffers, nblocks);
	pgaio_io_complete_readv_sync(ioh, nblocks * BLCKSZ);
}

void
pg_spd_smgr_install(int *target, bool *enable_sync_reads)
{
	f_smgr		wrapper;

	if (*target == DEFAULTTABLESPACE_OID || *target == GLOBALTABLESPACE_OID)
		ereport(ERROR,
				(errmsg("pg_spd cannot route a built-in tablespace"),
				 errhint("Use the OID of a dedicated experimental tablespace.")));
	tablespace_oid = target;
	sync_reads = enable_sync_reads;
	if (*sync_reads && io_method != IOMETHOD_SYNC)
		ereport(ERROR,
				(errmsg("pg_spd.sync_reads requires io_method=sync")));
	md = *smgrget(SMGR_MD);
	wrapper = md;
	wrapper.smgr_name = "pg_spd_md";
	/* The built-in manager already initializes and shuts down md. */
	wrapper.smgr_init = NULL;
	wrapper.smgr_shutdown = NULL;
	wrapper.smgr_owns = spd_owns;
	wrapper.smgr_open = spd_open;
	wrapper.smgr_close = spd_close;
	wrapper.smgr_create = spd_create;
	wrapper.smgr_exists = spd_exists;
	wrapper.smgr_unlink = spd_unlink;
	wrapper.smgr_extend = spd_extend;
	wrapper.smgr_zeroextend = spd_zeroextend;
	wrapper.smgr_prefetch = spd_prefetch;
	wrapper.smgr_maxcombine = spd_maxcombine;
	wrapper.smgr_readv = spd_readv;
	wrapper.smgr_startreadv = spd_startreadv;
	wrapper.smgr_writev = spd_writev;
	wrapper.smgr_writeback = spd_writeback;
	wrapper.smgr_nblocks = spd_nblocks;
	wrapper.smgr_truncate = spd_truncate;
	wrapper.smgr_immedsync = spd_immedsync;
	wrapper.smgr_registersync = spd_registersync;
	wrapper.smgr_fd = spd_fd;
	smgrregister(&wrapper);
	RegisterShmemCallbacks(&spd_shmem_callbacks);
}

int
pg_spd_smgr_stats_count(void)
{
	return SPD_OPERATION_COUNT;
}

const char *
pg_spd_smgr_stats_read(int operation, SpdCounterSnapshot *snapshot)
{
	if (counters == NULL)
		elog(ERROR, "pg_spd must be loaded via shared_preload_libraries");
	if (operation < 0 || operation >= SPD_OPERATION_COUNT)
		elog(ERROR, "invalid pg_spd counter index %d", operation);
	snapshot->calls = pg_atomic_read_u64(&counters[operation].calls);
	snapshot->blocks = pg_atomic_read_u64(&counters[operation].blocks);
	snapshot->checkpointer_calls =
		pg_atomic_read_u64(&counters[operation].checkpointer_calls);
	snapshot->startup_calls =
		pg_atomic_read_u64(&counters[operation].startup_calls);
	return operation_names[operation];
}
