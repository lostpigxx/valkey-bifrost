// Valkey 9.1 ABI adapter. All calls here run on the server's main thread.
#include "valkeymodule.h"

extern int bf_submit(void *, unsigned, void **, int);
extern int bf_reply(void *, void *);
extern void bf_free(void *);
extern void bf_ready(void);
extern void bf_metrics(void *);

static unsigned long long disconnected, timed_out;

static int command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 2 || argc > 34) return ValkeyModule_WrongArity(ctx);
    if (ValkeyModule_GetSelectedDb(ctx) != 0)
        return ValkeyModule_ReplyWithError(ctx, "ERR only DB 0 is supported");
    int flags = ValkeyModule_GetContextFlags(ctx);
    if (flags & (VALKEYMODULE_CTX_FLAGS_DENY_BLOCKING | VALKEYMODULE_CTX_FLAGS_MULTI |
                 VALKEYMODULE_CTX_FLAGS_LUA | VALKEYMODULE_CTX_FLAGS_REPLICA |
                 VALKEYMODULE_CTX_FLAGS_REPLICATED))
        return ValkeyModule_ReplyWithError(ctx, "ERR unsupported Bifrost context");
    return bf_submit(ctx, ValkeyModule_ClusterKeySlot(argv[1]), (void **)argv, argc);
}

static int reply(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    (void)argv;
    (void)argc;
    return bf_reply(ctx, ValkeyModule_GetBlockedClientPrivateData(ctx));
}

static void release(ValkeyModuleCtx *ctx, void *data) {
    (void)ctx;
    bf_free(data);
}

// The completion pump still owns the handle after a disconnect or timeout.
// Valkey suppresses the reply but calls release after UnblockClient.
static void disconnect_client(ValkeyModuleCtx *ctx, ValkeyModuleBlockedClient *client) {
    (void)ctx;
    (void)client;
    disconnected++;
}

static int timeout_client(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    (void)argv;
    (void)argc;
    timed_out++;
    return ValkeyModule_ReplyWithError(ctx, "UNKNOWN timeout, pending write may commit");
}

void *bf_block(void *ctx, long long ms) {
    ValkeyModuleBlockedClient *bc = ValkeyModule_BlockClient(ctx, reply, timeout_client, release, ms);
    if (bc) ValkeyModule_SetDisconnectCallback(bc, disconnect_client);
    return bc;
}

void bf_complete(void *bc, void *result) {
    ValkeyModule_UnblockClient(bc, result);
}

static void on_ready(int fd, void *data, int mask) {
    (void)fd;
    (void)data;
    (void)mask;
    bf_ready();
}

void bf_metric(void *ctx, const char *name, unsigned long long n) {
    ValkeyModule_InfoAddFieldULongLong(ctx, name, n);
}

static void info(ValkeyModuleInfoCtx *ctx, int crash) {
    if (crash || ValkeyModule_InfoAddSection(ctx, NULL) != VALKEYMODULE_OK) return;
    bf_metric(ctx, "disconnects", disconnected);
    bf_metric(ctx, "client_timeouts", timed_out);
    bf_metrics(ctx);
}

int bf_init(void *ctx) {
    return ValkeyModule_Init(ctx, "bifrost", 1, VALKEYMODULE_APIVER_1);
}

int bf_register(void *ctx, int fd) {
    disconnected = timed_out = 0;
    const char *write = "write blocking deny-script";
    const char *reads[] = {"br.get", "br.result", "br.exists", "br.ttl", "br.pttl", "br.type",
                           "br.hget", "br.hexists", "br.hlen", "br.hstrlen", "br.hmget",
                           "br.hgetall", "br.hkeys", "br.hvals", "br.hscan",
                           "br.sismember", "br.scard", "br.smembers", "br.smismember", "br.sscan", NULL};
    const char *writes[] = {"br.set", "br.del", "br.incrby", "br.incr", "br.decr",
                            "br.expire", "br.pexpire", "br.persist", "br.getdel", "br.getex",
                            "br.hset", "br.hsetnx", "br.hdel", "br.hincrby",
                            "br.sadd", "br.srem", NULL};
    for (int i = 0; reads[i]; i++)
        if (ValkeyModule_CreateCommand(ctx, reads[i], command, "readonly blocking deny-script", 1, 1, 1))
            return VALKEYMODULE_ERR;
    for (int i = 0; writes[i]; i++)
        if (ValkeyModule_CreateCommand(ctx, writes[i], command, write, 1, 1, 1))
            return VALKEYMODULE_ERR;
    return ValkeyModule_CreateCommand(ctx, "br.mget", command, "readonly blocking deny-script", 1, -1, 1)
        || ValkeyModule_CreateCommand(ctx, "br.mset", command, write, 1, -1, 2)
        || ValkeyModule_RegisterInfoFunc(ctx, info)
        || ValkeyModule_EventLoopAdd(fd, VALKEYMODULE_EVENTLOOP_READABLE, on_ready, NULL);
}

int bf_unregister(int fd) {
    return ValkeyModule_EventLoopDel(fd, VALKEYMODULE_EVENTLOOP_READABLE);
}

const char *bf_arg(void *s, size_t *len) { return ValkeyModule_StringPtrLen(s, len); }
int bf_error(void *ctx, const char *s) { return ValkeyModule_ReplyWithError(ctx, s); }
int bf_ok(void *ctx) { return ValkeyModule_ReplyWithSimpleString(ctx, "OK"); }
int bf_type(void *ctx, const char *s) { return ValkeyModule_ReplyWithSimpleString(ctx, s); }
int bf_null(void *ctx) { return ValkeyModule_ReplyWithNull(ctx); }
int bf_number(void *ctx, long long n) { return ValkeyModule_ReplyWithLongLong(ctx, n); }
int bf_bytes(void *ctx, const char *s, size_t len) { return ValkeyModule_ReplyWithStringBuffer(ctx, s, len); }
int bf_array(void *ctx, long long len) { return ValkeyModule_ReplyWithArray(ctx, len); }
int bf_set(void *ctx, long long len) { return ValkeyModule_ReplyWithSet(ctx, len); }
int bf_map(void *ctx, long long len) { return ValkeyModule_ReplyWithMap(ctx, len); }
