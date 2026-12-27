// Valkey 9.1 ABI adapter. All calls here run on the server's main thread.
#include "valkeymodule.h"
#include <strings.h>

extern unsigned long long bf_apply_positions(void **, int);
extern int bf_submit(void *, unsigned, void **, int);
extern int bf_reply(void *, void *);
extern void bf_free(void *);
extern void bf_ready(void);
extern void bf_metrics(void *);

static unsigned long long disconnected, timed_out;

static int submit_limit(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc, int first, int limit) {
    if (argc < 2 || argc > limit) return ValkeyModule_WrongArity(ctx);
    if (ValkeyModule_GetSelectedDb(ctx) != 0)
        return ValkeyModule_ReplyWithError(ctx, "ERR only DB 0 is supported");
    int flags = ValkeyModule_GetContextFlags(ctx);
    if (flags & (VALKEYMODULE_CTX_FLAGS_DENY_BLOCKING | VALKEYMODULE_CTX_FLAGS_MULTI |
                 VALKEYMODULE_CTX_FLAGS_LUA | VALKEYMODULE_CTX_FLAGS_REPLICA |
                 VALKEYMODULE_CTX_FLAGS_REPLICATED))
        return ValkeyModule_ReplyWithError(ctx, "ERR unsupported Bifrost context");
    return bf_submit(ctx, ValkeyModule_ClusterKeySlot(argv[first]), (void **)argv, argc);
}

static int submit(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc, int first) {
    return submit_limit(ctx, argv, argc, first, 48);
}

static int command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    return submit(ctx, argv, argc, 1);
}

// The variadic ID forms put the ID before all business arguments.
static int after_id(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 3) return ValkeyModule_WrongArity(ctx);
    return submit(ctx, argv, argc, 2);
}

// A routing key does not authorize enumeration of other names in the slot.
static int slot_scan(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    ValkeyModuleString *name = ValkeyModule_GetCurrentUserName(ctx);
    ValkeyModuleUser *user = name ? ValkeyModule_GetModuleUserFromUserName(name) : NULL;
    if (name) ValkeyModule_FreeString(ctx, name);
    int denied = !user || !ValkeyModule_ACLCheckKeyPrefixPermissions ||
        ValkeyModule_ACLCheckKeyPrefixPermissions(user, "", 0, VALKEYMODULE_CMD_KEY_ACCESS);
    if (user) ValkeyModule_FreeModuleUser(user);
    if (denied) return ValkeyModule_ReplyWithError(ctx, "NOPERM SLOTSCAN requires read access to all keys");
    return command(ctx, argv, argc);
}

// Keep ACL key discovery and variable-width APPLY parsing in one grammar.
static int apply(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (ValkeyModule_IsKeysPositionRequest(ctx)) {
        if (argc > 64) return VALKEYMODULE_OK;
        unsigned long long keys = bf_apply_positions((void **)argv, argc);
        for (int i = 2; i < argc; ++i)
            if (keys & (1ULL << i)) ValkeyModule_KeyAtPos(ctx, i);
        return VALKEYMODULE_OK;
    }
    if (argc < 5) return ValkeyModule_WrongArity(ctx);
    return submit_limit(ctx, argv, argc, 2, 64);
}

// n (key token value)* [CHECK m (key token)*] [ID request-id]
static int mcas(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    long long n, guards = 0;
    int positions = ValkeyModule_IsKeysPositionRequest(ctx);
    if (argc < 5 || ValkeyModule_StringToLongLong(argv[1], &n) ||
        n < 1 || n > 12 || argc < 2 + 3*n)
        return positions ? VALKEYMODULE_OK : ValkeyModule_WrongArity(ctx);
    int end = 2 + 3*n;
    if (argc >= end+2) {
        size_t len;
        const char *option = ValkeyModule_StringPtrLen(argv[end], &len);
        if (len == 5 && !strncasecmp(option, "CHECK", 5) &&
            (ValkeyModule_StringToLongLong(argv[end+1], &guards) || guards < 1 ||
             guards > 12-n || argc < end+2+2*guards))
            return positions ? VALKEYMODULE_OK : ValkeyModule_WrongArity(ctx);
    }
    if (positions) {
        for (int i = 2; i < end; i += 3) ValkeyModule_KeyAtPos(ctx, i);
        for (int i = 0; i < guards; ++i) ValkeyModule_KeyAtPos(ctx, end+2+2*i);
        return VALKEYMODULE_OK;
    }
    return submit(ctx, argv, argc, 2);
}

// Dynamic read commands start with numkeys. Never route on a count or option.
static int intercard(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    long long n;
    int positions = ValkeyModule_IsKeysPositionRequest(ctx);
    if (argc < 3 || ValkeyModule_StringToLongLong(argv[1], &n) || n < 1 ||
        n > 16 || argc < n + 2)
        return positions ? VALKEYMODULE_OK : ValkeyModule_WrongArity(ctx);
    if (positions) {
        for (int i = 2; i < n + 2; i++) ValkeyModule_KeyAtPos(ctx, i);
        return VALKEYMODULE_OK;
    }
    return submit(ctx, argv, argc, 2);
}

static int zstore(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    long long n;
    int positions = ValkeyModule_IsKeysPositionRequest(ctx);
    if (argc < 4 || ValkeyModule_StringToLongLong(argv[2], &n) || n < 1 ||
        n > 16 || argc < n + 3)
        return positions ? VALKEYMODULE_OK : ValkeyModule_WrongArity(ctx);
    if (positions) {
        ValkeyModule_KeyAtPos(ctx, 1);
        for (int i = 3; i < n + 3; i++) ValkeyModule_KeyAtPos(ctx, i);
        return VALKEYMODULE_OK;
    }
    return submit(ctx, argv, argc, 1);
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
    const char *reads[] = {"br.protection", "br.version", "br.getv", "br.hgetv", "br.hmgetv", "br.get", "br.result", "br.ttl", "br.pttl", "br.type",
                           "br.hget", "br.hexists", "br.hlen", "br.hstrlen", "br.hmget",
                           "br.hgetall", "br.hkeys", "br.hvals", "br.hscan",
                           "br.sismember", "br.scard", "br.smembers", "br.smismember", "br.sscan",
                           "br.zcard", "br.zscore", "br.zmscore", "br.zrange", "br.zrank",
                           "br.zrevrank", "br.zcount", "br.zscan",
                           "br.llen", "br.lindex", "br.lrange", "br.lpos", NULL};
    const char *writes[] = {"br.cas", "br.casdel", "br.casttl", "br.hcas", "br.set", "br.incrby", "br.incr", "br.decr",
                            "br.expire", "br.pexpire", "br.persist", "br.getdel", "br.getex",
                            "br.hset", "br.hsetnx", "br.hdel", "br.hincrby",
                            "br.sadd", "br.srem", "br.zadd", "br.zrem", "br.zincrby",
                            "br.zremrangebyrank", "br.zremrangebyscore",
                            "br.lpush", "br.rpush", "br.lpushx", "br.rpushx", "br.lpop", "br.rpop",
                            "br.lset", "br.ltrim", "br.lrem", "br.linsert",
                            "br.lpushid", "br.rpushid", "br.lpushxid", "br.rpushxid", NULL};
    for (int i = 0; reads[i]; i++)
        if (ValkeyModule_CreateCommand(ctx, reads[i], command, "readonly blocking deny-script", 1, 1, 1))
            return VALKEYMODULE_ERR;
    for (int i = 0; writes[i]; i++)
        if (ValkeyModule_CreateCommand(ctx, writes[i], command, write, 1, 1, 1))
            return VALKEYMODULE_ERR;
    const char *stores[] = {"br.del", "br.sunionstore", "br.sinterstore", "br.sdiffstore", NULL};
    for (int i = 0; stores[i]; i++)
        if (ValkeyModule_CreateCommand(ctx, stores[i], command, write, 1, -1, 1))
            return VALKEYMODULE_ERR;
    const char *algebra[] = {"br.mgetv", "br.mversion", "br.exists", "br.sunion", "br.sinter", "br.sdiff", NULL};
    for (int i = 0; algebra[i]; i++)
        if (ValkeyModule_CreateCommand(ctx, algebra[i], command, "readonly blocking deny-script", 1, -1, 1))
            return VALKEYMODULE_ERR;
    const char *zreads[] = {"br.zunion", "br.zinter", "br.zdiff", "br.zintercard", NULL};
    for (int i = 0; zreads[i]; i++)
        if (ValkeyModule_CreateCommand(ctx, zreads[i], intercard,
                                      "readonly blocking deny-script getkeys-api", 0, 0, 0))
            return VALKEYMODULE_ERR;
    const char *zstores[] = {"br.zunionstore", "br.zinterstore", "br.zdiffstore", NULL};
    for (int i = 0; zstores[i]; i++)
        if (ValkeyModule_CreateCommand(ctx, zstores[i], zstore,
                                      "write blocking deny-script getkeys-api", 0, 0, 0))
            return VALKEYMODULE_ERR;
    return ValkeyModule_CreateCommand(ctx, "br.smove", command, write, 1, 2, 1)
        || ValkeyModule_CreateCommand(ctx, "br.delid", after_id, write, 2, -1, 1)
        || ValkeyModule_CreateCommand(ctx, "br.msetnxid", after_id, write, 2, -1, 2)
        || ValkeyModule_CreateCommand(ctx, "br.copy", command, write, 1, 2, 1)
        || ValkeyModule_CreateCommand(ctx, "br.rename", command, write, 1, 2, 1)
        || ValkeyModule_CreateCommand(ctx, "br.renamenx", command, write, 1, 2, 1)
        || ValkeyModule_CreateCommand(ctx, "br.lmove", command, write, 1, 2, 1)
        || ValkeyModule_CreateCommand(ctx, "br.rpoplpush", command, write, 1, 2, 1)
        || ValkeyModule_CreateCommand(ctx, "br.applyv", apply, "write blocking deny-script getkeys-api", 0, 0, 0)
        || ValkeyModule_CreateCommand(ctx, "br.apply", apply, "write blocking deny-script getkeys-api", 0, 0, 0)
        || ValkeyModule_CreateCommand(ctx, "br.mcas", mcas, "write blocking deny-script getkeys-api", 0, 0, 0)
        || ValkeyModule_CreateCommand(ctx, "br.sintercard", intercard,
                                       "readonly blocking deny-script getkeys-api", 0, 0, 0)
        || ValkeyModule_CreateCommand(ctx, "br.mget", command, "readonly blocking deny-script", 1, -1, 1)
        || ValkeyModule_CreateCommand(ctx, "br.mset", command, write, 1, -1, 2)
        || ValkeyModule_CreateCommand(ctx, "br.msetnx", command, write, 1, -1, 2)
        || ValkeyModule_CreateCommand(ctx, "br.slotscan", slot_scan, "readonly blocking deny-script", 1, 1, 1)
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
int bf_null_array(void *ctx) { return ValkeyModule_ReplyWithNullArray(ctx); }
int bf_resp3(void *ctx) { return (ValkeyModule_GetContextFlags(ctx) & VALKEYMODULE_CTX_FLAGS_RESP3) != 0; }
int bf_scan_score(void *ctx, double n) {
    ValkeyModuleString *s = ValkeyModule_CreateStringFromDouble(ctx, n);
    int rc = ValkeyModule_ReplyWithString(ctx, s);
    ValkeyModule_FreeString(ctx, s);
    return rc;
}
int bf_score(void *ctx, double n) { return ValkeyModule_ReplyWithDouble(ctx, n); }
int bf_number(void *ctx, long long n) { return ValkeyModule_ReplyWithLongLong(ctx, n); }
int bf_bytes(void *ctx, const char *s, size_t len) { return ValkeyModule_ReplyWithStringBuffer(ctx, s, len); }
int bf_array(void *ctx, long long len) { return ValkeyModule_ReplyWithArray(ctx, len); }
int bf_set(void *ctx, long long len) { return ValkeyModule_ReplyWithSet(ctx, len); }
int bf_map(void *ctx, long long len) { return ValkeyModule_ReplyWithMap(ctx, len); }
