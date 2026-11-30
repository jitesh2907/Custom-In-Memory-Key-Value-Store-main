#pragma once

#include "protocol.h"
#include "storage_engine.h"

namespace kvstore {

class AofManager;

class CommandRouter {
public:
    // Pure function decoupling command dispatch from transport
    static Response execute(const Command& cmd, StorageEngine& engine, AofManager* aof = nullptr, size_t connected_clients = 0);

private:
    static Response handle_set(const Command& cmd, StorageEngine& engine, AofManager* aof);
    static Response handle_get(const Command& cmd, StorageEngine& engine);
    static Response handle_del(const Command& cmd, StorageEngine& engine, AofManager* aof);
    static Response handle_expire(const Command& cmd, StorageEngine& engine, AofManager* aof);
    static Response handle_expireat(const Command& cmd, StorageEngine& engine, AofManager* aof);
    static Response handle_pexpireat(const Command& cmd, StorageEngine& engine, AofManager* aof);
    static Response handle_ttl(const Command& cmd, StorageEngine& engine);
    static Response handle_pttl(const Command& cmd, StorageEngine& engine);
    static Response handle_keys(const Command& cmd, StorageEngine& engine);
    static Response handle_info(const Command& cmd, StorageEngine& engine, AofManager* aof, size_t connected_clients);
    static Response handle_ping(const Command& cmd, StorageEngine& engine);
    static Response handle_bgrewriteaof(const Command& cmd, StorageEngine& engine, AofManager* aof);

    static bool match_pattern(const std::string& str, const std::string& pattern);
};

} // namespace kvstore
