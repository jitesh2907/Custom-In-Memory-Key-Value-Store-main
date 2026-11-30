#pragma once

#include "protocol.h"
#include "storage_engine.h"

namespace kvstore {

class CommandRouter {
public:
    // Pure function decoupling command dispatch from transport
    static Response execute(const Command& cmd, StorageEngine& engine);

private:
    static Response handle_set(const Command& cmd, StorageEngine& engine);
    static Response handle_get(const Command& cmd, StorageEngine& engine);
    static Response handle_del(const Command& cmd, StorageEngine& engine);
    static Response handle_expire(const Command& cmd, StorageEngine& engine);
    static Response handle_ttl(const Command& cmd, StorageEngine& engine);
    static Response handle_keys(const Command& cmd, StorageEngine& engine);
    static Response handle_info(const Command& cmd, StorageEngine& engine);
    static Response handle_ping(const Command& cmd, StorageEngine& engine);

    static bool match_pattern(const std::string& str, const std::string& pattern);
};

} // namespace kvstore
