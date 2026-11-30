#include "command_router.h"
#include <algorithm>
#include <cctype>
#include <sstream>

namespace kvstore {

bool CommandRouter::match_pattern(const std::string& str, const std::string& pattern) {
    if (pattern.empty() || pattern == "*") {
        return true;
    }
    size_t s = 0, p = 0;
    size_t star_idx = std::string::npos, match = 0;

    while (s < str.size()) {
        if (p < pattern.size() && (pattern[p] == '?' || pattern[p] == str[s])) {
            s++;
            p++;
        } else if (p < pattern.size() && pattern[p] == '*') {
            star_idx = p;
            match = s;
            p++;
        } else if (star_idx != std::string::npos) {
            p = star_idx + 1;
            match++;
            s = match;
        } else {
            return false;
        }
    }

    while (p < pattern.size() && pattern[p] == '*') {
        p++;
    }

    return p == pattern.size();
}

Response CommandRouter::execute(const Command& cmd, StorageEngine& engine) {
    if (cmd.name == "PING") {
        return handle_ping(cmd, engine);
    } else if (cmd.name == "SET") {
        return handle_set(cmd, engine);
    } else if (cmd.name == "GET") {
        return handle_get(cmd, engine);
    } else if (cmd.name == "DEL") {
        return handle_del(cmd, engine);
    } else if (cmd.name == "EXPIRE") {
        return handle_expire(cmd, engine);
    } else if (cmd.name == "TTL") {
        return handle_ttl(cmd, engine);
    } else if (cmd.name == "KEYS") {
        return handle_keys(cmd, engine);
    } else if (cmd.name == "INFO") {
        return handle_info(cmd, engine);
    }
    return Response::error("unknown command '" + cmd.name + "'");
}

Response CommandRouter::handle_ping(const Command& cmd, StorageEngine& /*engine*/) {
    if (cmd.args.empty()) {
        return Response::status("PONG");
    } else if (cmd.args.size() == 1) {
        return Response::bulk_string(cmd.args[0]);
    }
    return Response::error("wrong number of arguments for 'ping' command");
}

Response CommandRouter::handle_set(const Command& cmd, StorageEngine& engine) {
    if (cmd.args.size() != 2 && cmd.args.size() != 4) {
        return Response::error("syntax error");
    }

    const std::string& key = cmd.args[0];
    const std::string& val = cmd.args[1];
    std::optional<int64_t> ttl_seconds = std::nullopt;

    if (cmd.args.size() == 4) {
        std::string opt = cmd.args[2];
        std::transform(opt.begin(), opt.end(), opt.begin(), ::toupper);
        if (opt != "EX") {
            return Response::error("syntax error");
        }
        try {
            size_t idx = 0;
            long long sec = std::stoll(cmd.args[3], &idx);
            if (idx != cmd.args[3].size() || sec <= 0) {
                return Response::error("invalid expire time in 'set' command");
            }
            ttl_seconds = sec;
        } catch (...) {
            return Response::error("value is not an integer or out of range");
        }
    }

    bool success = engine.set(key, val, ttl_seconds);
    if (!success) {
        return Response::error("OOM command not allowed when used memory > 'maxmemory' or item exceeds max capacity");
    }

    return Response::ok();
}

Response CommandRouter::handle_get(const Command& cmd, StorageEngine& engine) {
    if (cmd.args.size() != 1) {
        return Response::error("wrong number of arguments for 'get' command");
    }

    auto val = engine.get(cmd.args[0]);
    if (val.has_value()) {
        return Response::bulk_string(*val);
    }
    return Response::null_bulk();
}

Response CommandRouter::handle_del(const Command& cmd, StorageEngine& engine) {
    if (cmd.args.empty()) {
        return Response::error("wrong number of arguments for 'del' command");
    }

    int64_t deleted_count = 0;
    for (const auto& key : cmd.args) {
        if (engine.del(key)) {
            deleted_count++;
        }
    }

    return Response::integer(deleted_count);
}

Response CommandRouter::handle_expire(const Command& cmd, StorageEngine& engine) {
    if (cmd.args.size() != 2) {
        return Response::error("wrong number of arguments for 'expire' command");
    }

    int64_t seconds = 0;
    try {
        size_t idx = 0;
        long long s = std::stoll(cmd.args[1], &idx);
        if (idx != cmd.args[1].size() || s <= 0) {
            return Response::integer(0); // Non-positive expire in Redis either deletes or returns 0
        }
        seconds = s;
    } catch (...) {
        return Response::error("value is not an integer or out of range");
    }

    bool success = engine.expire(cmd.args[0], seconds);
    return Response::integer(success ? 1 : 0);
}

Response CommandRouter::handle_ttl(const Command& cmd, StorageEngine& engine) {
    if (cmd.args.size() != 1) {
        return Response::error("wrong number of arguments for 'ttl' command");
    }

    int64_t t = engine.ttl(cmd.args[0]);
    return Response::integer(t);
}

Response CommandRouter::handle_keys(const Command& cmd, StorageEngine& engine) {
    if (cmd.args.size() > 1) {
        return Response::error("wrong number of arguments for 'keys' command");
    }

    std::string pattern = cmd.args.empty() ? "*" : cmd.args[0];
    auto all_keys = engine.keys();

    std::vector<std::string> matched_keys;
    for (const auto& k : all_keys) {
        if (match_pattern(k, pattern)) {
            matched_keys.push_back(k);
        }
    }

    return Response::array(matched_keys);
}

Response CommandRouter::handle_info(const Command& cmd, StorageEngine& engine) {
    if (cmd.args.size() > 1) {
        return Response::error("wrong number of arguments for 'info' command");
    }

    EngineStats stats = engine.get_stats();

    std::ostringstream ss;
    ss << "# Server\r\n";
    ss << "redis_version:RESP-Lite-1.0.0\r\n";
    ss << "os:Windows\r\n";
    ss << "\r\n# Memory\r\n";
    ss << "used_memory:" << stats.current_bytes << "\r\n";
    ss << "max_memory:" << stats.max_bytes << "\r\n";
    ss << "\r\n# Stats\r\n";
    ss << "total_keys:" << stats.key_count << "\r\n";
    ss << "keyspace_hits:" << stats.hits << "\r\n";
    ss << "keyspace_misses:" << stats.misses << "\r\n";
    ss << "evicted_keys:" << stats.evictions << "\r\n";
    ss << "expired_keys_passive:" << stats.expired_passive << "\r\n";
    ss << "expired_keys_active:" << stats.expired_active << "\r\n";

    return Response::bulk_string(ss.str());
}

} // namespace kvstore
