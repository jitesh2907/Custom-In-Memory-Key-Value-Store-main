#include "protocol.h"
#include <algorithm>
#include <cctype>
#include <sstream>

namespace kvstore {

// ---------------- Response Implementation ----------------

Response Response::ok() {
    Response r;
    r.type_ = Type::STATUS;
    r.str_value_ = "OK";
    return r;
}

Response Response::status(const std::string& msg) {
    Response r;
    r.type_ = Type::STATUS;
    r.str_value_ = msg;
    return r;
}

Response Response::bulk_string(const std::string& val) {
    Response r;
    r.type_ = Type::BULK_STRING;
    r.str_value_ = val;
    return r;
}

Response Response::null_bulk() {
    Response r;
    r.type_ = Type::NULL_BULK;
    return r;
}

Response Response::integer(int64_t val) {
    Response r;
    r.type_ = Type::INTEGER;
    r.int_value_ = val;
    return r;
}

Response Response::error(const std::string& msg) {
    Response r;
    r.type_ = Type::ERR_MSG;
    r.str_value_ = msg;
    return r;
}

Response Response::array(const std::vector<std::string>& items) {
    Response r;
    r.type_ = Type::ARRAY;
    r.array_items_.reserve(items.size());
    for (const auto& item : items) {
        r.array_items_.push_back(Response::bulk_string(item));
    }
    return r;
}

Response Response::array(const std::vector<Response>& items) {
    Response r;
    r.type_ = Type::ARRAY;
    r.array_items_ = items;
    return r;
}

std::string Response::serialize() const {
    switch (type_) {
        case Type::STATUS:
            return "+" + str_value_ + "\r\n";
        case Type::BULK_STRING:
            return "$" + std::to_string(str_value_.size()) + "\r\n" + str_value_ + "\r\n";
        case Type::NULL_BULK:
            return "$-1\r\n";
        case Type::INTEGER:
            return ":" + std::to_string(int_value_) + "\r\n";
        case Type::ERR_MSG:
            if (str_value_.rfind("ERR", 0) == 0 || str_value_.rfind("WRONGTYPE", 0) == 0 || str_value_.rfind("OOM", 0) == 0) {
                return "-" + str_value_ + "\r\n";
            }
            return "-ERR " + str_value_ + "\r\n";
        case Type::ARRAY: {
            std::string out = "*" + std::to_string(array_items_.size()) + "\r\n";
            for (const auto& item : array_items_) {
                out += item.serialize();
            }
            return out;
        }
    }
    return "-ERR unknown response type\r\n";
}

// ---------------- ClientBuffer Implementation ----------------

void ClientBuffer::append(const char* data, size_t len) {
    buffer_.append(data, len);
}

void ClientBuffer::append(const std::string& data) {
    buffer_.append(data);
}

void ClientBuffer::clear() {
    buffer_.clear();
}

bool ClientBuffer::parse_line_tokens(const std::string& line, std::vector<std::string>& tokens, std::string& err) {
    tokens.clear();
    size_t i = 0;
    const size_t len = line.size();

    while (i < len) {
        // Skip leading whitespace
        while (i < len && std::isspace(static_cast<unsigned char>(line[i]))) {
            i++;
        }
        if (i >= len) break;

        std::string token;
        if (line[i] == '"' || line[i] == '\'') {
            char quote = line[i++];
            bool closed = false;
            while (i < len) {
                if (line[i] == '\\' && i + 1 < len) {
                    char next = line[i + 1];
                    if (next == 'n') token.push_back('\n');
                    else if (next == 'r') token.push_back('\r');
                    else if (next == 't') token.push_back('\t');
                    else if (next == '\\') token.push_back('\\');
                    else if (next == quote) token.push_back(quote);
                    else {
                        token.push_back('\\');
                        token.push_back(next);
                    }
                    i += 2;
                } else if (line[i] == quote) {
                    closed = true;
                    i++;
                    break;
                } else {
                    token.push_back(line[i++]);
                }
            }
            if (!closed) {
                err = "unbalanced quotes in command line";
                return false;
            }
        } else {
            // Unquoted token
            while (i < len && !std::isspace(static_cast<unsigned char>(line[i]))) {
                token.push_back(line[i++]);
            }
        }
        tokens.push_back(std::move(token));
    }
    return true;
}

ParseResult ClientBuffer::try_parse_resp_array(size_t& bytes_consumed) {
    bytes_consumed = 0;
    // Expected format: *<count>\r\n$<len>\r\n<data>\r\n...
    size_t crlf1 = buffer_.find("\r\n");
    if (crlf1 == std::string::npos) {
        return {ParseStatus::INCOMPLETE, std::nullopt, ""};
    }

    std::string count_str = buffer_.substr(1, crlf1 - 1);
    long long count = 0;
    try {
        count = std::stoll(count_str);
    } catch (...) {
        bytes_consumed = crlf1 + 2;
        return {ParseStatus::SYNTAX_ERROR, std::nullopt, "Protocol error: invalid multibulk length"};
    }

    if (count <= 0) {
        bytes_consumed = crlf1 + 2;
        return {ParseStatus::SYNTAX_ERROR, std::nullopt, "Protocol error: non-positive multibulk length"};
    }

    size_t offset = crlf1 + 2;
    std::vector<std::string> tokens;
    tokens.reserve(count);

    for (long long i = 0; i < count; ++i) {
        if (offset >= buffer_.size()) {
            return {ParseStatus::INCOMPLETE, std::nullopt, ""};
        }

        if (buffer_[offset] != '$') {
            bytes_consumed = offset;
            return {ParseStatus::SYNTAX_ERROR, std::nullopt, "Protocol error: expected '$' for bulk string"};
        }

        size_t next_crlf = buffer_.find("\r\n", offset);
        if (next_crlf == std::string::npos) {
            return {ParseStatus::INCOMPLETE, std::nullopt, ""};
        }

        std::string len_str = buffer_.substr(offset + 1, next_crlf - (offset + 1));
        long long blen = 0;
        try {
            blen = std::stoll(len_str);
        } catch (...) {
            bytes_consumed = next_crlf + 2;
            return {ParseStatus::SYNTAX_ERROR, std::nullopt, "Protocol error: invalid bulk length"};
        }

        if (blen < 0) {
            bytes_consumed = next_crlf + 2;
            return {ParseStatus::SYNTAX_ERROR, std::nullopt, "Protocol error: negative bulk length"};
        }

        size_t data_start = next_crlf + 2;
        size_t data_end = data_start + blen;
        size_t expected_total = data_end + 2; // +2 for trailing \r\n

        if (buffer_.size() < expected_total) {
            return {ParseStatus::INCOMPLETE, std::nullopt, ""};
        }

        if (buffer_[data_end] != '\r' || buffer_[data_end + 1] != '\n') {
            bytes_consumed = expected_total;
            return {ParseStatus::SYNTAX_ERROR, std::nullopt, "Protocol error: bulk string missing closing CRLF"};
        }

        tokens.push_back(buffer_.substr(data_start, blen));
        offset = expected_total;
    }

    bytes_consumed = offset;
    if (tokens.empty()) {
        return {ParseStatus::SYNTAX_ERROR, std::nullopt, "Protocol error: empty command"};
    }

    Command cmd;
    cmd.name = tokens[0];
    std::transform(cmd.name.begin(), cmd.name.end(), cmd.name.begin(), ::toupper);
    cmd.args.assign(tokens.begin() + 1, tokens.end());

    return {ParseStatus::SUCCESS, cmd, ""};
}

ParseResult ClientBuffer::try_parse_line(size_t& bytes_consumed) {
    bytes_consumed = 0;
    size_t crlf = buffer_.find("\r\n");
    if (crlf == std::string::npos) {
        return {ParseStatus::INCOMPLETE, std::nullopt, ""};
    }

    std::string line = buffer_.substr(0, crlf);
    bytes_consumed = crlf + 2;

    std::vector<std::string> tokens;
    std::string err;
    if (!parse_line_tokens(line, tokens, err)) {
        return {ParseStatus::SYNTAX_ERROR, std::nullopt, err};
    }

    if (tokens.empty()) {
        // Empty line (e.g. bare CRLF), consider it a no-op / skip
        return {ParseStatus::SUCCESS, std::nullopt, ""};
    }

    Command cmd;
    cmd.name = tokens[0];
    std::transform(cmd.name.begin(), cmd.name.end(), cmd.name.begin(), ::toupper);
    cmd.args.assign(tokens.begin() + 1, tokens.end());

    return {ParseStatus::SUCCESS, cmd, ""};
}

std::vector<ParseResult> ClientBuffer::parse_next_commands() {
    std::vector<ParseResult> results;

    while (!buffer_.empty()) {
        // Skip leading whitespace / newlines before command if not in RESP
        if (buffer_[0] == '\r' || buffer_[0] == '\n') {
            buffer_.erase(0, 1);
            continue;
        }

        size_t consumed = 0;
        ParseResult res;

        if (buffer_[0] == '*') {
            res = try_parse_resp_array(consumed);
        } else {
            res = try_parse_line(consumed);
        }

        if (res.status == ParseStatus::INCOMPLETE) {
            // Need more data from socket
            break;
        }

        // Advance buffer past consumed bytes
        if (consumed > 0) {
            buffer_.erase(0, consumed);
        }

        // Only append if it's not a skipped empty line
        if (res.status != ParseStatus::SUCCESS || res.command.has_value()) {
            results.push_back(std::move(res));
        }
    }

    return results;
}

ParseResult ClientBuffer::parse_single(const std::string& input) {
    ClientBuffer buf;
    buf.append(input);
    auto results = buf.parse_next_commands();
    if (results.empty()) {
        if (!buf.empty()) {
            return {ParseStatus::INCOMPLETE, std::nullopt, "Incomplete packet"};
        }
        return {ParseStatus::SUCCESS, std::nullopt, ""};
    }
    return results[0];
}

} // namespace kvstore
