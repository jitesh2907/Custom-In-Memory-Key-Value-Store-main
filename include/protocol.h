#pragma once

#include <string>
#include <vector>
#include <optional>
#include <cstdint>

namespace kvstore {

struct Command {
    std::string name; // Normalized to uppercase
    std::vector<std::string> args;

    bool operator==(const Command& other) const {
        return name == other.name && args == other.args;
    }
};

class Response {
public:
    enum class Type {
        STATUS,      // +OK\r\n
        BULK_STRING, // $len\r\nvalue\r\n
        NULL_BULK,   // $-1\r\n
        INTEGER,     // :integer\r\n
        ERR_MSG,     // -ERR message\r\n
        ARRAY        // *count\r\n...
    };

    static Response ok();
    static Response status(const std::string& msg);
    static Response bulk_string(const std::string& val);
    static Response null_bulk();
    static Response integer(int64_t val);
    static Response error(const std::string& msg);
    static Response array(const std::vector<std::string>& items);
    static Response array(const std::vector<Response>& items);

    Type get_type() const { return type_; }
    const std::string& get_string_value() const { return str_value_; }
    int64_t get_int_value() const { return int_value_; }
    const std::vector<Response>& get_array_items() const { return array_items_; }

    std::string serialize() const;

private:
    Type type_{Type::STATUS};
    std::string str_value_;
    int64_t int_value_{0};
    std::vector<Response> array_items_;
};

enum class ParseStatus {
    SUCCESS,
    INCOMPLETE,   // Needs more data from stream
    SYNTAX_ERROR  // Protocol syntax error
};

struct ParseResult {
    ParseStatus status{ParseStatus::INCOMPLETE};
    std::optional<Command> command{std::nullopt};
    std::string error_message;
};

class ClientBuffer {
public:
    ClientBuffer() = default;

    // Append incoming TCP stream data
    void append(const char* data, size_t len);
    void append(const std::string& data);

    // Extract all complete commands present in buffer
    // Returns list of ParseResult. Any incomplete command remains in buffer.
    std::vector<ParseResult> parse_next_commands();

    // Reset/clear buffer
    void clear();

    // Inspect remaining unparsed buffer
    const std::string& get_raw_buffer() const { return buffer_; }
    size_t size() const { return buffer_.size(); }
    bool empty() const { return buffer_.empty(); }

    // Static helper to parse a single line or RESP string
    static ParseResult parse_single(const std::string& input);

private:
    std::string buffer_;

    ParseResult try_parse_resp_array(size_t& bytes_consumed);
    ParseResult try_parse_line(size_t& bytes_consumed);
    static bool parse_line_tokens(const std::string& line, std::vector<std::string>& tokens, std::string& err);
};

} // namespace kvstore
