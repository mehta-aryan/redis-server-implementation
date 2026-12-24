#include "parser.hpp"
#include <string>
#include <vector>
#include <sstream>

size_t Parser::parse_resp_array(const std::string& buffer, size_t pos, std::vector<std::string>& args) {
    if (pos >= buffer.size()) return 0;
    if (buffer[pos] != '*') return 0;
    size_t line_end = buffer.find("\r\n", pos);
    if (line_end == std::string::npos) return 0;

    int num_args = 0;
    try {
        std::string num_str = buffer.substr(pos + 1, line_end - (pos + 1));
        size_t used = 0;
        num_args = std::stoi(num_str, &used);
        if (used != num_str.size() || num_args < 0) return 0;
    } catch (...) {
        return 0;
    }

    size_t current_pos = line_end + 2;
    args.clear();

    for (int i = 0; i < num_args; ++i) {
        if (current_pos >= buffer.size()) return 0;

        if (buffer[current_pos] != '$') return 0;

        size_t len_end = buffer.find("\r\n", current_pos);
        if (len_end == std::string::npos) return 0;

        int arg_len = 0;
        try {
            std::string len_str = buffer.substr(current_pos + 1, len_end - (current_pos + 1));
            size_t used = 0;
            arg_len = std::stoi(len_str, &used);
            if (used != len_str.size() || arg_len < 0) return 0;
        } catch (...) {
            return 0;
        }

        size_t arg_start = len_end + 2;
        size_t ulen = static_cast<size_t>(arg_len);
        if (buffer.size() - arg_start < ulen + 2) return 0;

        args.push_back(buffer.substr(arg_start, ulen));
        current_pos = arg_start + ulen + 2;
    }

    return current_pos - pos;
}