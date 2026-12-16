#pragma once
#include "../object.hpp"
#include <string>
#include <optional>
#include <stdexcept>
#include <algorithm>
#include <bitset>

class RedisString {
public:
    static void set(Entry& entry, const std::string& value) {
        entry.type = VAL_STRING;
        entry.string_val = value;
    }

    static std::optional<std::string> get(const Entry& entry) {
        if (entry.type != VAL_STRING) return std::nullopt;
        return entry.string_val;
    }

    static long long incr(Entry& entry, long long increment = 1) {
        if (entry.type != VAL_STRING) {
            throw std::logic_error("WRONGTYPE");
        }
        
        long long val;
        try {
            val = std::stoll(entry.string_val);
        } catch (...) {
            throw std::domain_error("NOT_INT");
        }

        val += increment;
        entry.string_val = std::to_string(val);
        return val;
    }

    // Offset 0 is the most significant bit of the first byte.
    static int set_bit(Entry& entry, size_t offset, int bit) {
        size_t byte_index = offset / 8;
        if (byte_index >= entry.string_val.size()) {
            entry.string_val.resize(byte_index + 1, '\0');
        }

        unsigned char mask = 0x80 >> (offset % 8);
        unsigned char byte = static_cast<unsigned char>(entry.string_val[byte_index]);
        int old_bit = (byte & mask) ? 1 : 0;

        if (bit) byte |= mask;
        else byte &= ~mask;

        entry.string_val[byte_index] = static_cast<char>(byte);
        return old_bit;
    }

    // Bits past the end of the string read as 0.
    static int get_bit(const Entry& entry, size_t offset) {
        size_t byte_index = offset / 8;
        if (byte_index >= entry.string_val.size()) return 0;

        unsigned char byte = static_cast<unsigned char>(entry.string_val[byte_index]);
        return (byte & (0x80 >> (offset % 8))) ? 1 : 0;
    }

    // Counts set bits in the inclusive byte range [start, end].
    // Negative indexes count back from the end of the string.
    static long long bit_count(const Entry& entry, long long start, long long end) {
        if (start < 0 && end < 0 && start > end) return 0;

        long long len = static_cast<long long>(entry.string_val.size());
        if (start < 0) start = std::max(start + len, 0LL);
        if (end < 0) end = std::max(end + len, 0LL);
        if (end >= len) end = len - 1;

        long long count = 0;
        for (long long i = start; i <= end; ++i) {
            count += std::bitset<8>(static_cast<unsigned char>(entry.string_val[i])).count();
        }
        return count;
    }

    // result &= source, with the shorter string treated as zero-padded.
    static void bit_and(std::string& result, const std::string& source) {
        if (source.size() > result.size()) result.resize(source.size(), '\0');
        for (size_t i = 0; i < result.size(); ++i) {
            result[i] &= i < source.size() ? source[i] : '\0';
        }
    }

    // result |= source, with the shorter string treated as zero-padded.
    static void bit_or(std::string& result, const std::string& source) {
        if (source.size() > result.size()) result.resize(source.size(), '\0');
        for (size_t i = 0; i < source.size(); ++i) {
            result[i] |= source[i];
        }
    }
};