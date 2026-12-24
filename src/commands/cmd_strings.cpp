#include "cmd_strings.hpp"
#include "../utils/utils.hpp"
#include "../db/structs/redis_string.hpp"
#include <stdexcept>
#include <iostream>
#include <limits>

std::string StringCommands::handle(Database& db, const std::vector<std::string>& args) {
    std::string command = to_upper(args[0]);
    std::string response;

    if (command == "SET" && args.size() >= 3) {
        std::string key = args[1];
        std::string val = args[2];
        long long expiry = 0;
        bool has_expiry = false;
        bool nx = false;

        auto parse_positive_ll = [](const std::string& s, long long& out) -> int {
            try {
                size_t used = 0;
                out = std::stoll(s, &used);
                if (used != s.size()) return -1;
            } catch (...) {
                return -1;
            }
            if (out <= 0) return -2;
            return 0;
        };

        for (size_t i = 3; i < args.size(); ++i) {
            std::string opt = to_upper(args[i]);
            if (opt == "EX" || opt == "PX" || opt == "PXAT") {
                if (has_expiry || i + 1 >= args.size()) {
                    return "-ERR syntax error\r\n";
                }
                long long num = 0;
                int status = parse_positive_ll(args[i + 1], num);
                if (status == -1) return "-ERR value is not an integer or out of range\r\n";
                if (status == -2) return "-ERR invalid expire time in 'set' command\r\n";

                if (opt == "EX") {
                    if (num > std::numeric_limits<long long>::max() / 1000) {
                        return "-ERR invalid expire time in 'set' command\r\n";
                    }
                    expiry = current_time_ms() + num * 1000;
                } else if (opt == "PX") {
                    expiry = current_time_ms() + num;
                } else { // PXAT
                    expiry = num;
                }
                has_expiry = true;
                i++;
            } else if (opt == "NX") {
                nx = true;
            } else {
                return "-ERR syntax error\r\n";
            }
        }

        bool did_set = true;
        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            if (nx) {
                auto it = db.kv_store.find(key);
                if (it != db.kv_store.end()) {
                    if (db.is_expired(it->second)) {
                        db.kv_store.erase(it);
                    } else {
                        did_set = false;
                    }
                }
            }

            if (did_set) {
                Entry entry;
                RedisString::set(entry, val);
                entry.expiry_at = expiry;
                db.kv_store[key] = entry;
            }
        }

        response = did_set ? "+OK\r\n" : "$-1\r\n";
    }

    else if (command == "GET" && args.size() >= 2) {
        std::string key = args[1];
        std::optional<std::string> val;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);
            
            if (it != db.kv_store.end()) {
                if (db.is_expired(it->second)) {
                    db.kv_store.erase(it);
                } else {
                    val = RedisString::get(it->second);
                    if (!val.has_value()) wrong_type = true;
                }
            }
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else if (val.has_value()) response = "$" + std::to_string(val->length()) + "\r\n" + val.value() + "\r\n";
        else response = "$-1\r\n";
    }
    else if (command == "INCR" && args.size() >= 2) {
        std::string key = args[1];
        long long new_val = 0;
        std::string error_msg;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);

            if (it != db.kv_store.end() && db.is_expired(it->second)) {
                db.kv_store.erase(it);
                it = db.kv_store.end();
            }

            try {
                if (it == db.kv_store.end()) {
                    Entry entry;
                    RedisString::set(entry, "0");
                    new_val = RedisString::incr(entry);
                    db.kv_store[key] = entry;
                } else {
                    new_val = RedisString::incr(it->second);
                }
            } 
            catch (const std::domain_error&) {
                error_msg = "-ERR value is not an integer or out of range\r\n";
            } 
            catch (const std::logic_error&) {
                error_msg = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
            }
        }

        if (!error_msg.empty()) response = error_msg;
        else response = ":" + std::to_string(new_val) + "\r\n";
    }
    else if (command == "SETBIT") {
        if (args.size() != 4) return "-ERR wrong number of arguments for 'setbit' command\r\n";

        std::string key = args[1];
        long long offset = -1;
        try {
            size_t used = 0;
            offset = std::stoll(args[2], &used);
            if (used != args[2].size()) offset = -1;
        } catch (...) {}

        // Redis limits bitmaps to 2^32 bits (512 MB)
        if (offset < 0 || offset > 4294967295LL) return "-ERR bit offset is not an integer or out of range\r\n";
        if (args[3] != "0" && args[3] != "1") return "-ERR bit is not an integer or out of range\r\n";

        int old_bit = 0;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);

            if (it != db.kv_store.end() && db.is_expired(it->second)) {
                db.kv_store.erase(it);
            }

            // A missing key becomes an empty string; an existing one keeps its TTL
            Entry& entry = db.kv_store[key];
            if (entry.type != VAL_STRING) wrong_type = true;
            else old_bit = RedisString::set_bit(entry, offset, args[3] == "1");
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else response = ":" + std::to_string(old_bit) + "\r\n";
    }
    else if (command == "GETBIT") {
        if (args.size() != 3) return "-ERR wrong number of arguments for 'getbit' command\r\n";

        std::string key = args[1];
        long long offset = -1;
        try {
            size_t used = 0;
            offset = std::stoll(args[2], &used);
            if (used != args[2].size()) offset = -1;
        } catch (...) {}

        if (offset < 0 || offset > 4294967295LL) return "-ERR bit offset is not an integer or out of range\r\n";

        int bit = 0;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);

            if (it != db.kv_store.end()) {
                if (db.is_expired(it->second)) db.kv_store.erase(it);
                else if (it->second.type != VAL_STRING) wrong_type = true;
                else bit = RedisString::get_bit(it->second, offset);
            }
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else response = ":" + std::to_string(bit) + "\r\n";
    }
    else if (command == "STRLEN") {
        if (args.size() != 2) return "-ERR wrong number of arguments for 'strlen' command\r\n";

        std::string key = args[1];
        size_t length = 0;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);

            if (it != db.kv_store.end()) {
                if (db.is_expired(it->second)) db.kv_store.erase(it);
                else if (it->second.type != VAL_STRING) wrong_type = true;
                else length = it->second.string_val.size();
            }
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else response = ":" + std::to_string(length) + "\r\n";
    }
    else if (command == "BITCOUNT") {
        if (args.size() < 2) return "-ERR wrong number of arguments for 'bitcount' command\r\n";
        if (args.size() != 2 && args.size() != 4) return "-ERR syntax error\r\n";

        std::string key = args[1];
        long long start = 0, end = -1; // whole string by default

        if (args.size() == 4) {
            try {
                start = std::stoll(args[2]);
                end = std::stoll(args[3]);
            } catch (...) { return "-ERR value is not an integer or out of range\r\n"; }
        }

        long long count = 0;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);

            if (it != db.kv_store.end()) {
                if (db.is_expired(it->second)) db.kv_store.erase(it);
                else if (it->second.type != VAL_STRING) wrong_type = true;
                else count = RedisString::bit_count(it->second, start, end);
            }
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else response = ":" + std::to_string(count) + "\r\n";
    }
    else if (command == "BITOP") {
        if (args.size() < 4) return "-ERR wrong number of arguments for 'bitop' command\r\n";
        std::string op = to_upper(args[1]);
        if (op != "AND" && op != "OR") return "-ERR syntax error\r\n";

        std::string dest = args[2];
        std::string result;
        bool wrong_type = false;

        {
            // One lock for reading the sources and writing the destination
            std::lock_guard<std::mutex> lock(db.kv_mutex);

            for (size_t i = 3; i < args.size(); ++i) {
                std::string source; // a missing key counts as an empty string
                auto it = db.kv_store.find(args[i]);

                if (it != db.kv_store.end()) {
                    if (db.is_expired(it->second)) db.kv_store.erase(it);
                    else if (it->second.type != VAL_STRING) { wrong_type = true; break; }
                    else source = it->second.string_val;
                }

                if (i == 3) result = source;
                else if (op == "AND") RedisString::bit_and(result, source);
                else RedisString::bit_or(result, source);
            }

            if (!wrong_type) {
                if (result.empty()) {
                    db.kv_store.erase(dest);
                } else {
                    Entry entry;
                    RedisString::set(entry, result);
                    db.kv_store[dest] = entry;
                }
            }
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else response = ":" + std::to_string(result.size()) + "\r\n";
    }
    else {
        response = "-ERR unknown command\r\n";
    }
    return response;
}