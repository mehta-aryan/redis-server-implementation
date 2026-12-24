#include "cmd_lists.hpp"
#include "../utils/utils.hpp"
#include "../db/structs/redis_list.hpp"
#include "../server/client.hpp"
#include <iostream>
#include <memory>
#include <chrono>
#include <cerrno>
#include <poll.h>
#include <sys/socket.h>

namespace {

bool is_client_connected(int fd) {
    if (fd < 0) return false;

    struct pollfd pfd;
    pfd.fd = fd;
    pfd.events = POLLIN;
#ifdef POLLRDHUP
    pfd.events |= POLLRDHUP;
#endif
    pfd.revents = 0;

    int rc;
    do {
        rc = poll(&pfd, 1, 0);
    } while (rc < 0 && errno == EINTR);

    if (rc < 0) return false;
    if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) return false;
#ifdef POLLRDHUP
    if (pfd.revents & POLLRDHUP) return false;
#endif
    if (pfd.revents & POLLIN) {
        char buf;
        ssize_t n;
        do {
            n = recv(fd, &buf, 1, MSG_PEEK | MSG_DONTWAIT);
        } while (n < 0 && errno == EINTR);

        if (n == 0) return false;
        if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) return false;
    }
    return true;
}

} // namespace

std::string ListCommands::handle(Database& db, std::shared_ptr<Client> client, const std::vector<std::string>& args) {
    std::string command = to_upper(args[0]);
    std::string response;

    auto check_expiry = [&](std::unordered_map<std::string, Entry>::iterator& it) {
        if (it != db.kv_store.end() && db.is_expired(it->second)) {
            db.kv_store.erase(it);
            it = db.kv_store.end();
        }
    };

    if (command == "RPUSH" && args.size() >= 3) {
        std::string key = args[1];
        int list_size = 0;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);
            check_expiry(it);
            
            if (it == db.kv_store.end()) {
                Entry entry;
                entry.type = VAL_LIST;
                for (size_t i = 2; i < args.size(); ++i) RedisList::push_back(entry, args[i]);
                list_size = RedisList::size(entry);
                db.kv_store[key] = entry;
            } else {
                if (it->second.type != VAL_LIST) wrong_type = true;
                else {
                    for (size_t i = 2; i < args.size(); ++i) RedisList::push_back(it->second, args[i]);
                    list_size = RedisList::size(it->second);
                }
            }
            if (!wrong_type) {
                for (size_t i = 2; i < args.size(); ++i) {
                    db.notify_blocked_clients(key);
                }
            }
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else response = ":" + std::to_string(list_size) + "\r\n";
    }
    else if (command == "LPUSH" && args.size() >= 3) {
        std::string key = args[1];
        int list_size = 0;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);
            check_expiry(it);

            if (it == db.kv_store.end()) {
                Entry entry;
                entry.type = VAL_LIST;
                for (size_t i = 2; i < args.size(); ++i) RedisList::push_front(entry, args[i]);
                list_size = RedisList::size(entry);
                db.kv_store[key] = entry;
            } else {
                if (it->second.type != VAL_LIST) wrong_type = true;
                else {
                    for (size_t i = 2; i < args.size(); ++i) RedisList::push_front(it->second, args[i]);
                    list_size = RedisList::size(it->second);
                }
            }
            if (!wrong_type) {
                for (size_t i = 2; i < args.size(); ++i) {
                    db.notify_blocked_clients(key);
                }
            }
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else response = ":" + std::to_string(list_size) + "\r\n";
    }
    else if (command == "LLEN" && args.size() >= 2) {
        std::string key = args[1];
        int size = 0;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);
            check_expiry(it);

            if (it != db.kv_store.end()) {
                if (it->second.type != VAL_LIST) wrong_type = true;
                else size = RedisList::size(it->second);
            }
        }

        if (wrong_type) response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        else response = ":" + std::to_string(size) + "\r\n";
    }
    else if (command == "LRANGE" && args.size() >= 4) {
        std::string key = args[1];
        int start = 0, end = 0;
        try { start = std::stoi(args[2]); end = std::stoi(args[3]); } catch(...) {}

        std::vector<std::string> items;
        bool wrong_type = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);
            check_expiry(it);

            if (it != db.kv_store.end()) {
                if (it->second.type != VAL_LIST) wrong_type = true;
                else {
                    const auto& list = it->second.list_val;
                    int size = list.size();
                    if (start < 0) start = size + start;
                    if (end < 0) end = size + end;
                    if (start < 0) start = 0;
                    if (end >= size) end = size - 1;
                    if (start <= end) {
                        for (int i = start; i <= end; ++i) items.push_back(list[i]);
                    }
                }
            }
        }
        
        if (wrong_type) {
            response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        } else {
            response = "*" + std::to_string(items.size()) + "\r\n";
            for (const auto& item : items) response += "$" + std::to_string(item.length()) + "\r\n" + item + "\r\n";
        }
    }
    else if (command == "LPOP" && args.size() >= 2) {
        std::string key = args[1];
        int count = 1;
        bool has_count = false;

        if (args.size() >= 3) {
            try {
                count = std::stoi(args[2]);
                has_count = true;
            } catch (...) {
                 return "-ERR value is not an integer or out of range\r\n";
            }
        }

        std::vector<std::string> popped_values;
        bool wrong_type = false;
        bool key_exists = false;

        {
            std::lock_guard<std::mutex> lock(db.kv_mutex);
            auto it = db.kv_store.find(key);
            check_expiry(it);

            if (it != db.kv_store.end()) {
                if (it->second.type != VAL_LIST) wrong_type = true;
                else {
                    key_exists = true;
                    int actual_pops = 0;
                    while (actual_pops < count && !it->second.list_val.empty()) {
                        popped_values.push_back(RedisList::pop_front(it->second));
                        actual_pops++;
                    }
                    if (it->second.list_val.empty()) db.kv_store.erase(it);
                }
            }
        }

        if (wrong_type) {
            response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        } else if (!key_exists) {
            response = "$-1\r\n";
        } else {
            if (has_count) {
                response = "*" + std::to_string(popped_values.size()) + "\r\n";
                for (const auto& v : popped_values) {
                    response += "$" + std::to_string(v.length()) + "\r\n" + v + "\r\n";
                }
            } else {
                if (popped_values.empty()) response = "$-1\r\n";
                else response = "$" + std::to_string(popped_values[0].length()) + "\r\n" + popped_values[0] + "\r\n";
            }
        }
    }
    else if (command == "BLPOP" && args.size() >= 3) {
        std::string key = args[1];
        double timeout_sec = 0;
        try { timeout_sec = std::stod(args.back()); } catch(...) {}

        auto blocker = std::make_shared<BlockedClient>();
        blocker->key_waiting_on = key;

        // Inside EXEC, BLPOP doesn't block and the caller already holds tx_mutex
        bool in_transaction = client->in_multi;
        std::unique_lock<std::mutex> tx_lock(db.tx_mutex, std::defer_lock);
        if (!in_transaction) tx_lock.lock();
        std::unique_lock<std::mutex> lock(db.kv_mutex);
        
        auto should_return = [&]() -> bool {
            auto it = db.kv_store.find(key);
            if (it != db.kv_store.end() && db.is_expired(it->second)) {
                db.kv_store.erase(it);
                it = db.kv_store.end();
            }
            return (it != db.kv_store.end() && it->second.type == VAL_LIST && !it->second.list_val.empty());
        };

        if (!in_transaction) {
            auto deadline = std::chrono::steady_clock::now() +
                std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                    std::chrono::duration<double>(timeout_sec));

            while (!should_return()) {
                blocker->notified = false;
                db.blocking_keys[key].push(blocker);
                tx_lock.unlock(); // writers must be able to run while we wait

                if (timeout_sec > 0.0) {
                    if (!blocker->cv.wait_until(lock, deadline, [&]() { return blocker->notified; })) {
                        blocker.reset();
                        break;
                    }
                } else {
                    blocker->cv.wait(lock, [&]() { return blocker->notified; });
                }

                // Take both locks again in order, then re-check
                lock.unlock();
                tx_lock.lock();
                lock.lock();

                if (!should_return()) {
                    if (client && client->fd >= 0 && !is_client_connected(client->fd)) {
                        return "";
                    }
                    if (timeout_sec > 0.0 && std::chrono::steady_clock::now() >= deadline) {
                        break;
                    }
                }
            }
        }

        if (should_return()) {
            if (client && client->fd >= 0 && !is_client_connected(client->fd)) {
                db.notify_blocked_clients(key);
                return in_transaction ? "*-1\r\n" : "";
            }
            auto it = db.kv_store.find(key);
            std::string val = RedisList::pop_front(it->second);
            if (it->second.list_val.empty()) {
                db.kv_store.erase(it);
            } else {
                db.notify_blocked_clients(key);
            }
            db.key_versions[key]++;
            db.append_to_aof({"LPOP", key}); // logged as LPOP so a replay never blocks
            response = "*2\r\n$" + std::to_string(key.length()) + "\r\n" + key + "\r\n$" + std::to_string(val.length()) + "\r\n" + val + "\r\n";
        } else {
            response = "*-1\r\n";
        }
    }
    else {
        response = "-ERR unknown command\r\n";
    }
    return response;
}
