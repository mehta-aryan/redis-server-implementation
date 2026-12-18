#pragma once
#include <vector>
#include <string>
#include <memory>
#include <unordered_set>
#include <unordered_map>
#include <cstdint>
#include "../db/database.hpp" 

class Client : public std::enable_shared_from_this<Client> {
public:
    int fd;
    Database& db;
    
    bool in_multi = false;
    std::vector<std::vector<std::string>> transaction_queue;
    // State of each watched key at the time of WATCH
    struct WatchedKey {
        uint64_t version;
        bool existed;
    };
    std::unordered_map<std::string, WatchedKey> watched_keys;
    std::shared_ptr<BlockedClient> blocker;
    std::unordered_set<std::string> subscriptions;
    
    std::string username = "default";
    bool is_authenticated = false;
    long long repl_offset = 0;

    Client(int fd, Database& db);
    ~Client();

    void handle_requests();
};