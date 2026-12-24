#pragma once
#include "object.hpp"
#include <unordered_map>
#include <string>
#include <mutex>
#include <queue>
#include <memory>
#include <condition_variable>
#include <set>
#include <vector>
#include <filesystem>

class Client;

struct BlockedClient {
    std::condition_variable cv;
    std::string key_waiting_on;
    bool notified = false;
};

struct User {
    std::string name;
    std::set<std::string> flags;
    std::vector<std::string> passwords;
};

struct ServerConfig {
    std::string dir = std::filesystem::current_path().string();
    std::string dbfilename = "dump.rdb";
    std::string appendonly = "no";
    std::string appenddirname = "appendonlydir";
    std::string appendfilename = "appendonly.aof";
    std::string appendfsync = "everysec";
    int port = 6379;
    std::string role = "master"; 
    std::string master_host;
    int master_port = 6379;
    
    std::string master_replid = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    long long master_repl_offset = 0;
};

class Database {
public:
    std::unordered_map<std::string, Entry> kv_store;
    std::mutex kv_mutex;
    std::unordered_map<std::string, std::queue<std::weak_ptr<BlockedClient>>> blocking_keys;

    // Held by every write command and for the whole of EXEC, so no write can land
    // between the WATCH check and the transaction. Lock order: tx_mutex, kv_mutex.
    std::mutex tx_mutex;
    // Bumped on every write to a key, for WATCH. Guarded by tx_mutex.
    std::unordered_map<std::string, uint64_t> key_versions;
    // Active incremental AOF file, as named by the manifest
    std::string aof_path;
    // -1 when AOF is off or still loading. Appends are guarded by tx_mutex.
    int aof_fd = -1;

    std::mutex pubsub_mutex;
    std::unordered_map<std::string, std::set<Client*>> pubsub_channels;

    std::mutex acl_mutex;
    std::unordered_map<std::string, User> users;

    std::mutex replication_mutex;
    std::vector<std::weak_ptr<Client>> replicas;
    
    long long bytes_processed = 0;
    std::condition_variable wait_cv;
    
    ServerConfig config;

    Database();
    void notify_blocked_clients(const std::string& key);
    bool is_expired(const Entry& entry);
    void load_from_file(); 
    bool prepare_aof();
    bool open_aof();
    void append_to_aof(const std::vector<std::string>& args);
};
