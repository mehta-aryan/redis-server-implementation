#include "dispatcher.hpp"
#include "cmd_admin.hpp"
#include "cmd_strings.hpp"
#include "cmd_lists.hpp"
#include "cmd_zset.hpp"
#include "cmd_geo.hpp"
#include "cmd_tx.hpp"
#include "cmd_keys.hpp"
#include "cmd_stream.hpp"
#include "cmd_pubsub.hpp"
#include "cmd_acl.hpp"
#include "cmd_auth.hpp"
#include "cmd_config.hpp"
#include "cmd_replication.hpp"
#include "../utils/utils.hpp"
#include "../server/client.hpp"
#include <set>
#include <sys/socket.h>

static const std::set<std::string> write_commands = {
    "SET", "INCR", "RPUSH", "LPUSH", "LPOP", "BLPOP", 
    "ZADD", "ZREM", "GEOADD", "XADD", "DEL", "SETBIT", "BITOP"
};

// Marks the written key as modified for WATCH. The caller holds tx_mutex.
static void touch_written_key(Database& db, const std::string& command,
                              const std::vector<std::string>& args, const std::string& response) {
    // BLPOP does this itself, at the moment it pops
    if (write_commands.count(command) == 0 || command == "BLPOP" || response.empty()) return;

    if (response[0] == '-') return;

    // Replies that mean nothing was modified
    if (command == "SET" && response == "$-1\r\n") return;
    if (command == "LPOP" && (response == "$-1\r\n" || response == "*0\r\n")) return;
    if ((command == "ZREM" || command == "BITOP") && response == ":0\r\n") return;

    db.key_versions[command == "BITOP" ? args[2] : args[1]]++;
}

// Logs a successful write to the AOF. The caller holds tx_mutex.
static void log_write(Database& db, const std::string& command,
                      const std::vector<std::string>& args, const std::string& response) {
    // BLPOP does this itself, at the moment it pops
    if (write_commands.count(command) == 0 || command == "BLPOP") return;
    if (response.empty() || response[0] == '-') return;
    if (command == "SET" && response == "$-1\r\n") return;

    if (command == "SET" && args.size() > 3) {
        bool has_relative_ttl = false;
        for (size_t i = 3; i < args.size(); ++i) {
            std::string opt = to_upper(args[i]);
            if (opt == "EX" || opt == "PX") {
                has_relative_ttl = true;
                break;
            }
        }
        if (has_relative_ttl) {
            long long expiry_at = 0;
            {
                std::lock_guard<std::mutex> lock(db.kv_mutex);
                auto it = db.kv_store.find(args[1]);
                if (it != db.kv_store.end()) {
                    expiry_at = it->second.expiry_at;
                }
            }
            if (expiry_at > 0) {
                std::vector<std::string> rewritten = {"SET", args[1], args[2], "PXAT", std::to_string(expiry_at)};
                db.append_to_aof(rewritten);
                return;
            }
        }
    }

    if (command == "XADD" && args.size() >= 3 &&
        (args[2] == "*" || args[2].find("-*") != std::string::npos)) {
        size_t first_crlf = response.find("\r\n");
        if (first_crlf != std::string::npos && response.size() >= first_crlf + 4) {
            std::string resolved_id = response.substr(first_crlf + 2, response.size() - (first_crlf + 2) - 2);
            std::vector<std::string> rewritten = args;
            rewritten[2] = resolved_id;
            db.append_to_aof(rewritten);
            return;
        }
    }

    db.append_to_aof(args);
}

// Propagates a successful write to connected replicas.
static void propagate_write(Database& db, const std::string& command,
                            const std::vector<std::string>& args, const std::string& response) {
    if (write_commands.count(command) == 0) return;
    if (response.empty() || response[0] == '-') return;
    if (command == "SET" && response == "$-1\r\n") return;
    if (command == "BLPOP" && response == "*-1\r\n") return;

    std::string propagation_msg = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& arg : args) {
        propagation_msg += "$" + std::to_string(arg.length()) + "\r\n" + arg + "\r\n";
    }

    db.config.master_repl_offset += propagation_msg.length();

    std::lock_guard<std::mutex> lock(db.replication_mutex);
    auto it = db.replicas.begin();
    while (it != db.replicas.end()) {
        if (auto replica = it->lock()) {
            send(replica->fd, propagation_msg.c_str(), propagation_msg.length(), 0);
            ++it;
        } else {
            it = db.replicas.erase(it);
        }
    }
}

static std::string route_command(Database& db, std::shared_ptr<Client> client,
                                 const std::string& command, const std::vector<std::string>& args) {
    if (command == "PING" || command == "ECHO") {
        return AdminCommands::handle(client, args);
    }
    else if (command == "SET" || command == "GET" || command == "INCR" || 
             command == "SETBIT" || command == "GETBIT" || command == "STRLEN" || 
             command == "BITCOUNT" || command == "BITOP") {
        return StringCommands::handle(db, args);
    }
    else if (command == "RPUSH" || command == "LPUSH" || command == "LRANGE" || 
             command == "LLEN" || command == "LPOP" || command == "BLPOP") {
        return ListCommands::handle(db, client, args);
    }
    else if (command == "ZADD" || command == "ZRANK" || command == "ZRANGE" || 
             command == "ZCARD" || command == "ZSCORE" || command == "ZREM") {
        return ZSetCommands::handle(db, args);
    }
    else if (command == "GEOADD" || command == "GEOPOS" || command == "GEODIST" || command == "GEOSEARCH") {
        return GeoCommands::handle(db, args);
    }
    else if (command == "UNWATCH") { // only reached from EXEC or outside MULTI
        return TxCommands::handle(db, client, args);
    }
    else if (command == "TYPE" || command == "KEYS") { 
        return KeyCommands::handle(db, args);
    }
    else if (command == "XADD" || command == "XRANGE" || command == "XREAD") {
        return StreamCommands::handle(db, args);
    }
    else if (command == "SUBSCRIBE") {
        return PubSubCommands::handle_subscribe(db, client, args);
    }
    else if (command == "UNSUBSCRIBE") {
        return PubSubCommands::handle_unsubscribe(db, client, args);
    }
    else if (command == "PUBLISH") {
        return PubSubCommands::handle_publish(db, args);
    }
    else if (command == "ACL") {
        return AclCommands::handle(db, client, args);
    }
    else if (command == "AUTH") {
        return AuthCommands::handle(db, client, args);
    }
    else if (command == "CONFIG") {
        return ConfigCommands::handle(db, args);
    }
    else if (command == "INFO" || command == "REPLCONF" || command == "PSYNC" || command == "WAIT") {
        return ReplicationCommands::handle(db, client, args);
    }
    
    return "-ERR unknown command\r\n";
}

std::string Dispatcher::dispatch(Database& db, std::shared_ptr<Client> client, const std::vector<std::string>& args) {
    if (args.empty()) return "";
    std::string command = to_upper(args[0]);

    if (!client->is_authenticated) {
        bool is_auth_command = (command == "AUTH" || command == "QUIT");
        if (!is_auth_command) {
            return "-NOAUTH Authentication required.\r\n";
        }
    }

    if (!client->subscriptions.empty()) {
        bool is_allowed = (command == "SUBSCRIBE" || command == "UNSUBSCRIBE" || 
                           command == "PSUBSCRIBE" || command == "PUNSUBSCRIBE" || 
                           command == "PING" || command == "QUIT");
        
        if (!is_allowed) {
            return "-ERR Can't execute '" + args[0] + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n";
        }
    }

    // As in Redis, UNWATCH inside MULTI is queued, so EXEC still checks the watched keys
    if (command == "MULTI" || command == "EXEC" || command == "DISCARD" || command == "WATCH" ||
        (command == "UNWATCH" && !client->in_multi)) {
        return TxCommands::handle(db, client, args);
    }

    if (client->in_multi) {
        client->transaction_queue.push_back(args);
        return "+QUEUED\r\n";
    }

    // Writes wait for any running EXEC. BLPOP can block, so it locks for itself.
    std::unique_lock<std::mutex> tx_lock(db.tx_mutex, std::defer_lock);
    if (write_commands.count(command) > 0 && command != "BLPOP") tx_lock.lock();

    return execute_command(db, client, args, true);
}

std::string Dispatcher::execute_command(Database& db, std::shared_ptr<Client> client,
                                        const std::vector<std::string>& args, bool propagate) {
    if (args.empty()) return "";
    std::string command = to_upper(args[0]);
    std::string response = route_command(db, client, command, args);
    touch_written_key(db, command, args, response);
    log_write(db, command, args, response);
    if (propagate && client && client->fd >= 0) {
        propagate_write(db, command, args, response);
    }
    return response;
}
