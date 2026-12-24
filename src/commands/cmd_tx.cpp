#include "cmd_tx.hpp"
#include "dispatcher.hpp"
#include "../utils/utils.hpp"
#include "../server/client.hpp"

namespace {

// Caller holds kv_mutex
bool key_exists(Database& db, const std::string& key) {
    auto it = db.kv_store.find(key);
    return it != db.kv_store.end() && !db.is_expired(it->second);
}

// Caller holds tx_mutex
bool watched_keys_changed(Database& db, const Client& client) {
    std::lock_guard<std::mutex> lock(db.kv_mutex);
    for (const auto& [key, watched] : client.watched_keys) {
        // Expiry doesn't bump the version, so compare existence too
        if (db.key_versions[key] != watched.version || key_exists(db, key) != watched.existed) {
            return true;
        }
    }
    return false;
}

// XREAD must not block inside EXEC: it would stall every writer
std::vector<std::string> without_block(std::vector<std::string> args) {
    if (to_upper(args[0]) != "XREAD") return args;

    for (size_t i = 1; i + 1 < args.size(); ++i) {
        std::string option = to_upper(args[i]);
        if (option == "STREAMS") break;
        if (option == "BLOCK") {
            args.erase(args.begin() + i, args.begin() + i + 2);
            break;
        }
    }
    return args;
}

}

std::string TxCommands::handle(Database& db, std::shared_ptr<Client> client, const std::vector<std::string>& args) {
    std::string command = to_upper(args[0]);
    std::string response;

    if (command == "MULTI") {
      if (client->in_multi) {
          response = "-ERR MULTI calls can not be nested\r\n";
      } else {
          client->in_multi = true;
          client->transaction_queue.clear();
          response = "+OK\r\n";
      }
    }
    else if (command == "EXEC") {
      if (!client->in_multi) {
          response = "-ERR EXEC without MULTI\r\n";
      } else {
          // Held across the WATCH check and every queued command
          std::lock_guard<std::mutex> tx_lock(db.tx_mutex);

          if (watched_keys_changed(db, *client)) {
               response = "*-1\r\n";
          } else if (client->transaction_queue.empty()) {
               response = "*0\r\n";
          } else {
               response = "*" + std::to_string(client->transaction_queue.size()) + "\r\n";
               for (const auto& queued_args : client->transaction_queue) {
                   response += Dispatcher::execute_command(db, client, without_block(queued_args), client->fd >= 0);
               }
          }
          client->watched_keys.clear();
          client->transaction_queue.clear();
          client->in_multi = false;
      }
    }
    else if (command == "DISCARD") {
        if (!client->in_multi) {
            response = "-ERR DISCARD without MULTI\r\n";
        } else {
            client->in_multi = false;
            client->transaction_queue.clear();
            client->watched_keys.clear();
            response = "+OK\r\n";
        }
    }
    else if (command == "WATCH") {
        if (client->in_multi) {
            response = "-ERR WATCH inside MULTI is not allowed\r\n";
        } else if (args.size() < 2) {
            response = "-ERR wrong number of arguments for 'watch' command\r\n";
        } else {
            std::lock_guard<std::mutex> tx_lock(db.tx_mutex);
            std::lock_guard<std::mutex> kv_lock(db.kv_mutex);
            for (size_t i = 1; i < args.size(); ++i) {
                // emplace keeps the first snapshot if the key is already watched
                client->watched_keys.emplace(args[i],
                    Client::WatchedKey{db.key_versions[args[i]], key_exists(db, args[i])});
            }
            response = "+OK\r\n";
        }
    }
    else if (command == "UNWATCH") {
        client->watched_keys.clear();
        response = "+OK\r\n";
    }
    return response;
}
