#include "database.hpp"
#include "../utils/utils.hpp"
#include "rdb_loader.hpp"
#include <iostream>
#include <fstream>
#include <sstream>
#include <system_error>
#include <fcntl.h>
#include <unistd.h>

Database::Database() {
    User default_user;
    default_user.name = "default";
    default_user.flags.insert("nopass");
    users["default"] = default_user;
}

void Database::notify_blocked_clients(const std::string& key) {
    auto it = blocking_keys.find(key);
    if (it == blocking_keys.end()) return;

    auto& q = it->second;
    while (!q.empty()) {
        auto weak_client = q.front();
        q.pop();

        auto client = weak_client.lock();
        if (client) {
            client->notified = true;
            client->cv.notify_one();
            break;
        }
    }

    if (q.empty()) {
        blocking_keys.erase(it);
    }
}

bool Database::is_expired(const Entry& entry) {
    return (entry.expiry_at != 0 && current_time_ms() > entry.expiry_at);
}

void Database::load_from_file() {
    std::string path = config.dir + "/" + config.dbfilename;
    RDBLoader loader(*this);
    loader.load(path);
}

bool Database::prepare_aof() {
    auto aof_dir = std::filesystem::path(config.dir) / config.appenddirname;
    std::error_code ec;
    std::filesystem::create_directories(aof_dir, ec);
    if (ec) {
        std::cerr << "Failed to create append-only directory: " << ec.message() << "\n";
        return false;
    }

    auto manifest_path = aof_dir / (config.appendfilename + ".manifest");

    // Without a manifest, start one with the first incremental file
    if (!std::filesystem::exists(manifest_path)) {
        std::ofstream manifest(manifest_path);
        manifest << "file " << config.appendfilename << ".1.incr.aof seq 1 type i\n";
        manifest.close();
        if (!manifest) {
            std::cerr << "Failed to create manifest file\n";
            return false;
        }
    }

    // The manifest names the active incremental file
    std::ifstream manifest(manifest_path);
    std::string line;
    std::string incr_name;
    while (std::getline(manifest, line)) {
        std::istringstream tokens(line);
        std::string field, value, file, type;
        while (tokens >> field >> value) {
            if (field == "file") file = value;
            else if (field == "type") type = value;
        }
        if (type == "i") incr_name = file;
    }

    if (incr_name.empty()) {
        std::cerr << "No incremental file in manifest\n";
        return false;
    }

    aof_path = (aof_dir / incr_name).string();
    return true;
}

bool Database::open_aof() {
    // Creates the file if it is missing and keeps any existing contents
    aof_fd = open(aof_path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (aof_fd < 0) {
        std::cerr << "Failed to open append-only file\n";
        return false;
    }
    return true;
}

void Database::append_to_aof(const std::vector<std::string>& args) {
    if (aof_fd < 0) return;

    std::string data = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& arg : args) {
        data += "$" + std::to_string(arg.length()) + "\r\n" + arg + "\r\n";
    }

    size_t written = 0;
    while (written < data.size()) {
        ssize_t n = write(aof_fd, data.data() + written, data.size() - written);
        if (n <= 0) {
            std::cerr << "Failed to write to append-only file\n";
            return;
        }
        written += n;
    }

    if (config.appendfsync == "always") fsync(aof_fd);
}
