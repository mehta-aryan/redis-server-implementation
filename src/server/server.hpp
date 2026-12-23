#pragma once
#include "../db/database.hpp"

class Server {
public:
    Database db;
    void run(int port);
    
private:
    void replay_aof();
    void connect_to_master();
    void handle_replication_stream(int master_fd);
};