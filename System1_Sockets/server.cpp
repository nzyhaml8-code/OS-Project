
#include <iostream>
#include <string>
#include <vector>
#include <thread>
#include <mutex>
#include <algorithm>
#include <cstring>
#include <atomic>

#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

using namespace std;

const int PORT = 8080;

struct Client {
    int socket;
    int id;
};

vector<Client> clients;

mutex clientsMutex;
mutex sendMutex;

atomic<int> nextClientId(1);

// Send all data without losing part of the message
bool sendAll(int clientSocket, const string& message) {
    size_t totalSent = 0;

    while (totalSent < message.size()) {
        ssize_t sent = send(
            clientSocket,
            message.c_str() + totalSent,
            message.size() - totalSent,
            MSG_NOSIGNAL
        );

        if (sent <= 0) {
            return false;
        }

        totalSent += sent;
    }

    return true;
}

// Send a message to all connected clients except the sender
void broadcastMessage(const string& message, int senderSocket) {

    vector<Client> connectedClients;

    {
        lock_guard<mutex> lock(clientsMutex);
        connectedClients = clients;
    }

    lock_guard<mutex> sendLock(sendMutex);

    for (const Client& client : connectedClients) {

        if (client.socket != senderSocket) {
            sendAll(client.socket, message);
        }
    }
}

// Handle communication with one client
void handleClient(int clientSocket, int clientId) {

    cout << "Client " << clientId << " connected." << endl;

    char buffer[1024];
    string pendingMessage;

    while (true) {

        memset(buffer, 0, sizeof(buffer));

        ssize_t bytesReceived = recv(
            clientSocket,
            buffer,
            sizeof(buffer),
            0
        );

        if (bytesReceived <= 0) {
            break;
        }

        pendingMessage.append(buffer, bytesReceived);

        size_t newlinePosition;

        while ((newlinePosition = pendingMessage.find('\n'))
               != string::npos) {

            string message = pendingMessage.substr(
                0,
                newlinePosition
            );

            pendingMessage.erase(0, newlinePosition + 1);

            if (!message.empty()) {

                string formattedMessage =
                    "Client " + to_string(clientId) +
                    ": " + message + "\n";

                cout << formattedMessage;

                broadcastMessage(
                    formattedMessage,
                    clientSocket
                );
            }
        }
    }

    // Remove disconnected client
    {
        lock_guard<mutex> lock(clientsMutex);

        clients.erase(
            remove_if(
                clients.begin(),
                clients.end(),
                [clientSocket](const Client& client) {
                    return client.socket == clientSocket;
                }
            ),
            clients.end()
        );
    }

    close(clientSocket);

    cout << "Client " << clientId << " disconnected." << endl;
}

// Main server function
int main() {

    int serverSocket;

    serverSocket = socket(
        AF_INET,
        SOCK_STREAM,
        0
    );

    if (serverSocket < 0) {
        cerr << "Error creating server socket." << endl;
        return 1;
    }

    int option = 1;

    setsockopt(
        serverSocket,
        SOL_SOCKET,
        SO_REUSEADDR,
        &option,
        sizeof(option)
    );

    sockaddr_in serverAddress{};

    serverAddress.sin_family = AF_INET;
    serverAddress.sin_addr.s_addr = INADDR_ANY;
    serverAddress.sin_port = htons(PORT);

    if (bind(
        serverSocket,
        (sockaddr*)&serverAddress,
        sizeof(serverAddress)
    ) < 0) {

        cerr << "Bind failed." << endl;
        close(serverSocket);
        return 1;
    }

    if (listen(serverSocket, 10) < 0) {

        cerr << "Listen failed." << endl;
        close(serverSocket);
        return 1;
    }

    cout << "==================================" << endl;
    cout << " Chat Server Started Successfully " << endl;
    cout << " Listening on port: " << PORT << endl;
    cout << " Waiting for clients..." << endl;
    cout << "==================================" << endl;

    while (true) {

        sockaddr_in clientAddress{};
        socklen_t clientLength = sizeof(clientAddress);

        int clientSocket = accept(
            serverSocket,
            (sockaddr*)&clientAddress,
            &clientLength
        );

        if (clientSocket < 0) {
            cerr << "Error accepting client." << endl;
            continue;
        }

        int clientId = nextClientId++;

        {
            lock_guard<mutex> lock(clientsMutex);

            clients.push_back({clientSocket, clientId});
        }

        thread clientThread(
            handleClient,
            clientSocket,
            clientId
        );

        clientThread.detach();
    }

    close(serverSocket);

    return 0;
}

