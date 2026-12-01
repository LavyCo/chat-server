# UNIX Domain Socket Chat Server

## Overview

A multi-client chat application written in C for Linux, developed as part of the Embedded Linux course.

The application uses UNIX Domain Sockets (`AF_UNIX`, `SOCK_STREAM`) and `epoll` to manage multiple clients and communication without using multiple threads.

## Implementation

- Communication through `/tmp/chat.sock`.
- Support for up to 5 simultaneous clients.
- Username registration using command-line arguments.
- Message broadcasting to connected clients.
- Notifications when users join or leave the chat.
- Handling client disconnections and unexpected crashes.
- Clean client exit using `/quit` or EOF.
- Server shutdown and resource cleanup using `SIGINT` and `SIGTERM`.

## Build

```bash
make
```

## Run

Start the server:

```bash
./chat_server
```

Start clients in separate terminals:

```bash
./chat_client Lavy
./chat_client Noam
```

To disconnect a client, enter `/quit`.

To stop the server, press `Ctrl+C`.

## Testing

The application was compiled and tested locally on a Linux virtual machine. Tests included multiple client connections, message broadcasting, maximum client capacity, reconnection, unexpected client termination, and socket file cleanup.

## Clean

```bash
make clean
```
