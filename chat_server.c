#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <string.h>
#include <errno.h>
#include <sys/epoll.h>


#define SOCKET_PATH "/tmp/chat.sock"
#define BACKLOG 5
#define BUFFER_SIZE 256
#define MAX_CLIENTS 5
#define USERNAME_SIZE 32
#define MAX_EVENTS (MAX_CLIENTS + 1)

struct client
{
    int fd;
    char username[USERNAME_SIZE];
};


static int create_server_socket(void)
{
    int server_fd;

    server_fd = socket(AF_UNIX, SOCK_STREAM, 0);

    if (server_fd == -1)
    {
        perror("socket");
        return -1;
    }

    return server_fd;
}
static int bind_server_socket(int server_fd)
{
    struct sockaddr_un addr;

    if (unlink(SOCKET_PATH) == -1 && errno != ENOENT)
    {
        perror("unlink");
        return -1;
    }

    memset(&addr, 0, sizeof(struct sockaddr_un));

    addr.sun_family = AF_UNIX;

    strncpy(addr.sun_path, SOCKET_PATH,
            sizeof(addr.sun_path) - 1);

    if (bind(server_fd, (struct sockaddr *)&addr,
             sizeof(struct sockaddr_un)) == -1)
    {
        perror("bind");
        return -1;
    }

    return 0;
}
static int listen_server_socket(int server_fd)
{
    if (listen(server_fd, BACKLOG) == -1)
    {
        perror("listen");
        return -1;
    }

    return 0;
}
static int accept_client(int server_fd)
{
    int client_fd;

    client_fd = accept(server_fd, NULL, NULL);

    if (client_fd == -1)
    {
        perror("accept");
        return -1;
    }

    return client_fd;
}
static int register_client(struct client *c)
{
    ssize_t bytes_read;

    bytes_read = read(c->fd, c->username,
                      sizeof(c->username) - 1);

    if (bytes_read == -1)
    {
        perror("read");
        return -1;
    }

    if (bytes_read == 0)
    {
        printf("Client disconnected\n");
        return -1;
    }

    c->username[bytes_read] = '\0';

    printf("Registered user: %s\n", c->username);

    return 0;
}
static void init_clients(struct client clients[])
{
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        clients[i].fd = -1;
        clients[i].username[0] = '\0';
    }
}
static int add_client(struct client clients[], int client_fd)
{
    int index = -1;


    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        if (clients[i].fd == -1)
        {
            clients[i].fd = client_fd;
            index = i;
            break;
        }
    }


    return index;
}
static void remove_client(struct client *c)
{
    
    if (c->fd != -1)
    {
        close(c->fd);

        c->fd = -1;
        c->username[0] = '\0';
    }

}
static int create_epoll(void)
{
    int epoll_fd;

    epoll_fd = epoll_create1(0);

    if (epoll_fd == -1)
    {
        perror("epoll_create1");
        return -1;
    }

    return epoll_fd;
}
static int add_to_epoll(int epoll_fd, int fd)
{
    struct epoll_event event = {0};

    event.events = EPOLLIN;
    event.data.fd = fd;

    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD,
                  fd, &event) == -1)
    {
        perror("epoll_ctl");
        return -1;
    }

    return 0;
}
static void handle_new_connection(int server_fd,
                                  struct client clients[])
{
    int client_fd;
    int client_index;

    client_fd = accept_client(server_fd);

    if (client_fd == -1)
    {
        return;
    }

    printf("Client connected: fd = %d\n", client_fd);

    client_index = add_client(clients, client_fd);

    if (client_index == -1)
    {
        printf("Server is full\n");
        close(client_fd);
        return;
    }

    printf("Client added at index %d\n", client_index);

    if (register_client(&clients[client_index]) == -1)
    {
        remove_client(&clients[client_index]);
        return;
    }

    printf("Stored client: fd = %d, username = %s\n",
           clients[client_index].fd,
           clients[client_index].username);

    remove_client(&clients[client_index]);

    printf("Client removed: index = %d\n", client_index);
}
static void run_server(int server_fd, int epoll_fd,
                       struct client clients[])
{
    struct epoll_event events[MAX_EVENTS];
    int ready;

    while (1)
    {
        printf("Waiting for events...\n");

        ready = epoll_wait(epoll_fd, events,
                           MAX_EVENTS, -1);

        if (ready == -1)
        {
            if (errno == EINTR)
            {
                continue;
            }

            perror("epoll_wait");
            break;
        }

        for (int i = 0; i < ready; i++)
        {
            if (events[i].data.fd == server_fd)
            {
                handle_new_connection(server_fd, clients);
            }
        }
    }
}

int main(void)
{
    int server_fd;
    int epoll_fd;

    struct client clients[MAX_CLIENTS];

    init_clients(clients);

    server_fd = create_server_socket();

    if (server_fd == -1)
    {
        return EXIT_FAILURE;
    }

    printf("Server socket created: fd = %d\n", server_fd);

    if (bind_server_socket(server_fd) == -1)
    {
        close(server_fd);
        return EXIT_FAILURE;
    }

    printf("Socket bound to %s\n", SOCKET_PATH);
    if (listen_server_socket(server_fd) == -1)
    {
        close(server_fd);
        unlink(SOCKET_PATH);
        return EXIT_FAILURE;
    }

    printf("Server is listening...\n");
    epoll_fd = create_epoll();

    if (epoll_fd == -1)
    {
        close(server_fd);
        unlink(SOCKET_PATH);
        return EXIT_FAILURE;
    }

    printf("Epoll created: fd = %d\n", epoll_fd);

    if (add_to_epoll(epoll_fd, server_fd) == -1)
    {
        close(epoll_fd);
        close(server_fd);
        unlink(SOCKET_PATH);
        return EXIT_FAILURE;
    }

    printf("Server socket added to epoll\n");
    run_server(server_fd, epoll_fd, clients);

    close(epoll_fd);
    close(server_fd);
    unlink(SOCKET_PATH);

    return EXIT_SUCCESS;
}