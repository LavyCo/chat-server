#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <string.h>
#include <errno.h>

#define SOCKET_PATH "/tmp/chat.sock"
#define BACKLOG 5
#define BUFFER_SIZE 256
#define MAX_CLIENTS 5
#define USERNAME_SIZE 32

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
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        if (clients[i].fd == -1)
        {
            clients[i].fd = client_fd;
            return i;
        }
    }

    return -1;
}

int main(void)
{
    int server_fd;
    int client_fd;

    struct client clients[MAX_CLIENTS];
    int client_index;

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
    printf("Waiting for a client...\n");

    client_fd = accept_client(server_fd);

    if (client_fd == -1)
    {
        close(server_fd);
        unlink(SOCKET_PATH);
        return EXIT_FAILURE;
    }

    printf("Client connected: fd = %d\n", client_fd);
    
    client_index = add_client(clients, client_fd);

    if (client_index == -1)
    {
        printf("Server is full\n");

        close(client_fd);
        close(server_fd);
        unlink(SOCKET_PATH);

        return EXIT_FAILURE;
    }

    printf("Client added at index %d\n", client_index);

    
    if (register_client(&clients[client_index]) == -1)
    {
        close(client_fd);
        close(server_fd);
        unlink(SOCKET_PATH);

        return EXIT_FAILURE;
    }
    printf("Stored client: fd = %d, username = %s\n",
       clients[client_index].fd,
       clients[client_index].username);
       

    close(client_fd);


    close(server_fd);

    unlink(SOCKET_PATH);

    return EXIT_SUCCESS;
}