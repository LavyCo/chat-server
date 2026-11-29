#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>

#define SOCKET_PATH "/tmp/chat.sock"

static int create_client_socket(void)
{
    int client_fd;

    client_fd = socket(AF_UNIX, SOCK_STREAM, 0);

    if (client_fd == -1)
    {
        perror("socket");
        return -1;
    }

    return client_fd;
}

static int connect_to_server(int client_fd)
{
    struct sockaddr_un addr;

    memset(&addr, 0, sizeof(struct sockaddr_un));

    addr.sun_family = AF_UNIX;

    strncpy(addr.sun_path, SOCKET_PATH,
            sizeof(addr.sun_path) - 1);

    if (connect(client_fd, (struct sockaddr *)&addr,
                sizeof(struct sockaddr_un)) == -1)
    {
        perror("connect");
        return -1;
    }

    return 0;
}
static int send_message(int client_fd, const char *message)
{
    ssize_t bytes_written;

    bytes_written = write(client_fd, message,
                          strlen(message));

    if (bytes_written == -1)
    {
        perror("write");
        return -1;
    }

    if ((size_t)bytes_written != strlen(message))
    {
        fprintf(stderr, "Incomplete write\n");
        return -1;
    }

    printf("Message sent: %s\n", message);

    return 0;
}

int main(int argc, char *argv[])
{
    int client_fd;

    if (argc != 2)
    {
        fprintf(stderr, "Usage: %s <username>\n", argv[0]);
        return EXIT_FAILURE;
    }

    client_fd = create_client_socket();

    if (client_fd == -1)
    {
        return EXIT_FAILURE;
    }

    printf("Client socket created: fd = %d\n", client_fd);

    if (connect_to_server(client_fd) == -1)
    {
        close(client_fd);
        return EXIT_FAILURE;
    }

    printf("Connected to server successfully\n");

    send_message(client_fd, argv[1]);

    close(client_fd);

    return EXIT_SUCCESS;
}