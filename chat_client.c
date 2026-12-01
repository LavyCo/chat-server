#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/epoll.h>
#include <errno.h>


#define SOCKET_PATH "/tmp/chat.sock"
#define MAX_EVENTS 2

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
static int receive_server_message(int client_fd)
{
    char buffer[512];
    ssize_t bytes_read;

    bytes_read = read(client_fd, buffer,
                      sizeof(buffer) - 1);

    if (bytes_read == -1)
    {
        perror("read");
        return -1;
    }

    if (bytes_read == 0)
    {
        printf("Server disconnected\n");
        return -1;
    }

    buffer[bytes_read] = '\0';

    printf("\n%s", buffer);

    return 0;
}
static int handle_user_input(int client_fd)
{
    char buffer[256];

    if (fgets(buffer, sizeof(buffer), stdin) == NULL)
    {
        return -1;
    }

    if (strcmp(buffer, "/quit\n") == 0)
    {
        return -1;
    }

    if (send(client_fd, buffer, strlen(buffer),
             MSG_NOSIGNAL) == -1)
    {
        perror("send");
        return -1;
    }

    return 0;
}
static void run_client(int client_fd, int epoll_fd)
{
    struct epoll_event events[MAX_EVENTS];
    int ready;

    printf("Enter message: ");
    fflush(stdout);

    while (1)
    {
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
            if (events[i].data.fd == STDIN_FILENO)
            {
                if (handle_user_input(client_fd) == -1)
                {
                    return;
                }
            }
            else if (events[i].data.fd == client_fd)
            {
                if (receive_server_message(client_fd) == -1)
                {
                    return;
                }
            }

            printf("Enter message: ");
            fflush(stdout);
        }
    }
}

int main(int argc, char *argv[])
{
    int client_fd;
    int epoll_fd;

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
    epoll_fd = create_epoll();

    if (epoll_fd == -1)
    {
        close(client_fd);
        return EXIT_FAILURE;
    }

    printf("Epoll created: fd = %d\n", epoll_fd);

    if (add_to_epoll(epoll_fd, client_fd) == -1)
    {
        close(epoll_fd);
        close(client_fd);
        return EXIT_FAILURE;
    }

    printf("Server socket added to epoll\n");

    if (add_to_epoll(epoll_fd, STDIN_FILENO) == -1)
    {
        close(epoll_fd);
        close(client_fd);
        return EXIT_FAILURE;
    }

    printf("STDIN added to epoll\n");

    run_client(client_fd, epoll_fd);
    close(epoll_fd);

    close(client_fd);

    return EXIT_SUCCESS;
}