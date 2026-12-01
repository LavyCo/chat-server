CC = gcc
CFLAGS = -Wall -g

.PHONY: all clean

all: chat_server chat_client

chat_server: chat_server.c
	$(CC) $(CFLAGS) $< -o $@

chat_client: chat_client.c
	$(CC) $(CFLAGS) $< -o $@

clean:
	rm -f chat_server chat_client
