CC = gcc
CFLAGS = -Wall -Wextra -pthread
LDFLAGS = -pthread

all: server client

server: server.c
	$(CC) $(CFLAGS) -o server server.c $(LDFLAGS)

client: client.c
	$(CC) $(CFLAGS) -o client client.c $(LDFLAGS)

clean:
	rm -f server client delayed_queue.txt

.PHONY: all clean
