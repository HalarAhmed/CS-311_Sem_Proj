CC = gcc
CFLAGS = -Wall -pthread
LIBS = -lpthread

all: server client

server: server.c
	$(CC) $(CFLAGS) -o server server.c $(LIBS)

client: client.c
	$(CC) $(CFLAGS) -o client client.c $(LIBS)

clean:
	rm -f server client
	rm -rf logs/

run-server: server
	./server

run-client: client
	./client

.PHONY: all clean run-server run-client