CC := cc
CFLAGS := -std=c11 -O2 -g -Wall -Wextra -Wpedantic -pthread
LDLIBS := -pthread

.PHONY: all clean run

all: epoll-et-server

epoll-et-server: src/main.c
	$(CC) $(CFLAGS) -o $@ $< $(LDLIBS)

run: epoll-et-server
	./epoll-et-server

clean:
	rm -f epoll-et-server
