#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define LISTEN_BACKLOG 4096
#define MAX_EVENTS 4096
#define MAX_CLIENTS 65536
#define RECV_BUFFER 8192
#define DEFAULT_PORT 8080
#define DEFAULT_WORKERS 4

static volatile sig_atomic_t running = 1;
static int epoll_fd = -1;

typedef enum {
    CLIENT_FREE = 0,
    CLIENT_READING,
    CLIENT_WRITING,
} client_state;

typedef struct client {
    int fd;
    client_state state;
    char recv_buf[RECV_BUFFER];
    size_t recv_len;
    const char *send_ptr;
    size_t send_len;
    size_t send_offset;
} client;

static client *clients;

static const char fixed_response[] =
    "HTTP/1.1 200 OK\r\n"
    "Content-Type: text/plain\r\n"
    "Content-Length: 13\r\n"
    "Connection: keep-alive\r\n"
    "\r\n"
    "Hello, world!";

static void signal_handler(int signum) {
    (void)signum;
    running = 0;
}

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1)
        return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static void close_client(client *c) {
    if (c->fd >= 0) {
        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, c->fd, NULL);
        close(c->fd);
    }
    c->fd = -1;
    c->state = CLIENT_FREE;
    c->recv_len = 0;
    c->send_ptr = NULL;
    c->send_len = 0;
    c->send_offset = 0;
}

static client *take_client_slot(void) {
    static size_t next_slot;
    for (size_t i = 0; i < MAX_CLIENTS; ++i) {
        size_t index = (next_slot + i) % MAX_CLIENTS;
        if (clients[index].state == CLIENT_FREE)
            return &clients[index];
    }
    return NULL;
}

static int add_epoll_event(int fd, uint32_t events, client *c) {
    struct epoll_event ev;
    ev.events = events;
    ev.data.ptr = c;
    return epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

static void mod_epoll_event(client *c, uint32_t events) {
    struct epoll_event ev;
    ev.events = events;
    ev.data.ptr = c;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_MOD, c->fd, &ev) == -1)
        close_client(c);
}

static void accept_connections(int listen_fd) {
    for (;;) {
        int fd = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK);
        if (fd == -1) {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            perror("accept4");
            break;
        }

        client *c = take_client_slot();
        if (!c) {
            close(fd);
            continue;
        }

        c->fd = fd;
        c->state = CLIENT_READING;
        c->recv_len = 0;
        c->send_ptr = NULL;
        c->send_len = 0;
        c->send_offset = 0;

        if (set_nonblocking(fd) == -1 || add_epoll_event(fd, EPOLLIN | EPOLLET | EPOLLRDHUP, c) == -1)
            close_client(c);
    }
}

/* Worker threads send prebuilt responses. Request parsing is intentionally
 * minimal: a complete request header ends with CRLFCRLF. */
static void *worker_main(void *arg) {
    (void)arg;
    while (running) {
        for (size_t i = 0; i < MAX_CLIENTS; ++i) {
            client *c = &clients[i];
            if (c->state != CLIENT_WRITING)
                continue;

            ssize_t n = send(c->fd, c->send_ptr + c->send_offset,
                             c->send_len - c->send_offset, MSG_NOSIGNAL);
            if (n > 0) {
                c->send_offset += (size_t)n;
                if (c->send_offset == c->send_len)
                    close_client(c);
            } else if (n == -1 && errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
                close_client(c);
            }
        }
        sched_yield();
    }
    return NULL;
}

static void handle_readable(client *c) {
    for (;;) {
        ssize_t n = recv(c->fd, c->recv_buf + c->recv_len,
                         sizeof(c->recv_buf) - c->recv_len - 1, 0);
        if (n > 0) {
            c->recv_len += (size_t)n;
            c->recv_buf[c->recv_len] = '\0';

            if (strstr(c->recv_buf, "\r\n\r\n")) {
                c->state = CLIENT_WRITING;
                c->send_ptr = fixed_response;
                c->send_len = sizeof(fixed_response) - 1;
                c->send_offset = 0;
                mod_epoll_event(c, EPOLLOUT | EPOLLET | EPOLLRDHUP);
                return;
            }

            if (c->recv_len == sizeof(c->recv_buf) - 1) {
                close_client(c);
                return;
            }
        } else if (n == 0) {
            close_client(c);
            return;
        } else if (errno == EINTR) {
            continue;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return;
        } else {
            close_client(c);
            return;
        }
    }
}

static int make_listening_socket(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1)
        return -1;

    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (set_nonblocking(fd) == -1)
        goto fail;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == -1)
        goto fail;
    if (listen(fd, LISTEN_BACKLOG) == -1)
        goto fail;
    return fd;

fail:
    perror("socket setup");
    close(fd);
    return -1;
}

int main(int argc, char **argv) {
    uint16_t port = DEFAULT_PORT;
    size_t worker_count = DEFAULT_WORKERS;

    if (argc > 1)
        port = (uint16_t)strtol(argv[1], NULL, 10);
    if (argc > 2)
        worker_count = (size_t)strtol(argv[2], NULL, 10);
    if (worker_count == 0)
        worker_count = 1;

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    clients = calloc(MAX_CLIENTS, sizeof(*clients));
    if (!clients) {
        perror("calloc");
        return EXIT_FAILURE;
    }
    for (size_t i = 0; i < MAX_CLIENTS; ++i)
        clients[i].fd = -1;

    int listen_fd = make_listening_socket(port);
    if (listen_fd == -1)
        return EXIT_FAILURE;

    epoll_fd = epoll_create1(0);
    if (epoll_fd == -1) {
        perror("epoll_create1");
        close(listen_fd);
        return EXIT_FAILURE;
    }

    struct epoll_event listener;
    listener.events = EPOLLIN | EPOLLET;
    listener.data.fd = listen_fd;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &listener) == -1) {
        perror("epoll_ctl listener");
        close(listen_fd);
        close(epoll_fd);
        return EXIT_FAILURE;
    }

    pthread_t *workers = calloc(worker_count, sizeof(*workers));
    if (!workers) {
        perror("calloc workers");
        return EXIT_FAILURE;
    }
    for (size_t i = 0; i < worker_count; ++i) {
        if (pthread_create(&workers[i], NULL, worker_main, NULL) != 0) {
            perror("pthread_create");
            worker_count = i;
            running = 0;
            break;
        }
    }

    struct epoll_event events[MAX_EVENTS];
    fprintf(stderr, "Listening on 0.0.0.0:%u with %zu workers\n", port, worker_count);

    while (running) {
        int count = epoll_wait(epoll_fd, events, MAX_EVENTS, 500);
        if (count == -1) {
            if (errno == EINTR)
                continue;
            perror("epoll_wait");
            break;
        }

        for (int i = 0; i < count; ++i) {
            if (events[i].data.fd == listen_fd)
                accept_connections(listen_fd);
            else {
                client *c = events[i].data.ptr;
                if (!c || c->state == CLIENT_FREE)
                    continue;
                if (events[i].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
                    close_client(c);
                } else if (c->state == CLIENT_READING && (events[i].events & EPOLLIN)) {
                    handle_readable(c);
                }
            }
        }
    }

    running = 0;
    for (size_t i = 0; i < worker_count; ++i)
        pthread_join(workers[i], NULL);

    close(listen_fd);
    close(epoll_fd);
    free(workers);
    free(clients);
    return EXIT_SUCCESS;
}
