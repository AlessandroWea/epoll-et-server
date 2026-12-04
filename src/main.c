#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#define LISTEN_BACKLOG 4096
#define MAX_EVENTS 4096
#define MAX_CLIENTS 65536
#define RECV_BUFFER 8192
#define DEFAULT_PORT 8080
#define DEFAULT_WORKERS 4
#define TAG_LISTENER 1
#define TAG_COMPLETION 2

typedef enum {
    CLIENT_FREE = 0,
    CLIENT_READING,
    CLIENT_QUEUED,
    CLIENT_READY,
    CLIENT_WRITING,
} client_state;

typedef struct client {
    int fd;
    _Atomic client_state state;
    char recv_buf[RECV_BUFFER];
    size_t recv_len;
    const char *send_ptr;
    size_t send_len;
    size_t send_offset;
} client;

static volatile sig_atomic_t running = 1;
static int epoll_fd = -1;
static int completion_fd = -1;
static client *clients;

static pthread_mutex_t work_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t work_cond = PTHREAD_COND_INITIALIZER;
static client *work_queue[MAX_CLIENTS];
static size_t work_head;
static size_t work_tail;
static size_t work_count;
static bool workers_stop;

static const char fixed_response[] =
    "HTTP/1.1 200 OK\r\n"
    "Content-Type: text/plain\r\n"
    "Content-Length: 13\r\n"
    "Connection: close\r\n"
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
    c->recv_len = 0;
    c->send_ptr = NULL;
    c->send_len = 0;
    c->send_offset = 0;
    atomic_store_explicit(&c->state, CLIENT_FREE, memory_order_release);
}

static client *take_client_slot(void) {
    static size_t next_slot;
    for (size_t i = 0; i < MAX_CLIENTS; ++i) {
        size_t index = (next_slot + i) % MAX_CLIENTS;
        if (atomic_load_explicit(&clients[index].state, memory_order_acquire) == CLIENT_FREE) {
            next_slot = (index + 1) % MAX_CLIENTS;
            return &clients[index];
        }
    }
    return NULL;
}

static int add_client_event(int fd, uint32_t events, client *c) {
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = events;
    ev.data.ptr = c;
    return epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

/* Called by the event-loop thread after it has removed the socket from epoll. */
static bool queue_response(client *c) {
    pthread_mutex_lock(&work_mutex);
    if (work_count == MAX_CLIENTS || workers_stop) {
        pthread_mutex_unlock(&work_mutex);
        return false;
    }

    atomic_store_explicit(&c->state, CLIENT_QUEUED, memory_order_release);
    work_queue[work_tail] = c;
    work_tail = (work_tail + 1) % MAX_CLIENTS;
    ++work_count;
    pthread_cond_signal(&work_cond);
    pthread_mutex_unlock(&work_mutex);
    return true;
}

/* Workers sleep on the condition variable until the event loop queues a request. */
static void *worker_main(void *arg) {
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&work_mutex);
        while (work_count == 0 && !workers_stop)
            pthread_cond_wait(&work_cond, &work_mutex);
        if (work_count == 0 && workers_stop) {
            pthread_mutex_unlock(&work_mutex);
            return NULL;
        }

        client *c = work_queue[work_head];
        work_head = (work_head + 1) % MAX_CLIENTS;
        --work_count;
        pthread_mutex_unlock(&work_mutex);

        c->send_ptr = fixed_response;
        c->send_len = sizeof(fixed_response) - 1;
        c->send_offset = 0;
        atomic_store_explicit(&c->state, CLIENT_READY, memory_order_release);

        uint64_t one = 1;
        while (write(completion_fd, &one, sizeof(one)) == -1 && errno == EINTR)
            ;
    }
}

static void process_completions(void) {
    uint64_t value;
    while (read(completion_fd, &value, sizeof(value)) == -1 && errno == EINTR)
        ;

    for (size_t i = 0; i < MAX_CLIENTS; ++i) {
        client *c = &clients[i];
        if (atomic_load_explicit(&c->state, memory_order_acquire) != CLIENT_READY)
            continue;

        atomic_store_explicit(&c->state, CLIENT_WRITING, memory_order_release);

        /* The socket was removed from epoll while the request was queued.
         * Send from the event-loop thread, re-adding it only if a partial
         * send leaves bytes pending. */
        for (;;) {
            ssize_t n = send(c->fd, c->send_ptr + c->send_offset,
                             c->send_len - c->send_offset, MSG_NOSIGNAL);
            if (n > 0) {
                c->send_offset += (size_t)n;
                if (c->send_offset == c->send_len) {
                    close_client(c);
                    break;
                }
            } else if (n == -1 && errno == EINTR) {
                continue;
            } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                if (add_client_event(c->fd, EPOLLOUT | EPOLLET | EPOLLRDHUP, c) == -1)
                    close_client(c);
                break;
            } else {
                close_client(c);
                break;
            }
        }
    }
}

static void accept_connections(int listen_fd) {
    for (;;) {
        int fd = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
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
        c->recv_len = 0;
        c->send_ptr = NULL;
        c->send_len = 0;
        c->send_offset = 0;
        atomic_store_explicit(&c->state, CLIENT_READING, memory_order_release);

        if (add_client_event(fd, EPOLLIN | EPOLLET | EPOLLRDHUP, c) == -1)
            close_client(c);
    }
}

static void handle_readable(client *c) {
    for (;;) {
        size_t available = sizeof(c->recv_buf) - c->recv_len - 1;
        ssize_t n = recv(c->fd, c->recv_buf + c->recv_len, available, 0);
        if (n > 0) {
            c->recv_len += (size_t)n;
            c->recv_buf[c->recv_len] = '\0';

            if (strstr(c->recv_buf, "\r\n\r\n")) {
                epoll_ctl(epoll_fd, EPOLL_CTL_DEL, c->fd, NULL);
                if (!queue_response(c))
                    close_client(c);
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
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd == -1)
        return -1;

    int one = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) == -1)
        goto fail;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == -1 ||
        listen(fd, LISTEN_BACKLOG) == -1)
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
    if (argc > 1) {
        char *end = NULL;
        long parsed = strtol(argv[1], &end, 10);
        if (!end || *end != '\0' || parsed < 1 || parsed > 65535) {
            fprintf(stderr, "invalid port: %s\n", argv[1]);
            return EXIT_FAILURE;
        }
        port = (uint16_t)parsed;
    }
    if (argc > 2) {
        char *end = NULL;
        unsigned long parsed = strtoul(argv[2], &end, 10);
        if (!end || *end != '\0' || parsed < 1 || parsed > 256) {
            fprintf(stderr, "worker count must be between 1 and 256\n");
            return EXIT_FAILURE;
        }
        worker_count = (size_t)parsed;
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    clients = calloc(MAX_CLIENTS, sizeof(*clients));
    if (!clients) {
        perror("calloc clients");
        return EXIT_FAILURE;
    }
    for (size_t i = 0; i < MAX_CLIENTS; ++i) {
        clients[i].fd = -1;
        atomic_init(&clients[i].state, CLIENT_FREE);
    }

    int listen_fd = make_listening_socket(port);
    if (listen_fd == -1) {
        free(clients);
        return EXIT_FAILURE;
    }
    epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    completion_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (epoll_fd == -1 || completion_fd == -1) {
        perror("epoll/eventfd setup");
        close(listen_fd);
        if (epoll_fd >= 0) close(epoll_fd);
        if (completion_fd >= 0) close(completion_fd);
        free(clients);
        return EXIT_FAILURE;
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLET;
    ev.data.u64 = TAG_LISTENER;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev) == -1) {
        perror("epoll_ctl listener");
        close(listen_fd); close(completion_fd); close(epoll_fd); free(clients);
        return EXIT_FAILURE;
    }
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLET;
    ev.data.u64 = TAG_COMPLETION;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, completion_fd, &ev) == -1) {
        perror("epoll_ctl eventfd");
        close(listen_fd); close(completion_fd); close(epoll_fd); free(clients);
        return EXIT_FAILURE;
    }

    pthread_t *workers = calloc(worker_count, sizeof(*workers));
    if (!workers) {
        perror("calloc workers");
        close(listen_fd); close(completion_fd); close(epoll_fd); free(clients);
        return EXIT_FAILURE;
    }
    size_t started_workers = 0;
    for (; started_workers < worker_count; ++started_workers) {
        int err = pthread_create(&workers[started_workers], NULL, worker_main, NULL);
        if (err != 0) {
            errno = err;
            perror("pthread_create");
            break;
        }
    }
    if (started_workers == 0) {
        free(workers); close(listen_fd); close(completion_fd); close(epoll_fd); free(clients);
        return EXIT_FAILURE;
    }

    struct epoll_event events[MAX_EVENTS];
    fprintf(stderr, "Listening on 0.0.0.0:%u with %zu workers\n", port, started_workers);
    while (running) {
        int count = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
        if (count == -1) {
            if (errno == EINTR)
                continue;
            perror("epoll_wait");
            break;
        }

        for (int i = 0; i < count; ++i) {
            uint64_t tag = events[i].data.u64;
            if (tag == TAG_LISTENER) {
                accept_connections(listen_fd);
            } else if (tag == TAG_COMPLETION) {
                process_completions();
            } else {
                client *c = events[i].data.ptr;
                client_state state = atomic_load_explicit(&c->state, memory_order_acquire);
                if (state == CLIENT_FREE || state == CLIENT_QUEUED || state == CLIENT_READY)
                    continue;
                if (events[i].events & (EPOLLERR | EPOLLHUP)) {
                    close_client(c);
                } else if (state == CLIENT_READING && (events[i].events & EPOLLIN)) {
                    handle_readable(c);
                } else if (state == CLIENT_WRITING && (events[i].events & EPOLLOUT)) {
                    for (;;) {
                        ssize_t n = send(c->fd, c->send_ptr + c->send_offset,
                                         c->send_len - c->send_offset, MSG_NOSIGNAL);
                        if (n > 0) {
                            c->send_offset += (size_t)n;
                            if (c->send_offset == c->send_len)
                                close_client(c);
                        } else if (n == -1 && errno == EINTR) {
                            continue;
                        } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                            break;
                        } else {
                            close_client(c);
                        }
                        break;
                    }
                }
            }
        }
    }

    pthread_mutex_lock(&work_mutex);
    workers_stop = true;
    pthread_cond_broadcast(&work_cond);
    pthread_mutex_unlock(&work_mutex);
    for (size_t i = 0; i < started_workers; ++i)
        pthread_join(workers[i], NULL);

    for (size_t i = 0; i < MAX_CLIENTS; ++i) {
        if (atomic_load_explicit(&clients[i].state, memory_order_acquire) != CLIENT_FREE)
            close_client(&clients[i]);
    }
    close(listen_fd);
    close(completion_fd);
    close(epoll_fd);
    pthread_cond_destroy(&work_cond);
    pthread_mutex_destroy(&work_mutex);
    free(workers);
    free(clients);
    return EXIT_SUCCESS;
}
