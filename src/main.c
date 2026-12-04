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
#include <sys/stat.h>
#include <unistd.h>

#define LISTEN_BACKLOG 4096
#define MAX_EVENTS 4096
#define MAX_CLIENTS 65536
#define RECV_BUFFER 8192
#define MAX_FILE_SIZE (2 * 1024 * 1024)
#define DEFAULT_PORT 8080
#define DEFAULT_WORKERS 4
#define DEFAULT_WEB_ROOT "www"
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
    char *response;
    size_t response_len;
    size_t send_offset;
} client;

static volatile sig_atomic_t running = 1;
static int epoll_fd = -1;
static int completion_fd = -1;
static int web_root_fd = -1;
static client *clients;

static pthread_mutex_t work_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t work_cond = PTHREAD_COND_INITIALIZER;
static client *work_queue[MAX_CLIENTS];
static size_t work_head;
static size_t work_tail;
static size_t work_count;
static bool workers_stop;

static void signal_handler(int signum) {
    (void)signum;
    running = 0;
}

static void close_client(client *c) {
    if (c->fd >= 0) {
        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, c->fd, NULL);
        close(c->fd);
    }
    free(c->response);
    c->fd = -1;
    c->recv_len = 0;
    c->response = NULL;
    c->response_len = 0;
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

static char *make_response(const char *status, const char *body, size_t body_len,
                           size_t *response_len) {
    int header_len = snprintf(NULL, 0,
                               "HTTP/1.1 %s\r\n"
                               "Content-Type: text/html; charset=utf-8\r\n"
                               "Content-Length: %zu\r\n"
                               "Connection: close\r\n\r\n",
                               status, body_len);
    if (header_len < 0)
        return NULL;

    size_t total = (size_t)header_len + body_len;
    char *response = malloc(total ? total : 1);
    if (!response)
        return NULL;
    if (snprintf(response, (size_t)header_len + 1,
                 "HTTP/1.1 %s\r\n"
                 "Content-Type: text/html; charset=utf-8\r\n"
                 "Content-Length: %zu\r\n"
                 "Connection: close\r\n\r\n",
                 status, body_len) != header_len) {
        free(response);
        return NULL;
    }
    memcpy(response + header_len, body, body_len);
    *response_len = total;
    return response;
}

static char *make_error_response(const char *status, const char *message,
                                 size_t *response_len) {
    char body[256];
    int n = snprintf(body, sizeof(body),
                     "<!doctype html><html><body><h1>%s</h1></body></html>\n", message);
    if (n < 0 || (size_t)n >= sizeof(body))
        return NULL;
    return make_response(status, body, (size_t)n, response_len);
}

/* Restrict requests to a single .html file beneath the configured document
 * root. openat + O_NOFOLLOW prevents symlink traversal outside that root. */
static char *load_html_response(client *c, size_t *response_len) {
    char method[8];
    char target[RECV_BUFFER];
    char version[16];
    if (sscanf(c->recv_buf, "%7s %8191s %15s", method, target, version) != 3 ||
        target[0] != '/')
        return make_error_response("400 Bad Request", "Bad Request", response_len);

    if (strcmp(method, "GET") != 0)
        return make_error_response("405 Method Not Allowed", "Method Not Allowed", response_len);

    if (strcmp(target, "/") == 0)
        strcpy(target, "/index.html");
    char *query = strchr(target, '?');
    if (query)
        *query = '\0';

    const char *name = target + 1;
    size_t name_len = strlen(name);
    if (name_len < 6 || strcmp(name + name_len - 5, ".html") != 0 ||
        strchr(name, '/') || strstr(name, ".."))
        return make_error_response("404 Not Found", "Not Found", response_len);
    for (size_t i = 0; i < name_len; ++i) {
        unsigned char ch = (unsigned char)name[i];
        if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
              (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.'))
            return make_error_response("404 Not Found", "Not Found", response_len);
    }

    int fd = openat(web_root_fd, name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd == -1)
        return make_error_response("404 Not Found", "Not Found", response_len);

    struct stat st;
    if (fstat(fd, &st) == -1 || !S_ISREG(st.st_mode) || st.st_size < 0 ||
        (uintmax_t)st.st_size > MAX_FILE_SIZE) {
        close(fd);
        return make_error_response("404 Not Found", "Not Found", response_len);
    }

    size_t body_len = (size_t)st.st_size;
    char *body = malloc(body_len ? body_len : 1);
    if (!body) {
        close(fd);
        return NULL;
    }
    size_t offset = 0;
    while (offset < body_len) {
        ssize_t n = read(fd, body + offset, body_len - offset);
        if (n > 0) {
            offset += (size_t)n;
        } else if (n == -1 && errno == EINTR) {
            continue;
        } else {
            free(body);
            close(fd);
            return make_error_response("500 Internal Server Error", "Internal Server Error", response_len);
        }
    }
    close(fd);

    char *response = make_response("200 OK", body, body_len, response_len);
    free(body);
    return response;
}

/* Workers sleep on the condition variable while idle, then load the requested
 * HTML file and wake the event loop through eventfd. */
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

        size_t response_len = 0;
        char *response = load_html_response(c, &response_len);
        if (!response)
            response = make_error_response("500 Internal Server Error", "Internal Server Error", &response_len);
        c->response = response;
        c->response_len = response_len;
        c->send_offset = 0;
        atomic_store_explicit(&c->state, CLIENT_READY, memory_order_release);

        uint64_t one = 1;
        while (write(completion_fd, &one, sizeof(one)) == -1 && errno == EINTR)
            ;
    }
}

static void send_ready_response(client *c) {
    atomic_store_explicit(&c->state, CLIENT_WRITING, memory_order_release);
    for (;;) {
        ssize_t n = send(c->fd, c->response + c->send_offset,
                         c->response_len - c->send_offset, MSG_NOSIGNAL);
        if (n > 0) {
            c->send_offset += (size_t)n;
            if (c->send_offset == c->response_len) {
                close_client(c);
                return;
            }
        } else if (n == -1 && errno == EINTR) {
            continue;
        } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            if (add_client_event(c->fd, EPOLLOUT | EPOLLET | EPOLLRDHUP, c) == -1)
                close_client(c);
            return;
        } else {
            close_client(c);
            return;
        }
    }
}

static void process_completions(void) {
    uint64_t value;
    while (read(completion_fd, &value, sizeof(value)) == -1 && errno == EINTR)
        ;

    for (size_t i = 0; i < MAX_CLIENTS; ++i) {
        client *c = &clients[i];
        if (atomic_load_explicit(&c->state, memory_order_acquire) == CLIENT_READY)
            send_ready_response(c);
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
        c->response = NULL;
        c->response_len = 0;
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
                if (epoll_ctl(epoll_fd, EPOLL_CTL_DEL, c->fd, NULL) == -1 || !queue_response(c))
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
    const char *web_root = DEFAULT_WEB_ROOT;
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
    if (argc > 3)
        web_root = argv[3];

    web_root_fd = open(web_root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (web_root_fd == -1) {
        perror("open web root");
        return EXIT_FAILURE;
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
        close(web_root_fd);
        return EXIT_FAILURE;
    }
    for (size_t i = 0; i < MAX_CLIENTS; ++i) {
        clients[i].fd = -1;
        atomic_init(&clients[i].state, CLIENT_FREE);
    }

    int listen_fd = make_listening_socket(port);
    if (listen_fd == -1) {
        free(clients); close(web_root_fd);
        return EXIT_FAILURE;
    }
    epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    completion_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (epoll_fd == -1 || completion_fd == -1) {
        perror("epoll/eventfd setup");
        close(listen_fd);
        if (epoll_fd >= 0) close(epoll_fd);
        if (completion_fd >= 0) close(completion_fd);
        free(clients); close(web_root_fd);
        return EXIT_FAILURE;
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLET;
    ev.data.u64 = TAG_LISTENER;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev) == -1) {
        perror("epoll_ctl listener");
        close(listen_fd); close(completion_fd); close(epoll_fd); free(clients); close(web_root_fd);
        return EXIT_FAILURE;
    }
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLET;
    ev.data.u64 = TAG_COMPLETION;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, completion_fd, &ev) == -1) {
        perror("epoll_ctl eventfd");
        close(listen_fd); close(completion_fd); close(epoll_fd); free(clients); close(web_root_fd);
        return EXIT_FAILURE;
    }

    pthread_t *workers = calloc(worker_count, sizeof(*workers));
    if (!workers) {
        perror("calloc workers");
        close(listen_fd); close(completion_fd); close(epoll_fd); free(clients); close(web_root_fd);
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
        free(workers); close(listen_fd); close(completion_fd); close(epoll_fd); free(clients); close(web_root_fd);
        return EXIT_FAILURE;
    }

    struct epoll_event events[MAX_EVENTS];
    fprintf(stderr, "Listening on 0.0.0.0:%u with %zu workers, serving %s\n",
            port, started_workers, web_root);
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
                if (events[i].events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
                    close_client(c);
                } else if (state == CLIENT_READING && (events[i].events & EPOLLIN)) {
                    handle_readable(c);
                } else if (state == CLIENT_WRITING && (events[i].events & EPOLLOUT)) {
                    send_ready_response(c);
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
    close(listen_fd); close(completion_fd); close(epoll_fd); close(web_root_fd);
    pthread_cond_destroy(&work_cond);
    pthread_mutex_destroy(&work_mutex);
    free(workers);
    free(clients);
    return EXIT_SUCCESS;
}
