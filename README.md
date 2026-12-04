# epoll-et-server

A Linux HTTP server in C using edge-triggered `epoll`, a preallocated pool of 65,536 client contexts, and a configurable worker pool. Workers block on a condition variable while idle. They load requested HTML files from the document root; the event-loop thread owns socket I/O and sends responses.

## Build and run

```sh
make
./epoll-et-server [port] [workers] [web-root]
```

Defaults: port `8080`, 4 workers, and `www` as the document root. Create `www/index.html` for `/` or put other `.html` files in `www` and request them by name. The document root must exist. For example:

```sh
mkdir -p www
printf '<h1>Hello from HTML</h1>\n' > www/index.html
make
./epoll-et-server 8080 4 www
curl -i http://127.0.0.1:8080/
```

Only `GET` requests for `.html` files directly inside the document-root directory are served. `/` maps to `index.html`; query strings are ignored. Directory traversal and symlink targets are not served. Each response closes the connection. Files are limited to 2 MiB; request headers are limited to the fixed receive buffer and minimally parsed.
