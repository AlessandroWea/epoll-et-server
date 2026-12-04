# epoll-et-server

A Linux HTTP server written in C using:

- edge-triggered `epoll` (`EPOLLET`)
- a preallocated pool of 65,536 client contexts
- nonblocking sockets
- one thread per configured worker
- a fixed plain-text HTTP/1.1 response

## Build and run

```sh
make
./epoll-et-server [port] [workers]
```

The defaults are port `8080` and `4` workers.

```sh
curl http://127.0.0.1:8080/
```

A request is answered with:

```text
HTTP/1.1 200 OK
Content-Type: text/plain
Content-Length: 13
Connection: keep-alive

Hello, world!
```

Press `Ctrl+C` to stop the server.

## Design limitations

This first implementation is intentionally small. HTTP request parsing is limited to detecting `\r\n\r\n`, and worker threads currently scan the client pool rather than consuming a work queue.
