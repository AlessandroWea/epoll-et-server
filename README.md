# epoll-et-server

A Linux HTTP server in C using edge-triggered `epoll`, a preallocated pool of 65,536 client contexts, and a configurable worker pool. Workers block on a condition variable while idle instead of repeatedly scanning all client slots. The event-loop thread owns socket I/O; workers prepare queued responses and notify the loop through `eventfd`.

## Build and run

```sh
make
./epoll-et-server [port] [workers]
```

Defaults: port `8080`, 4 workers. Worker count can be set from 1 to 256.

```sh
curl http://127.0.0.1:8080/
```

Each completed request receives a fixed `200 OK` plain-text response containing `Hello, world!`. The connection closes after the response. Press `Ctrl+C` to stop the server.

The initial request handling is intentionally minimal: it treats `\r\n\r\n` as the end of the request headers, does not parse methods or paths, and closes requests whose headers exceed the fixed receive buffer.
