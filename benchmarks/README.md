# HTTP/1.1 keep-alive benchmark

Run from the checkout after installing the development dependencies.
Each round starts a new Anycorn server in a separate process on an ephemeral loopback port.
The same asyncio client drives either server backend, with one outstanding GET per connection.
The ASGI application consumes the request and sends a 16-byte body.
The client checks the status, length, payload and connection reuse on every response.

```sh
uv run --locked python benchmarks/http1.py --backend trio --connections 1 --warmup 1 --duration 5 --rounds 3
uv run --locked python benchmarks/http1.py --backend asyncio --connections 32 --warmup 1 --duration 5 --rounds 3
```

Use both connection counts on both backends when comparing revisions.
On Linux, pin the client with taskset and use `--server-cpu` to pin the server to a different physical core.
Alternate revision order across rounds and compare medians and spread on an otherwise idle machine.

Each output line is a JSON object with separate `warmup` and `measurement` results.
Both windows report elapsed seconds, completed requests, requests per second and nearest-rank p50 and p99 round-trip latency in milliseconds.
Connection setup precedes warmup.
All warmup responses finish before measurement begins on the same sockets, with fresh counters and latency samples.
Both windows include the final in-flight responses, so actual elapsed time can exceed the requested duration.
Keep-alive request limits are raised for this run to avoid connection recycling.
Only successful rounds are printed.

This is a closed-loop HTTP overhead measurement.
The client can limit throughput at high concurrency, and sampling uses memory proportional to completed requests per window.
It excludes TLS, application storage and external network latency.

To compare HTTP/1.1 response coalescing, set `Config.h11_coalesce_max_bytes` on the server.
The default of zero sends response headers as soon as the application starts the response.
With a positive limit, a fixed-length response up to that many bytes can send its headers and first body chunk in a single write.
The first body event flushes the headers even if the chunk is empty.
Leave the setting at zero if clients rely on receiving headers before the application produces a body.

For streaming uploads, compare `Config.tcp_batch_reads` with both settings under mixed load.
The default (`False`) requests up to 64 KiB per TCP read.
Enabling it starts at 64 KiB and requests up to 256 KiB after receiving at least one full chunk.
It never waits for the buffer to fill.
A read under 64 KiB returns the next request to 64 KiB.
Within a larger read the server yields before the next piece once dispatch has taken 100 µs, then reduces the next read to 64 KiB.
This is a scheduling target checked between pieces, not a deadline on a single dispatch.
The server still delivers at most 64 KiB to the protocol at a time, checks for cancellation between pieces and waits on a full application queue.
Up to 192 KiB of additional input can be held per connection while a piece is blocked.
The read timeout covers each socket receive, as before.
This applies to all protocols on the listener.
It can reduce scheduler turns for large uploads on asyncio at the cost of more work between turns for other connections.
Measure small request latency alongside upload throughput and p99, especially on Trio.
The GET benchmark above does not exercise large reads.
