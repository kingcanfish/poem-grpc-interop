# gRPC interop tests of `poem-grpc`

[![gRPC interop](https://github.com/kingcanfish/poem-grpc-interop/actions/workflows/interop.yml/badge.svg)](https://github.com/kingcanfish/poem-grpc-interop/actions/workflows/interop.yml)

Tests [`poem-grpc`](https://github.com/poem-web/poem) against grpc-go, grpc-java
and grpc's own HTTP/2 test server. It tests the branch
[`grpc-interop`](https://github.com/kingcanfish/poem/tree/grpc-interop), which
merges the open pull requests for `poem-grpc`, to show that they work together
and what they fix.

## Results

Tests passed on an idle machine, with 1.86.0 of grpc-go and grpc-java:

| Client → server | `master` | With the pull requests |
| --- | --- | --- |
| grpc-go → poem | 21 / 22 | 22 / 22 |
| grpc-go → poem, TLS | 15 / 16 | 16 / 16 |
| grpc-java → poem, gzip | 17 / 18 | 18 / 18 |
| poem → grpc-go | 21 / 27 | 27 / 27 |
| poem → grpc-go, TLS | 4 / 4 | 4 / 4 |
| poem → grpc-java | 5 / 27 | 25 / 27 |
| poem → poem | 17 / 27 | 27 / 27 |
| poem → poem, gzip | 2 / 4 | 4 / 4 |
| poem → grpc's HTTP/2 server | 3 / 8 | 8 / 8 |

`master` is [`eddf7997`](https://github.com/poem-web/poem/commit/eddf7997).
It has no API for timeouts and trailers, so the cases that need one count as
failed. The [workflow](https://github.com/kingcanfish/poem-grpc-interop/actions/workflows/interop.yml)
runs both, and lists every failure in its summary.

### Streams

All kinds of streaming calls are tested, with poem as the client and as the
server. Besides the official cases, there are some of our own for streams that end
early or out of turn:

| Case | Checks |
| --- | --- |
| `half_duplex` | the server answers only after the last request message |
| `error_in_request` | a call fails with the error that its request stream ends with |
| `error_in_response` | the messages before an error arrive, and then the error |
| `server_sees_request_error` | the server doesn't take a request that ends with an error for a complete one |
| `server_sees_cancel_after_begin` | the server's handler stops when a client stream is cancelled |
| `server_sees_cancel_after_first_response` | the same for a bidirectional stream, with its request still open |
| `server_sees_cancel_of_responses` | the same for a server stream |

On `master`, a poem client ends a request cleanly when its stream fails, and the
call succeeds (fixed in #1241). When a bidirectional call is cancelled, the
server's handler goes on as long as the request is open (fixed in #1281).

The `server_sees_` cases need a server that records how its calls end, so they
run with poem and with grpc-go's test server plus an interceptor (`go/recorder`),
but not with grpc-java. A grpc-go client runs all of these cases against poem but
the two about request errors: it can only cancel a request.

### What still fails

- **`client_compressed_unary` and `client_compressed_streaming` with a grpc-java
  server.** They start with a message that the server should reject for not being
  compressed. grpc-java's server accepts it, so its own client fails too.
- **`max_concurrent_streams_connection_scaling`**, which is optional. A poem client
  uses one connection, and waits when the server allows no more streams on it.
- **20,000 small messages from grpc-go to a handler that reads them late**, with
  the default settings. h2 closes a connection with too many unread DATA frames
  of less than 256 bytes, and grpc-go sends one per message. This can also
  happen on a busy server. With a connection window of 16 MiB
  it passes, as the docs of `RouteGrpc` explain.

`run.py` expects these failures, and fails if one of them passes.

### What fails on a busy machine

These depend on the timing, and fail now and then in the workflow, whose
machines are small. `run.py` accepts them, but only with the error given, and
lists them as known races.

**`too_many_data_frames`** in `many_small_responses` with grpc-go, and in the
padding cases of the HTTP/2 server. `run.py` also accepts it with grpc-java, where
it hasn't been seen so far. It is the limit of h2 above, for a
client: the server sends thousands of tiny frames, 5 bytes each in the padding
cases, and the client is too slow to read them. `poem-grpc` puts small messages in
shared frames, so this doesn't happen between a poem client and a poem server. A
client has no setting for its connection window yet.

**`unspecific protocol error detected`** in `many_deadlines` with grpc-java. When
the server is the first to see that a deadline has passed, it sends RST_STREAM and
then, sometimes, HEADERS on the same stream, which HTTP/2 forbids. h2 closes the
connection for it, as [RFC 9113](https://www.rfc-editor.org/rfc/rfc9113#section-5.1)
allows, and the next call on it fails. This happened in 127 of 178 runs under
load, each time with these frames on the stream (`>` from the client, `<` from the
server):

```text
> HEADERS
< RST_STREAM CANCEL
< HEADERS END_STREAM
```

### What isn't tested

- Whether a single message was compressed: `poem-grpc` doesn't tell.
- The status of a cancelled call: a poem client cancels it by dropping it. The
  tests check that the connection can still be used, and that the server notices.
- The cases above for streams with a grpc-java client.
- Authentication, ORCA and xDS, which `poem-grpc` doesn't have.

## Pull requests

In the order they were merged, each up to the commit given:

| Pull request | Commit |
| --- | --- |
| [#1270](https://github.com/poem-web/poem/pull/1270) | `898bbffc` fix(tls): replace the builders deprecated in rustls 0.23.49 |
| [#1241](https://github.com/poem-web/poem/pull/1241) | `b4bbadbc` fix(grpc): follow-ups to #1236 (stream errors, status codes, and others) |
| [#1278](https://github.com/poem-web/poem/pull/1278) | `4e9a7e94` fix(grpc): follow the gRPC compression spec when negotiating encodings |
| [#1279](https://github.com/poem-web/poem/pull/1279) | `c7f6258d` feat(grpc): limit the size of received messages to 4 MiB by default |
| [#1280](https://github.com/poem-web/poem/pull/1280) | `0acea1e3` feat(grpc): support call deadlines with grpc-timeout |
| [#1276](https://github.com/poem-web/poem/pull/1276) | `e30aa95d` fix(grpc): send small messages in shared DATA frames |
| [#1277](https://github.com/poem-web/poem/pull/1277) | `6bdd2763` fix(grpc): answer unknown methods and non-gRPC requests as the spec says |
| [#1272](https://github.com/poem-web/poem/pull/1272) | `c7afb3a3` fix(grpc): give failed calls the codes of the gRPC spec, without hanging |
| [#1281](https://github.com/poem-web/poem/pull/1281) | `059f4643` fix(grpc): end a streaming request when its call ends |
| [#1273](https://github.com/poem-web/poem/pull/1273) | `c3239343` feat(grpc): send and read the metadata and details of an error status |
| [#1274](https://github.com/poem-web/poem/pull/1274) | `334bc9d7` feat(grpc): send and read the trailers of successful responses |

#1242, #1246 and #1275 aren't included: they change tests, CI and `poem-worker`,
but not `poem-grpc` itself.

Conflicts were resolved by hand in the merge commits. Nearly all are additions
in the same place. One test, `stalled_response_after_error` of #1272, expects
another code because of #1278, and some got the arguments that another pull
request adds to a function.

## Running the tests

This needs Rust, `protoc`, Go, Java 17 or later with Maven, Python 3.9 or later,
OpenSSL and curl, on Linux or macOS.

```sh
./setup.sh  # downloads and builds everything into build/
./run.py    # takes about a minute
```

`poem/Cargo.lock` has the commit of the branch that is tested. To test its latest
one, run `cargo update poem-grpc` in `poem/`.

To test `master`, or another version set in `poem/master.toml`:

```sh
cd poem && cargo --config master.toml build --release --no-default-features
cd .. && ./run.py --report
```

`--no-default-features` is for versions without timeouts and trailers. This changes
`poem/Cargo.lock`; `git checkout poem/Cargo.lock` goes back to the branch.

## Files

- `poem/`: the client and server of the interop tests, with `poem-grpc`.
- `go/`: the versions of grpc-go's programs, and our own: `small/` sends many small
  messages, `streams/` has the cases for streams, and `recorder/` is the server
  that records how calls end.
- `java/`: the versions of grpc-java's programs.
- `http2_server/`: the changes that grpc's HTTP/2 test server needs to run with
  Python 3.
- `build/`: everything downloaded or generated. None of it is in the repository.

The test cases are described in grpc's
[interop](https://github.com/grpc/grpc/blob/master/doc/interop-test-descriptions.md)
and [HTTP/2 interop](https://github.com/grpc/grpc/blob/master/doc/http2-interop-test-descriptions.md)
documents. `concurrent_large_unary`, the `many_` cases, the small messages of grpc-go
and the cases listed under [Streams](#streams) are our own.

`http2_server/python3.patch` contains lines of
[grpc/grpc](https://github.com/grpc/grpc/tree/master/test/http2_test), copyright
gRPC authors, under the
[Apache License 2.0](https://github.com/grpc/grpc/blob/master/LICENSE).
