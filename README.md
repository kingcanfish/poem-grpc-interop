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
| grpc-go → poem | 16 / 17 | 17 / 17 |
| grpc-go → poem, TLS | 15 / 16 | 16 / 16 |
| grpc-java → poem, gzip | 17 / 18 | 18 / 18 |
| poem → grpc-go | 17 / 20 | 20 / 20 |
| poem → grpc-go, TLS | 2 / 2 | 2 / 2 |
| poem → grpc-java | 5 / 24 | 22 / 24 |
| poem → poem | 13 / 20 | 20 / 20 |
| poem → poem, gzip | 2 / 4 | 4 / 4 |
| poem → grpc's HTTP/2 server | 3 / 8 | 8 / 8 |

`master` is [`eddf7997`](https://github.com/poem-web/poem/commit/eddf7997).
It has no API for timeouts and trailers, so the cases that need one count as
failed. The [workflow](https://github.com/kingcanfish/poem-grpc-interop/actions/workflows/interop.yml)
runs both, and lists every failure in its summary.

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
  tests check that the connection can still be used.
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
- `go/`: the versions of grpc-go's programs, and `small/`, which sends many small
  messages.
- `java/`: the versions of grpc-java's programs.
- `http2_server/`: the changes that grpc's HTTP/2 test server needs to run with
  Python 3.
- `build/`: everything downloaded or generated. None of it is in the repository.

The test cases are described in grpc's
[interop](https://github.com/grpc/grpc/blob/master/doc/interop-test-descriptions.md)
and [HTTP/2 interop](https://github.com/grpc/grpc/blob/master/doc/http2-interop-test-descriptions.md)
documents. `concurrent_large_unary`, the `many_` cases and the small messages of
grpc-go are our own.

`http2_server/python3.patch` contains lines of
[grpc/grpc](https://github.com/grpc/grpc/tree/master/test/http2_test), copyright
gRPC authors, under the
[Apache License 2.0](https://github.com/grpc/grpc/blob/master/LICENSE).
