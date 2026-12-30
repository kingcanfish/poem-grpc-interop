//! The client of the gRPC interop tests: `client <uri> <case>...`
//!
//! Prints `PASS <case>` or `FAIL <case>: <error>` for each. `CA_CERT` is the
//! certificate to trust for `https`.
//!
//! The cases are those of
//! <https://github.com/grpc/grpc/blob/master/doc/interop-test-descriptions.md>
//! and <https://github.com/grpc/grpc/blob/master/doc/http2-interop-test-descriptions.md>,
//! and some of its own: those starting with `many_` or `concurrent_`, and those
//! after `half_duplex`.

use std::{
    process::ExitCode,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::{StreamExt, TryStreamExt, future::join_all, stream};
use poem_grpc::{
    ClientConfig, Code, CompressionEncoding, Request, Response, Status, Streaming,
    client::GrpcClient, codec::ProstCodec,
};
use poem_grpc_interop::{CALL_ID, CALL_OUTCOME, ECHO_INITIAL, ECHO_TRAILING, payload, pb::*};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::UnboundedReceiverStream;

const CASE_TIMEOUT: Duration = Duration::from_secs(30);

type CaseResult = Result<(), String>;
type Outputs = Streaming<StreamingOutputCallResponse>;

macro_rules! check {
    ($condition:expr, $($message:tt)*) => {
        if !$condition {
            return Err(format!($($message)*));
        }
    };
}

fn describe(status: Status) -> String {
    let message = status.message().unwrap_or_default();
    format!("{:?} {message:?}", status.code())
}

fn large_request() -> SimpleRequest {
    SimpleRequest {
        response_size: 314159,
        payload: payload(271828),
        ..Default::default()
    }
}

/// Asks for a message of each of `sizes`, with a payload of `size` bytes.
fn output_request(sizes: &[i32], size: usize) -> StreamingOutputCallRequest {
    StreamingOutputCallRequest {
        response_parameters: sizes
            .iter()
            .map(|&size| ResponseParameters {
                size,
                ..Default::default()
            })
            .collect(),
        payload: payload(size),
        ..Default::default()
    }
}

fn input_request(size: usize) -> StreamingInputCallRequest {
    StreamingInputCallRequest {
        payload: payload(size),
        ..Default::default()
    }
}

fn output_size(response: &StreamingOutputCallResponse) -> usize {
    response.payload.as_ref().map_or(0, |p| p.body.len())
}

/// Reads a response to its end, and returns the sizes of its messages.
async fn output_sizes(response: Result<Response<Outputs>, Status>) -> Result<Vec<usize>, Status> {
    let outputs = response?.into_inner();
    outputs
        .map_ok(|output| output_size(&output))
        .try_collect()
        .await
}

/// A request stream of `request` that stays open.
fn open_request(
    request: StreamingOutputCallRequest,
) -> Request<Streaming<StreamingOutputCallRequest>> {
    Request::new_streaming(stream::iter([Ok(request)]).chain(stream::pending()))
}

const ABORTED: &str = "aborted after some messages";

fn aborted() -> Status {
    Status::new(Code::Aborted).with_message(ABORTED)
}

fn check_aborted(call: &str, status: Option<Status>) -> CaseResult {
    let status = status.ok_or(format!("{call}: no error"))?;
    check!(
        status.code() == Code::Aborted && status.message() == Some(ABORTED),
        "{call}: {}",
        describe(status)
    );
    Ok(())
}

/// Each process runs one case that needs an ID.
fn call_id() -> String {
    format!("poem-{}", std::process::id())
}

fn with_id<T>(mut request: Request<T>) -> Request<T> {
    request.metadata_mut().insert(CALL_ID, call_id());
    request
}

fn config(uri: &str) -> ClientConfig {
    let builder = ClientConfig::builder().uri(uri);
    let Ok(ca_cert) = std::env::var("CA_CERT") else {
        return builder.build().unwrap();
    };
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_file_iter(ca_cert).unwrap() {
        roots.add(certificate.unwrap()).unwrap();
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    builder.tls_config(tls_config).build().unwrap()
}

/// The cases, with a client that has a connection of its own.
struct Cases {
    uri: String,
    client: TestServiceClient,
}

impl Cases {
    fn new(uri: &str) -> Self {
        Self {
            uri: uri.to_string(),
            client: TestServiceClient::new(config(uri)),
        }
    }

    async fn run(&self, case: &str) -> CaseResult {
        match case {
            "empty_unary" => self.empty_unary().await,
            // The HTTP/2 server misbehaves in a way that the call must survive.
            "large_unary" | "ping" | "data_frame_padding" | "no_df_padding_sanity_test" => {
                self.large_unary().await
            }
            "client_streaming" => self.client_streaming().await,
            "server_streaming" => self.server_streaming().await,
            "ping_pong" => self.ping_pong().await,
            "empty_stream" => self.empty_stream().await,
            "custom_metadata" => self.custom_metadata().await,
            "status_code_and_message" => self.status("test status message").await,
            "special_status_message" => {
                self.status(
                    "\t\ntest with whitespace\r\nand Unicode BMP ☺ and non-BMP \u{1F608}\t\n",
                )
                .await
            }
            "unimplemented_method" => {
                self.unimplemented("/grpc.testing.TestService/UnimplementedCall")
                    .await
            }
            "unimplemented_service" => {
                self.unimplemented("/grpc.testing.UnimplementedService/UnimplementedCall")
                    .await
            }
            "cancel_after_begin" => self.cancel_after_begin().await,
            "cancel_after_first_response" => self.cancel_after_first_response().await,
            "timeout_on_sleeping_server" => self.timeout_on_sleeping_server().await,
            "client_compressed_unary" => self.client_compressed_unary().await,
            "client_compressed_streaming" => self.client_compressed_streaming().await,
            "server_compressed_unary" => self.server_compressed_unary().await,
            "server_compressed_streaming" => self.server_compressed_streaming().await,
            "rpc_soak" => self.rpc_soak().await,
            "channel_soak" => self.channel_soak().await,
            "goaway" => self.goaway().await,
            "max_streams" => self.max_streams().await,
            "rst_after_header" | "rst_during_data" | "rst_after_data" => self.reset().await,
            "max_concurrent_streams_connection_scaling" => self.connection_scaling().await,
            "concurrent_large_unary" => self.concurrent_large_unary().await,
            "many_small_requests" => self.many_small_requests().await,
            "many_small_responses" => self.many_small_responses().await,
            "many_deadlines" => self.many_deadlines().await,
            "half_duplex" => self.half_duplex().await,
            "error_in_request" => self.error_in_request().await,
            "error_in_response" => self.error_in_response().await,
            "server_sees_request_error" => self.server_sees_request_error().await,
            "server_sees_cancel_after_begin" => self.server_sees_cancel_after_begin().await,
            "server_sees_cancel_after_first_response" => {
                self.server_sees_cancel_after_first_response().await
            }
            "server_sees_cancel_of_responses" => self.server_sees_cancel_of_responses().await,
            _ => Err("unknown case".to_string()),
        }
    }

    async fn empty_unary(&self) -> CaseResult {
        let response = self.client.empty_call(Request::new(Empty {})).await;
        response.map(|_| ()).map_err(describe)
    }

    async fn large_unary(&self) -> CaseResult {
        let response = self.client.unary_call(Request::new(large_request())).await;
        let response = response.map_err(describe)?.into_inner();
        let size = response.payload.map_or(0, |p| p.body.len());
        check!(size == 314159, "response of {size} bytes");
        Ok(())
    }

    async fn client_streaming(&self) -> CaseResult {
        let requests = [27182, 8, 1828, 45904].map(|size| Ok(input_request(size)));
        let request = Request::new_streaming(stream::iter(requests));
        let response = self.client.streaming_input_call(request).await;
        let size = response
            .map_err(describe)?
            .into_inner()
            .aggregated_payload_size;
        check!(size == 74922, "the server got {size} bytes");
        Ok(())
    }

    async fn server_streaming(&self) -> CaseResult {
        let request = Request::new(output_request(&[31415, 9, 2653, 58979], 0));
        let response = self.client.streaming_output_call(request).await;
        let sizes = output_sizes(response).await.map_err(describe)?;
        check!(sizes == [31415, 9, 2653, 58979], "responses of {sizes:?}");
        Ok(())
    }

    async fn ping_pong(&self) -> CaseResult {
        const SIZES: [(i32, usize); 4] = [(31415, 27182), (9, 8), (2653, 1828), (58979, 45904)];

        let (requests, receiver) = tokio::sync::mpsc::unbounded_channel();
        let send = |(response_size, request_size)| {
            let request = output_request(&[response_size], request_size);
            requests.send(Ok(request)).map_err(|_| "the request ended")
        };
        send(SIZES[0])?;
        let request = Request::new_streaming(UnboundedReceiverStream::new(receiver));
        let response = self.client.full_duplex_call(request).await;
        let mut responses = response.map_err(describe)?.into_inner();
        for (i, (expected, _)) in SIZES.into_iter().enumerate() {
            let response = responses.try_next().await.map_err(describe)?;
            let size = response.as_ref().map(output_size);
            check!(
                size == Some(expected as usize),
                "response {i} of {size:?} bytes"
            );
            if let Some(next) = SIZES.get(i + 1) {
                send(*next)?;
            }
        }
        drop(requests);
        let end = responses.try_next().await.map_err(describe)?;
        check!(end.is_none(), "a fifth response");
        Ok(())
    }

    async fn empty_stream(&self) -> CaseResult {
        let request = Request::new_streaming(stream::empty());
        let response = self.client.full_duplex_call(request).await;
        let sizes = output_sizes(response).await.map_err(describe)?;
        check!(sizes.is_empty(), "responses of {sizes:?}");
        Ok(())
    }

    async fn custom_metadata(&self) -> CaseResult {
        const INITIAL: &str = "test_initial_metadata_value";
        const TRAILING: [u8; 3] = [0xab; 3];

        fn with_metadata<T>(mut request: Request<T>) -> Request<T> {
            request.metadata_mut().insert(ECHO_INITIAL, INITIAL);
            request.metadata_mut().insert_bin(ECHO_TRAILING, TRAILING);
            request
        }

        let request = with_metadata(Request::new(large_request()));
        let response = self.client.unary_call(request).await.map_err(describe)?;
        let initial = response.metadata().get(ECHO_INITIAL);
        check!(initial == Some(INITIAL), "unary headers: {initial:?}");
        #[cfg(feature = "trailers")]
        {
            let trailing = response.trailers().get_bin(ECHO_TRAILING);
            let expected = Some(TRAILING.to_vec());
            check!(trailing == expected, "unary trailers: {trailing:?}");
        }

        let requests = stream::iter([Ok(output_request(&[314159], 271828))]);
        let request = with_metadata(Request::new_streaming(requests));
        let response = self.client.full_duplex_call(request).await;
        let response = response.map_err(describe)?;
        let initial = response.metadata().get(ECHO_INITIAL);
        check!(initial == Some(INITIAL), "stream headers: {initial:?}");
        #[cfg(feature = "trailers")]
        {
            let trailers = response.trailers().clone();
            output_sizes(Ok(response)).await.map_err(describe)?;
            let trailing = trailers.get_bin(ECHO_TRAILING);
            let expected = Some(TRAILING.to_vec());
            check!(trailing == expected, "stream trailers: {trailing:?}");
            Ok(())
        }
        #[cfg(not(feature = "trailers"))]
        Err("this version can't read trailers".to_string())
    }

    async fn status(&self, message: &str) -> CaseResult {
        let status = Some(EchoStatus {
            code: 2,
            message: message.to_string(),
        });
        let request = SimpleRequest {
            response_status: status.clone(),
            ..Default::default()
        };
        let unary = self.client.unary_call(Request::new(request)).await.err();
        let request = StreamingOutputCallRequest {
            response_status: status,
            ..Default::default()
        };
        let request = Request::new_streaming(stream::iter([Ok(request)]));
        let streaming = output_sizes(self.client.full_duplex_call(request).await).await;

        for (kind, status) in [("unary", unary), ("streaming", streaming.err())] {
            let status = status.ok_or(format!("the {kind} call succeeded"))?;
            check!(
                status.code() == Code::Unknown && status.message() == Some(message),
                "{kind}: {}",
                describe(status)
            );
        }
        Ok(())
    }

    async fn unimplemented(&self, path: &str) -> CaseResult {
        let client = GrpcClient::new(config(&self.uri));
        let codec = ProstCodec::<Empty, Empty>::default();
        let response = client.unary(path, codec, Request::new(Empty {})).await;
        let status = response.err().ok_or("the call succeeded")?;
        check!(status.code() == Code::Unimplemented, "{}", describe(status));
        Ok(())
    }

    // A call is cancelled by dropping it, so there is no status to check: only
    // that the connection can still be used.

    async fn cancel_after_begin(&self) -> CaseResult {
        let request = Request::new_streaming(stream::pending());
        let call = self.client.streaming_input_call(request);
        let ended = timeout(Duration::from_millis(100), call).await.is_ok();
        check!(!ended, "the call ended");
        self.large_unary().await
    }

    async fn cancel_after_first_response(&self) -> CaseResult {
        let request = open_request(output_request(&[31415], 27182));
        let response = self.client.full_duplex_call(request).await;
        let mut responses = response.map_err(describe)?.into_inner();
        let response = responses.try_next().await.map_err(describe)?;
        check!(response.is_some(), "no response");
        drop(responses);
        self.large_unary().await
    }

    #[cfg(feature = "timeout")]
    async fn timeout_on_sleeping_server(&self) -> CaseResult {
        let mut request = open_request(output_request(&[], 27182));
        request.set_timeout(Duration::from_millis(1));
        let response = self.client.full_duplex_call(request).await;
        let status = output_sizes(response).await.err();
        let status = status.ok_or("the call succeeded")?;
        check!(
            status.code() == Code::DeadlineExceeded,
            "{}",
            describe(status)
        );
        Ok(())
    }

    #[cfg(not(feature = "timeout"))]
    async fn timeout_on_sleeping_server(&self) -> CaseResult {
        Err("this version has no timeouts".to_string())
    }

    /// Checks that a server rejects a message that isn't compressed but should
    /// be, without which the compression cases don't prove anything.
    fn check_probe<T>(response: Result<Response<T>, Status>) -> CaseResult {
        let status = response.err().ok_or("the probe succeeded")?;
        check!(
            status.code() == Code::InvalidArgument,
            "probe: {}",
            describe(status)
        );
        Ok(())
    }

    async fn client_compressed_unary(&self) -> CaseResult {
        let request = |compressed| {
            Request::new(SimpleRequest {
                expect_compressed: Some(BoolValue { value: compressed }),
                ..large_request()
            })
        };
        Self::check_probe(self.client.unary_call(request(true)).await)?;
        let mut client = TestServiceClient::new(config(&self.uri));
        client.set_send_compressed(CompressionEncoding::GZIP);
        let compressed = client.unary_call(request(true)).await;
        compressed.map_err(|status| format!("compressed: {}", describe(status)))?;
        let plain = self.client.unary_call(request(false)).await;
        plain.map_err(|status| format!("not compressed: {}", describe(status)))?;
        Ok(())
    }

    async fn client_compressed_streaming(&self) -> CaseResult {
        let message = |compressed, size| {
            Ok(StreamingInputCallRequest {
                expect_compressed: Some(BoolValue { value: compressed }),
                ..input_request(size)
            })
        };
        let probe = Request::new_streaming(stream::iter([message(true, 27182)]));
        Self::check_probe(self.client.streaming_input_call(probe).await)?;
        let mut client = TestServiceClient::new(config(&self.uri));
        client.set_send_compressed(CompressionEncoding::GZIP);
        let messages = [message(true, 27182), message(false, 45904)];
        let request = Request::new_streaming(stream::iter(messages));
        let response = client.streaming_input_call(request).await;
        response.map(|_| ()).map_err(describe)
    }

    fn gzip_client(&self) -> TestServiceClient {
        let mut client = TestServiceClient::new(config(&self.uri));
        client.set_accept_compressed([CompressionEncoding::GZIP]);
        client
    }

    // Whether a message was compressed can't be seen here, only the encoding of
    // the response.

    async fn server_compressed_unary(&self) -> CaseResult {
        let client = self.gzip_client();
        for compressed in [true, false] {
            let request = SimpleRequest {
                response_compressed: Some(BoolValue { value: compressed }),
                ..large_request()
            };
            let response = client.unary_call(Request::new(request)).await;
            let response = response.map_err(describe)?;
            let encoding = response.metadata().get("grpc-encoding");
            check!(
                !compressed || encoding == Some("gzip"),
                "grpc-encoding: {encoding:?}"
            );
        }
        Ok(())
    }

    async fn server_compressed_streaming(&self) -> CaseResult {
        let parameters = |compressed, size| ResponseParameters {
            size,
            compressed: Some(BoolValue { value: compressed }),
            ..Default::default()
        };
        let request = StreamingOutputCallRequest {
            response_parameters: vec![parameters(true, 31415), parameters(false, 92653)],
            ..Default::default()
        };
        let client = self.gzip_client();
        let response = client.streaming_output_call(Request::new(request)).await;
        let sizes = output_sizes(response).await.map_err(describe)?;
        check!(sizes == [31415, 92653], "responses of {sizes:?}");
        Ok(())
    }

    async fn rpc_soak(&self) -> CaseResult {
        for i in 0..100 {
            let start = Instant::now();
            self.large_unary().await?;
            let elapsed = start.elapsed();
            check!(elapsed.as_secs() < 5, "call {i} took {elapsed:?}");
        }
        Ok(())
    }

    async fn channel_soak(&self) -> CaseResult {
        for _ in 0..100 {
            Self::new(&self.uri).large_unary().await?;
        }
        Ok(())
    }

    /// The HTTP/2 server closes the connection after the first call.
    async fn goaway(&self) -> CaseResult {
        self.large_unary().await?;
        sleep(Duration::from_secs(1)).await;
        self.large_unary().await
    }

    /// The HTTP/2 server allows one stream at a time.
    async fn max_streams(&self) -> CaseResult {
        self.large_unary().await?;
        let calls = join_all((0..15).map(|_| self.large_unary())).await;
        calls.into_iter().collect()
    }

    /// The HTTP/2 server resets the stream of the call.
    async fn reset(&self) -> CaseResult {
        let response = self.client.unary_call(Request::new(large_request())).await;
        check!(response.is_err(), "the call succeeded");
        Ok(())
    }

    /// The server allows two streams per connection, so the third call needs
    /// another one.
    async fn connection_scaling(&self) -> CaseResult {
        let limit = Duration::from_secs(3);
        let mut calls = Vec::new();
        for i in 1..=3 {
            let parameters = ResponseParameters {
                fill_peer_socket_address: Some(BoolValue { value: true }),
                ..Default::default()
            };
            let request = open_request(StreamingOutputCallRequest {
                response_parameters: vec![parameters],
                ..Default::default()
            });
            let first_response = async {
                let response = self.client.full_duplex_call(request).await?;
                let mut responses = response.into_inner();
                Ok((responses.try_next().await?, responses))
            };
            let (response, responses) = timeout(limit, first_response)
                .await
                .map_err(|_| format!("call {i} waits for the others"))?
                .map_err(describe)?;
            let address = response.ok_or("no response")?.peer_socket_address;
            calls.push((address, responses));
        }
        check!(
            calls[0].0 == calls[1].0 && calls[1].0 != calls[2].0,
            "not two connections"
        );
        Ok(())
    }

    async fn concurrent_large_unary(&self) -> CaseResult {
        let calls = join_all((0..1000).map(|_| self.large_unary())).await;
        let errors: Vec<_> = calls.into_iter().filter_map(Result::err).collect();
        check!(
            errors.is_empty(),
            "{} calls failed: {}",
            errors.len(),
            errors[0]
        );
        Ok(())
    }

    /// h2 closes a connection with too many small frames that aren't read yet.
    async fn many_small_requests(&self) -> CaseResult {
        for _ in 0..5 {
            let requests = stream::iter((0..20_000).map(|_| Ok(input_request(1))));
            let request = Request::new_streaming(requests);
            let response = self.client.streaming_input_call(request).await;
            let size = response
                .map_err(describe)?
                .into_inner()
                .aggregated_payload_size;
            check!(size == 20_000, "the server got {size} messages");
            self.large_unary().await?;
        }
        Ok(())
    }

    async fn many_small_responses(&self) -> CaseResult {
        for _ in 0..5 {
            let request = Request::new(output_request(&[1; 20_000], 0));
            let response = self.client.streaming_output_call(request).await;
            let sizes = output_sizes(response).await.map_err(describe)?;
            check!(sizes.len() == 20_000, "{} responses", sizes.len());
            self.large_unary().await?;
        }
        Ok(())
    }

    /// Both sides give up at the same time, and the client must report the
    /// deadline whoever is first.
    #[cfg(feature = "timeout")]
    async fn many_deadlines(&self) -> CaseResult {
        for i in 0..300 {
            let mut request = Request::new_streaming(stream::pending());
            request.set_timeout(Duration::from_millis(5));
            let response = self.client.full_duplex_call(request).await;
            let status = output_sizes(response).await.err();
            let status = status.ok_or(format!("call {i} succeeded"))?;
            check!(
                status.code() == Code::DeadlineExceeded,
                "call {i}: {}",
                describe(status)
            );
        }
        self.large_unary().await
    }

    #[cfg(not(feature = "timeout"))]
    async fn many_deadlines(&self) -> CaseResult {
        Err("this version has no timeouts".to_string())
    }

    /// The server answers once the client has sent all its messages.
    async fn half_duplex(&self) -> CaseResult {
        let (requests, receiver) = tokio::sync::mpsc::unbounded_channel();
        for size in [31415, 9, 2653, 58979] {
            let request = output_request(&[size], 27182);
            requests.send(Ok(request)).map_err(|_| "no receiver")?;
        }
        let request = Request::new_streaming(UnboundedReceiverStream::new(receiver));
        let mut first_response = Box::pin(async {
            let response = self.client.half_duplex_call(request).await?;
            let mut responses = response.into_inner();
            Ok((responses.try_next().await?, responses))
        });
        let early = timeout(Duration::from_millis(300), &mut first_response).await;
        check!(early.is_err(), "an answer before the request ended");
        drop(requests);
        let (first, responses) = first_response.await.map_err(describe)?;
        let rest = output_sizes(Ok(Response::new(responses))).await;
        let sizes = (first.as_ref().map(output_size), rest.map_err(describe)?);
        check!(
            sizes == (Some(31415), vec![9, 2653, 58979]),
            "responses of {sizes:?}"
        );
        Ok(())
    }

    /// A call fails with the error that its request stream ends with.
    async fn error_in_request(&self) -> CaseResult {
        let requests = [
            Ok(input_request(27182)),
            Ok(input_request(8)),
            Err(aborted()),
        ];
        let request = Request::new_streaming(stream::iter(requests));
        let response = self.client.streaming_input_call(request).await;
        check_aborted("client streaming", response.err())?;

        let (requests, receiver) = tokio::sync::mpsc::unbounded_channel();
        let send = |request| requests.send(request).map_err(|_| "the request ended");
        send(Ok(output_request(&[31415], 27182)))?;
        let request = Request::new_streaming(UnboundedReceiverStream::new(receiver));
        let response = self.client.full_duplex_call(request).await;
        let mut responses = response.map_err(describe)?.into_inner();
        let response = responses.try_next().await.map_err(describe)?;
        check!(response.is_some(), "no response");
        send(Err(aborted()))?;
        check_aborted("bidirectional", responses.try_next().await.err())?;
        self.large_unary().await
    }

    /// The server fails a call after it has sent messages.
    async fn error_in_response(&self) -> CaseResult {
        let (requests, receiver) = tokio::sync::mpsc::unbounded_channel();
        let send = |request| requests.send(Ok(request)).map_err(|_| "the request ended");
        send(output_request(&[31415, 9], 27182))?;
        let request = Request::new_streaming(UnboundedReceiverStream::new(receiver));
        let response = self.client.full_duplex_call(request).await;
        let mut responses = response.map_err(describe)?.into_inner();
        for expected in [31415, 9] {
            let response = responses.try_next().await.map_err(describe)?;
            let size = response.as_ref().map(output_size);
            check!(size == Some(expected), "response of {size:?} bytes");
        }
        send(StreamingOutputCallRequest {
            response_status: Some(EchoStatus {
                code: 10,
                message: ABORTED.to_string(),
            }),
            ..Default::default()
        })?;
        check_aborted("the call", responses.try_next().await.err())?;
        self.large_unary().await
    }

    /// Asks the server how the call with this process's ID is going.
    async fn outcome(&self) -> Result<String, String> {
        let mut request = Request::new(Empty {});
        request.metadata_mut().insert(CALL_OUTCOME, call_id());
        let response = self.client.empty_call(request).await.map_err(describe)?;
        let outcome = response.metadata().get(CALL_OUTCOME);
        Ok(outcome.ok_or("this server records no calls")?.to_string())
    }

    /// Waits until the outcome isn't `current` anymore, and checks what it is.
    async fn wait_for_outcome(&self, current: &str, expected: &str) -> CaseResult {
        let start = Instant::now();
        loop {
            let outcome = self.outcome().await?;
            if outcome != current || start.elapsed() > Duration::from_secs(5) {
                check!(outcome == expected, "the call is {outcome} for the server");
                return Ok(());
            }
            sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_until_running(&self) -> CaseResult {
        self.wait_for_outcome("unknown", "running").await
    }

    async fn wait_until_aborted(&self) -> CaseResult {
        self.wait_for_outcome("running", "aborted").await
    }

    /// The server must not take the messages before the error for all of them.
    async fn server_sees_request_error(&self) -> CaseResult {
        let (requests, receiver) = tokio::sync::mpsc::unbounded_channel();
        let send = |request| requests.send(request).map_err(|_| "the request ended");
        send(Ok(input_request(27182)))?;
        let request = with_id(Request::new_streaming(UnboundedReceiverStream::new(
            receiver,
        )));
        let fail = async {
            self.wait_until_running().await?;
            Ok::<_, String>(send(Err(aborted()))?)
        };
        let (response, failed) = tokio::join!(self.client.streaming_input_call(request), fail);
        failed?;
        check_aborted("the call", response.err())?;
        self.wait_until_aborted().await
    }

    async fn server_sees_cancel_after_begin(&self) -> CaseResult {
        let request = with_id(Request::new_streaming(stream::pending()));
        let mut call = Box::pin(self.client.streaming_input_call(request));
        tokio::select! {
            _ = &mut call => return Err("the call ended".to_string()),
            running = self.wait_until_running() => running?,
        }
        drop(call);
        self.wait_until_aborted().await
    }

    async fn server_sees_cancel_after_first_response(&self) -> CaseResult {
        let request = with_id(open_request(output_request(&[31415], 27182)));
        let response = self.client.full_duplex_call(request).await;
        self.cancel_responses(response).await
    }

    /// Unlike in the case before, the request has ended.
    async fn server_sees_cancel_of_responses(&self) -> CaseResult {
        let parameters = ResponseParameters {
            size: 9,
            interval_us: 10_000,
            ..Default::default()
        };
        let request = with_id(Request::new(StreamingOutputCallRequest {
            response_parameters: vec![parameters; 6000],
            ..Default::default()
        }));
        let response = self.client.streaming_output_call(request).await;
        self.cancel_responses(response).await
    }

    /// Drops a response after its first message.
    async fn cancel_responses(&self, response: Result<Response<Outputs>, Status>) -> CaseResult {
        let mut responses = response.map_err(describe)?.into_inner();
        let response = responses.try_next().await.map_err(describe)?;
        check!(response.is_some(), "no response");
        self.wait_until_running().await?;
        drop(responses);
        self.wait_until_aborted().await
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut exit_code = ExitCode::SUCCESS;
    for case in &args[1..] {
        let cases = Cases::new(&args[0]);
        let result = timeout(CASE_TIMEOUT, cases.run(case)).await;
        match result.unwrap_or_else(|_| Err("timed out".to_string())) {
            Ok(()) => println!("PASS {case}"),
            Err(error) => {
                println!("FAIL {case}: {error}");
                exit_code = ExitCode::FAILURE;
            }
        }
    }
    exit_code
}
