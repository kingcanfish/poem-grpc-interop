//! The server of the gRPC interop tests:
//! `server <port> [gzip] [tls=<directory>] [window=<bytes>] [delay=<ms>]`
//!
//! See <https://github.com/grpc/grpc/blob/master/doc/interop-test-descriptions.md#server>

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::TryStreamExt;
use poem::{
    Server,
    listener::{Listener, RustlsCertificate, RustlsConfig, TcpListener},
};
use poem_grpc::{
    Code, CompressionEncoding, Metadata, Request, Response, RouteGrpc, Status, Streaming,
};
use poem_grpc_interop::{CALL_ID, CALL_OUTCOME, ECHO_INITIAL, ECHO_TRAILING, payload, pb::*};

struct Interop {
    /// How long a streaming request is left unread.
    delay: Duration,
    outcomes: Outcomes,
}

/// How the calls with a [`CALL_ID`] ended.
type Outcomes = Arc<Mutex<HashMap<String, &'static str>>>;

/// Records the outcome of a call: `aborted` if this is dropped before
/// `complete` is called, because the handler failed or was dropped itself.
struct Call {
    id: Option<String>,
    outcomes: Outcomes,
}

impl Call {
    fn start(outcomes: &Outcomes, metadata: &Metadata) -> Self {
        let call = Self {
            id: metadata.get(CALL_ID).map(ToString::to_string),
            outcomes: outcomes.clone(),
        };
        call.record("running");
        call
    }

    fn record(&self, outcome: &'static str) {
        if let Some(id) = &self.id {
            self.outcomes.lock().unwrap().insert(id.clone(), outcome);
        }
    }

    fn complete(mut self) {
        self.record("completed");
        self.id = None;
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        self.record("aborted");
    }
}

/// Fails the call if the client asks for it.
fn check_status(status: &Option<EchoStatus>) -> Result<(), Status> {
    match status {
        Some(status) if status.code != 0 => {
            Err(Status::new(Code::from(status.code as u16)).with_message(&status.message))
        }
        _ => Ok(()),
    }
}

/// Fails the call if a message that should be compressed isn't.
///
/// A handler can't see the Compressed-Flag of a message, only the
/// `grpc-encoding` of the request.
fn check_compressed(metadata: &Metadata, expected: &Option<BoolValue>) -> Result<(), Status> {
    let compressed = metadata
        .get("grpc-encoding")
        .is_some_and(|encoding| encoding != "identity");
    if expected.as_ref().is_some_and(|expected| expected.value) && !compressed {
        return Err(Status::new(Code::InvalidArgument).with_message("expected compression"));
    }
    Ok(())
}

/// Sends back the metadata of the `custom_metadata` case.
fn echo_metadata<T>(metadata: &Metadata, mut response: Response<T>) -> Response<T> {
    if let Some(value) = metadata.get(ECHO_INITIAL) {
        response.metadata_mut().insert(ECHO_INITIAL, value);
    }
    if let Some(value) = metadata.get_bin(ECHO_TRAILING) {
        #[cfg(feature = "trailers")]
        {
            let trailers = poem_grpc::Trailers::new();
            trailers.insert_bin(ECHO_TRAILING, value);
            response = response.with_trailers(trailers);
        }
        #[cfg(not(feature = "trailers"))]
        let _ = value;
    }
    response
}

async fn output(params: ResponseParameters) -> StreamingOutputCallResponse {
    if params.interval_us > 0 {
        tokio::time::sleep(Duration::from_micros(params.interval_us as u64)).await;
    }
    StreamingOutputCallResponse {
        payload: payload(params.size as usize),
        ..Default::default()
    }
}

impl TestService for Interop {
    async fn empty_call(&self, request: Request<Empty>) -> Result<Response<Empty>, Status> {
        let mut response = Response::new(Empty {});
        if let Some(id) = request.metadata().get(CALL_OUTCOME) {
            let outcome = self.outcomes.lock().unwrap().get(id).copied();
            let outcome = outcome.unwrap_or("unknown");
            response.metadata_mut().insert(CALL_OUTCOME, outcome);
        }
        Ok(response)
    }

    async fn unary_call(
        &self,
        request: Request<SimpleRequest>,
    ) -> Result<Response<SimpleResponse>, Status> {
        let metadata = request.metadata().clone();
        let request = request.into_inner();
        check_compressed(&metadata, &request.expect_compressed)?;
        check_status(&request.response_status)?;
        let response = SimpleResponse {
            payload: payload(request.response_size as usize),
            ..Default::default()
        };
        Ok(echo_metadata(&metadata, Response::new(response)))
    }

    async fn cacheable_unary_call(
        &self,
        request: Request<SimpleRequest>,
    ) -> Result<Response<SimpleResponse>, Status> {
        self.unary_call(request).await
    }

    async fn streaming_output_call(
        &self,
        request: Request<StreamingOutputCallRequest>,
    ) -> Result<Response<Streaming<StreamingOutputCallResponse>>, Status> {
        let metadata = request.metadata().clone();
        let call = Call::start(&self.outcomes, &metadata);
        let request = request.into_inner();
        let stream = async_stream::try_stream! {
            for params in request.response_parameters {
                yield output(params).await;
            }
            call.complete();
        };
        Ok(echo_metadata(&metadata, Response::new_streaming(stream)))
    }

    async fn streaming_input_call(
        &self,
        request: Request<Streaming<StreamingInputCallRequest>>,
    ) -> Result<Response<StreamingInputCallResponse>, Status> {
        let metadata = request.metadata().clone();
        let call = Call::start(&self.outcomes, &metadata);
        tokio::time::sleep(self.delay).await;
        let mut requests = request.into_inner();
        let mut size = 0;
        while let Some(request) = requests.try_next().await? {
            check_compressed(&metadata, &request.expect_compressed)?;
            size += request.payload.map_or(0, |payload| payload.body.len());
        }
        call.complete();
        Ok(Response::new(StreamingInputCallResponse {
            aggregated_payload_size: size as i32,
        }))
    }

    async fn full_duplex_call(
        &self,
        request: Request<Streaming<StreamingOutputCallRequest>>,
    ) -> Result<Response<Streaming<StreamingOutputCallResponse>>, Status> {
        let metadata = request.metadata().clone();
        let call = Call::start(&self.outcomes, &metadata);
        let mut requests = request.into_inner();
        let stream = async_stream::try_stream! {
            while let Some(request) = requests.try_next().await? {
                check_status(&request.response_status)?;
                for params in request.response_parameters {
                    yield output(params).await;
                }
            }
            call.complete();
        };
        Ok(echo_metadata(&metadata, Response::new_streaming(stream)))
    }

    /// Only answers once it has all requests.
    async fn half_duplex_call(
        &self,
        request: Request<Streaming<StreamingOutputCallRequest>>,
    ) -> Result<Response<Streaming<StreamingOutputCallResponse>>, Status> {
        let requests = request.into_inner();
        Ok(Response::new_streaming(async_stream::try_stream! {
            let requests: Vec<_> = requests.try_collect().await?;
            for params in requests.into_iter().flat_map(|request| request.response_parameters) {
                yield output(params).await;
            }
        }))
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let option = |name: &str| args.iter().find_map(|arg| arg.strip_prefix(name));

    let delay = option("delay=").map_or(0, |ms| ms.parse().unwrap());
    let mut service = TestServiceServer::new(Interop {
        delay: Duration::from_millis(delay),
        outcomes: Outcomes::default(),
    })
    .accept_compressed([CompressionEncoding::GZIP, CompressionEncoding::DEFLATE]);
    if args.iter().any(|arg| arg == "gzip") {
        service = service.send_compressed(CompressionEncoding::GZIP);
    }
    let app = RouteGrpc::new().add_service(service);

    let listener = TcpListener::bind(format!("127.0.0.1:{}", args[0]));
    if let Some(directory) = option("tls=") {
        let certificate = RustlsCertificate::new()
            .cert(std::fs::read(format!("{directory}/server.pem"))?)
            .key(std::fs::read(format!("{directory}/server.key"))?);
        let config = RustlsConfig::new().fallback(certificate);
        return Server::new(listener.rustls(config)).run(app).await;
    }

    let mut server = Server::new(listener);
    if let Some(window) = option("window=") {
        let window: u32 = window.parse().unwrap();
        server = server.http2_builder_customize(move |builder| {
            builder.initial_connection_window_size(window);
        });
    }
    server.run(app).await
}
