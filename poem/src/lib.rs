//! The `grpc.testing` services of the gRPC interop tests.

#[allow(clippy::all)]
pub mod pb {
    poem_grpc::include_proto!("grpc.testing");
}

/// Metadata that the server sends back in the headers.
pub const ECHO_INITIAL: &str = "x-grpc-test-echo-initial";
/// Metadata that the server sends back in the trailers.
pub const ECHO_TRAILING: &str = "x-grpc-test-echo-trailing";

pub fn payload(size: usize) -> Option<pb::Payload> {
    Some(pb::Payload {
        r#type: 0,
        body: vec![0; size],
    })
}
