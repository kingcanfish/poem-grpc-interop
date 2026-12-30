//! The `grpc.testing` services of the gRPC interop tests.

#[allow(clippy::all)]
pub mod pb {
    poem_grpc::include_proto!("grpc.testing");
}

/// Metadata that the server sends back in the headers.
pub const ECHO_INITIAL: &str = "x-grpc-test-echo-initial";
/// Metadata that the server sends back in the trailers.
pub const ECHO_TRAILING: &str = "x-grpc-test-echo-trailing";

/// Metadata with an ID for a call, under which the server records how it ends.
pub const CALL_ID: &str = "x-interop-call-id";
/// Metadata of an `EmptyCall` that asks for the outcome of the call with this
/// ID, and of the response: `running`, `completed` or `aborted`.
pub const CALL_OUTCOME: &str = "x-interop-call-outcome";

pub fn payload(size: usize) -> Option<pb::Payload> {
    Some(pb::Payload {
        r#type: 0,
        body: vec![0; size],
    })
}
