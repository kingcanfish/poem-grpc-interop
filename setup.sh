#!/usr/bin/env bash
# Downloads and builds everything run.py needs into build/.
#
# Needs cargo, protoc, go, java, mvn, python3, openssl and curl.
set -euo pipefail
cd "$(dirname "$0")"

GRPC=c560bbe5a9dfd2fcc83d5666cebfd86b1dd9bdab       # grpc/grpc
GRPC_PROTO=a0515b76877ff1298b0f430198043705a216541d # grpc/grpc-proto

download() { curl -sSfL --retry 3 "https://raw.githubusercontent.com/$1" -o "$2"; }

protos() {
    mkdir -p build/proto/grpc/testing
    for file in empty messages test; do
        download "grpc/grpc-proto/$GRPC_PROTO/grpc/testing/$file.proto" \
            "build/proto/grpc/testing/$file.proto"
    done
    # The server must not have this method, which generated code would add.
    sed -i.orig '/rpc UnimplementedCall(/d' build/proto/grpc/testing/test.proto
}

certificates() {
    mkdir -p build/certs
    (
        cd build/certs
        openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=interop CA" \
            -keyout ca.key -out ca.pem
        openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
            -keyout server.key -out server.csr
        printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\n' >extensions
        openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 30 \
            -extfile extensions -out server.pem
    )
}

go_programs() {
    mkdir -p build/go
    (
        cd go
        for program in client server http2; do
            go build -o "../build/go/$program" "google.golang.org/grpc/interop/$program"
        done
        go build -o ../build/go/ ./small ./streams ./recorder
    )
}

java_programs() {
    rm -rf build/java
    mvn -q -B -f java/pom.xml dependency:copy-dependencies -DoutputDirectory="$PWD/build/java"
}

# The server of grpc/grpc's HTTP/2 interop tests, made to work with Python 3.
http2_server() {
    rm -rf build/http2_server
    mkdir -p build/http2_server
    for file in http2_base_server http2_test_server test_data_frame_padding test_goaway \
        test_max_streams test_ping test_rst_after_data test_rst_after_header \
        test_rst_during_data; do
        download "grpc/grpc/$GRPC/test/http2_test/$file.py" "build/http2_server/$file.py"
    done
    patch -s -d build/http2_server -p1 <http2_server/python3.patch
    python3 -m venv build/venv
    build/venv/bin/pip install -q -r http2_server/requirements.txt
    build/venv/bin/python -m grpc_tools.protoc -I build/proto/grpc/testing \
        --python_out=build/http2_server messages.proto
}

poem_programs() {
    cargo build --locked --release --manifest-path poem/Cargo.toml
}

protos
pids=()
for step in certificates go_programs java_programs http2_server poem_programs; do
    "$step" >"build/$step.log" 2>&1 &
    pids+=("$!:$step")
done
failed=0
for pid in "${pids[@]}"; do
    if wait "${pid%%:*}"; then
        echo "done: ${pid#*:}"
    else
        failed=1
        echo "FAILED: ${pid#*:}"
        tail -n 40 "build/${pid#*:}.log"
    fi
done
exit "$failed"
