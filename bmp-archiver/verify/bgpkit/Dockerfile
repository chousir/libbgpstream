# Authoritative BGPKit verifier image (Rust).
# default-features are off in Cargo.toml so no openssl/network stack is pulled in.
FROM rust:1-slim AS build
WORKDIR /src
COPY Cargo.toml .
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
COPY --from=build /src/target/release/bgpkit-verify /usr/local/bin/bgpkit-verify
ENTRYPOINT ["bgpkit-verify"]
CMD ["/data"]
