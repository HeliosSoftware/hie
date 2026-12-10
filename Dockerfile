# Linux image: the engine plus the Python runtime its transforms run on.
# Base images are pinned by digest (the multi-arch index); Dependabot bumps them.
FROM rust:1.100-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc AS build
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
# The workspace names the verification crate: its manifest and an empty
# main let Cargo read the workspace, so a change under verify/ leaves the
# engine's build cached. Only the engine is built.
COPY verify/Cargo.toml verify/
RUN mkdir -p verify/src && echo 'fn main() {}' > verify/src/main.rs
COPY src/ src/
# The launcher pin is compiled in.
COPY hie_runtime/limits.pin hie_runtime/
RUN cargo build --release --locked --bin hie

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime
# The upgrade takes the security fixes the base image does not carry yet.
RUN apt-get update \
    && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN groupadd --gid 10001 hie \
    && useradd --uid 10001 --gid hie --no-create-home --home-dir /hie --shell /usr/sbin/nologin hie
WORKDIR /hie
COPY --from=build /src/target/release/hie /usr/local/bin/hie
COPY hie_runtime/ /hie/hie_runtime/
COPY transforms/ /hie/transforms/
COPY sources/ /hie/sources/
COPY hie.yaml /hie/hie.yaml
# Listen on every interface so a published port (-p 8090:8090) reaches the API.
RUN sed -i 's/^listen: .*/listen: 0.0.0.0:8090/' /hie/hie.yaml \
    && grep -qx 'listen: 0.0.0.0:8090' /hie/hie.yaml
# The engine writes only to these (and /tmp); /hie itself is not writable, so a
# source's spool goes under spool/ (the MLLP example's spool/adt does). They are
# group-writable so that `--user <host uid>:10001` can write to the ones that
# are not mounted.
RUN mkdir -p data inbox sources transforms spool \
    && chown -R hie:hie data inbox sources transforms spool \
    && chmod -R g+w data inbox sources transforms spool
ENV HIE_CONFIG=/hie/hie.yaml \
    HIE_RUNTIME_DIR=/hie/hie_runtime \
    HIE_LOG=info
EXPOSE 8090
USER 10001:10001
# Assumes the port of the baked hie.yaml.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
    CMD ["python3", "-I", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8090/health', timeout=3)"]
ENTRYPOINT ["hie"]
