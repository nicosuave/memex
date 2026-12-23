# A Memex depot for any container host. See docs/sync.md.
#
#   docker build --build-arg MEMEX_VERSION=0.42.0 -t memex-depot deploy/container
#
# To use a binary built elsewhere, put it in a directory and add `--build-context release=<dir>`.

# Releases are built on Ubuntu 24.04, whose glibc is newer than that of older Debian versions.
FROM debian:trixie-slim AS release
ARG MEMEX_VERSION
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl
RUN arch=$(echo "$TARGETARCH" | sed s/amd64/x86_64/) \
    && curl -fsSL -o /release.tar.gz "https://github.com/nicosuave/memex/releases/download/v${MEMEX_VERSION}/memex-${MEMEX_VERSION}-linux-${arch}.tar.gz" \
    && tar -xzf /release.tar.gz -C / memex

FROM debian:trixie-slim
LABEL org.opencontainers.image.source=https://github.com/nicosuave/memex
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3t64 libstdc++6 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=release /memex /usr/local/bin/memex
RUN memex --version
ENV MEMEX_NO_UPDATE_CHECK=1
EXPOSE 4711
# Many hosts say in PORT where they expect an answer.
CMD ["sh", "-c", "exec memex sync serve --data \"${MEMEX_DEPOT_DATA:-/data}\" --listen \"0.0.0.0:${PORT:-4711}\""]
