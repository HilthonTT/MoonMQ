# syntax=docker/dockerfile:1

FROM debian:trixie-slim AS rocks
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      build-essential ca-certificates git libssl-dev liblua5.4-dev lua5.4 \
      luarocks unzip wget zlib1g-dev \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY moonmq-scm-1.rockspec ./
COPY scripts/install-rocks.sh ./scripts/
RUN ./scripts/install-rocks.sh --tree /opt/rocks

FROM debian:trixie-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates libssl3t64 lua5.4 zlib1g \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --user-group --home-dir /var/lib/moonmq --shell /usr/sbin/nologin moonmq \
 && install -d -o moonmq -g moonmq -m 0750 /var/lib/moonmq

COPY --from=rocks /opt/rocks/lib/lua/5.4 /usr/local/lib/lua/5.4
COPY --from=rocks /opt/rocks/share/lua/5.4 /usr/local/share/lua/5.4

WORKDIR /opt/moonmq
COPY main.lua appsettings.json LICENSE ./
COPY bin ./bin
COPY src ./src
COPY docker/entrypoint.sh /usr/local/bin/moonmq

ARG GIT_COMMIT=unknown
ARG BUILD_TIME=unknown
ENV MOONMQ_ENVIRONMENT=Production \
    MOONMQ_GIT_COMMIT=$GIT_COMMIT \
    MOONMQ_BUILD_TIME=$BUILD_TIME \
    MOONMQ__Server__Host=0.0.0.0 \
    MOONMQ__Server__DataDir=/var/lib/moonmq

USER moonmq
VOLUME /var/lib/moonmq
EXPOSE 9092 9090 9095 8080
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=3 CMD ["moonmq", "healthcheck"]
ENTRYPOINT ["moonmq"]
CMD ["broker"]
