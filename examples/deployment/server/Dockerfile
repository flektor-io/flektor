# The base image has no default: pass one pinned by digest. It needs glibc 2.36 or newer, libgcc,
# and, for the server profile, CA certificates.
ARG BASE_IMAGE
FROM ${BASE_IMAGE} AS verify
WORKDIR /stage
COPY .build/ ./
RUN sha256sum --check --strict SHA256SUMS

FROM ${BASE_IMAGE}
ENV FLEKTORCTL_LOCAL_HOST_BIN=/usr/local/bin/flektorctl
COPY --from=verify --chown=0:0 --chmod=0555 /stage/flektor-server /stage/flektorctl /usr/local/bin/
COPY --from=verify --chown=0:0 --chmod=0444 /stage/LICENSE /stage/THIRD-PARTY-NOTICES.txt /stage/SHA256SUMS \
     /usr/share/doc/flektor/
USER 65532:65532
WORKDIR /
STOPSIGNAL SIGTERM
# The server is process 1 and receives the stop signal. Its listeners stay on loopback.
ENTRYPOINT ["/usr/local/bin/flektor-server"]
