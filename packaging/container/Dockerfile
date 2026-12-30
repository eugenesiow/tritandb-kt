# The tritan-server image: the static musl binary from the GitHub Release on an empty base.
# Built by .github/workflows/after-release.yml for linux/amd64 and linux/arm64, from
# bin/<arch>/tritan-server (the release archives, unpacked). No QEMU is needed: the only RUN
# step runs on the build machine's platform.
FROM --platform=$BUILDPLATFORM busybox:1.37 AS fs
RUN mkdir -p /data

FROM scratch
ARG TARGETARCH
LABEL org.opencontainers.image.title="tritandb" \
      org.opencontainers.image.description="TritanDB time-series database server" \
      org.opencontainers.image.source="https://github.com/eugenesiow/tritandb-kt" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --chmod=0755 bin/${TARGETARCH}/tritan-server /usr/bin/tritan-server
COPY --from=fs --chown=65532:65532 /data /data
USER 65532:65532
VOLUME ["/data"]
EXPOSE 8086
ENTRYPOINT ["/usr/bin/tritan-server", "--dir", "/data", "--listen", "0.0.0.0:8086"]
