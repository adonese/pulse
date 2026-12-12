FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -mod=vendor -buildvcs=false -trimpath -ldflags="-s -w" -o /pulse ./cmd/pulse \
    && mkdir -p /empty-data

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /pulse /pulse
COPY --from=build --chown=65532:65532 /empty-data /data
USER 65532:65532
ENV PULSE_ADDR=:8080 PULSE_DATA=/data/pulse.db
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 CMD ["/pulse", "healthcheck"]
ENTRYPOINT ["/pulse"]
