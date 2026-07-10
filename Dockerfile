FROM golang:1.26.3 AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /transcode-worker ./cmd

# Use the same static-FFmpeg/distroless pattern as the probe service. The worker
# needs the full ffmpeg binary (rather than probe's ffprobe-only runtime) for
# H.264/H.265 encoding and HLS packaging.
FROM mwader/static-ffmpeg:7.1 AS ffmpeg

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=ffmpeg /ffmpeg /usr/local/bin/ffmpeg
COPY --from=build /transcode-worker /app/transcode-worker
COPY --from=build /src/config.yaml /app/config.yaml

ENV PORT=8080
ENV PATH="/usr/local/bin"
EXPOSE 8080

ENTRYPOINT ["/app/transcode-worker"]
