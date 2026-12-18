FROM golang:1.26.3-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/swarmattice-telemetry .

FROM alpine:3.23
RUN addgroup -S swarmattice && adduser -S -G swarmattice swarmattice
COPY --from=builder /out/swarmattice-telemetry /usr/local/bin/swarmattice-telemetry
USER swarmattice
EXPOSE 9091 9090
ENTRYPOINT ["swarmattice-telemetry"]
