# Both base images are pinned by digest, so a rebuild cannot silently pick up
# a different image under the same tag. Dependabot (docker ecosystem) bumps
# the tag and digest together. Keep the builder's Go version in step with the
# go directive in go.mod.
FROM golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# A static binary, so the runtime image needs no libc.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o continuum ./cmd/continuum

# Distroless static: just the binary, CA certificates and a passwd entry for
# the unprivileged "nonroot" user (uid 65532). No shell or package manager for
# an attacker to use, and nothing in it to patch beyond the base itself.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
WORKDIR /app
COPY --from=builder /app/continuum .
# 8080 serves HTTP (or HTTPS with TLS_CERT_FILE); 8081 is gossip, over UDP.
EXPOSE 8080 8081/udp
USER nonroot:nonroot
ENTRYPOINT ["/app/continuum"]
