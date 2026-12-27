// A separate module so the Prometheus parser it tests against stays out of
// the node's go.mod. Run with `make conformance` or
// `go -C internal/metrics/conformance test ./...`.
module github.com/colingraydon/continuum/internal/metrics/conformance

go 1.26.12

require (
	github.com/colingraydon/continuum v0.0.0
	github.com/prometheus/client_model v0.6.3
	github.com/prometheus/common v0.72.0
)

require (
	github.com/emirpasic/gods v1.18.1 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/twmb/murmur3 v1.2.2 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/colingraydon/continuum => ../../..
