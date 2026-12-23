module github.com/DeleteElf/zero-net

go 1.26.0

require (
	github.com/gorilla/websocket v1.5.3
	github.com/klauspost/reedsolomon v1.15.0
	github.com/pion/transport/v4 v4.1.3
	github.com/pkg/errors v0.9.1
	golang.org/x/exp v0.0.0-20261221221335-b60be12c2001
)

replace github.com/pion/ice/v4 => github.com/pion/ice/v4 v4.4.1
replace github.com/pion/stun/v3 => github.com/pion/stun/v3 v3.1.6
require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/cpuid/v2 v2.4.2 // indirect
	github.com/pion/dtls/v3 v3.1.16 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/mdns/v2 v2.2.2 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/wlynxg/anet v0.0.5 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/time v0.16.0 // indirect
)
