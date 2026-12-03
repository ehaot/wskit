module github.com/ehaot/wskit/tests

go 1.26.5

require (
	github.com/ehaot/wskit v0.0.0
	github.com/ehaot/wskit/redisx v0.0.0-00010101000000-000000000000
	github.com/gorilla/websocket v1.5.3
	github.com/olahol/melody v1.4.0
	github.com/redis/go-redis/v9 v9.22.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sys v0.30.0 // indirect
)

replace github.com/ehaot/wskit => ../

replace github.com/ehaot/wskit/redisx => ../redisx
