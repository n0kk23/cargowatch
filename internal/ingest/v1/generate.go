package ingestv1

// Keep the CargoAgent copy at proto/ingest.proto in sync when changing the schema.
//go:generate protoc -I ../../.. --go_out=../../.. --go_opt=module=cargowatch --go-grpc_out=../../.. --go-grpc_opt=module=cargowatch ../../../internal/ingest/v1/ingest.proto
