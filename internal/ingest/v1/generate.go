package ingestv1

//go:generate protoc -I ../../.. --go_out=../../.. --go_opt=module=cargowatch --go-grpc_out=../../.. --go-grpc_opt=module=cargowatch ../../../agent/proto/ingest.proto
