.PHONY: test race proto up down k8s logs
test:   ## all tests (unit + in-process end-to-end)
	go test ./...
race:
	go test -race -count=1 ./...
proto:  ## regenerate gRPC code after editing proto/
	protoc -I proto --go_out=. --go_opt=module=github.com/razi-king/go-microservices \
	       --go-grpc_out=. --go-grpc_opt=module=github.com/razi-king/go-microservices proto/inventory/v1/inventory.proto
up:     ## Kafka + Jaeger + 3 services
	docker compose up --build
down:
	docker compose down
k8s:    ## deploy to the current kubectl context
	kubectl apply -k deploy/k8s
