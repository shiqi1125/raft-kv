.PHONY: build test test-long race cluster clean

build:
	go build -o bin/kvserver ./cmd/kvserver
	go build -o bin/kvctl ./cmd/kvctl

test:
	go test -short ./raft/ ./kvraft/ ./shardctrler/ ./shardkv/

test-long:
	go test -count=1 -timeout 20m ./raft/ ./kvraft/ ./shardctrler/ ./shardkv/

race:
	go test -short -race ./raft/ ./kvraft/ ./shardkv/

# Three local replicas in the background; logs go to data/<id>.log
cluster: build
	mkdir -p data
	for i in 0 1 2; do \
		./bin/kvserver -id $$i -peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 \
			-data data/$$i > data/$$i.log 2>&1 & \
	done

clean:
	rm -rf bin data
