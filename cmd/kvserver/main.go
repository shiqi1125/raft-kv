// kvserver runs one replica of the Raft-backed key/value service.
//
//	kvserver -id 0 -peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 -data ./data/0
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/kvraft"
	"github.com/shiqi1125/raft-kv/raft"
	"github.com/shiqi1125/raft-kv/transport"
)

func main() {
	id := flag.Int("id", 0, "index of this server in -peers")
	peersFlag := flag.String("peers", "", "comma-separated host:port of every replica")
	dataDir := flag.String("data", "./data", "directory for Raft state and snapshots")
	maxState := flag.Int("maxraftstate", 1<<20, "snapshot once Raft state exceeds this many bytes, -1 to disable")
	flag.Parse()

	peers := strings.Split(*peersFlag, ",")
	if *peersFlag == "" || *id < 0 || *id >= len(peers) {
		log.Fatal("need -peers and a valid -id")
	}

	ends := make([]rpc.ClientEnd, len(peers))
	for i, addr := range peers {
		ends[i] = transport.Dial(addr)
	}
	persister, err := raft.NewFilePersister(*dataDir)
	if err != nil {
		log.Fatal(err)
	}

	kv := kvraft.StartKVServer(ends, *id, persister, *maxState)
	srv := rpc.NewServer()
	kv.Register(srv)
	gs, err := transport.Serve(peers[*id], srv)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("replica %d listening on %s", *id, peers[*id])

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	gs.GracefulStop()
	kv.Kill()
}
