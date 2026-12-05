// kvctl talks to a running cluster.
//
//	kvctl -servers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 put greeting hello
//	kvctl -servers ... append greeting ", world"
//	kvctl -servers ... get greeting
package main

import (
	"flag"
	"fmt"
	"log"
	"strings"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/kvraft"
	"github.com/shiqi1125/raft-kv/transport"
)

func main() {
	servers := flag.String("servers", "127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002", "replica addresses")
	flag.Parse()
	args := flag.Args()
	if len(args) < 2 {
		log.Fatal("usage: kvctl [-servers addrs] get KEY | put KEY VALUE | append KEY VALUE")
	}

	addrs := strings.Split(*servers, ",")
	ends := make([]rpc.ClientEnd, len(addrs))
	for i, a := range addrs {
		ends[i] = transport.Dial(a)
	}
	ck := kvraft.MakeClerk(ends)

	switch args[0] {
	case "get":
		fmt.Println(ck.Get(args[1]))
	case "put", "append":
		if len(args) < 3 {
			log.Fatalf("%s needs KEY and VALUE", args[0])
		}
		if args[0] == "put" {
			ck.Put(args[1], args[2])
		} else {
			ck.Append(args[1], args[2])
		}
		fmt.Println("ok")
	default:
		log.Fatalf("unknown command %q", args[0])
	}
}
