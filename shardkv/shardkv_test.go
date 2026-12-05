package shardkv

import (
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/internal/simnet"
	"github.com/shiqi1125/raft-kv/raft"
	"github.com/shiqi1125/raft-kv/shardctrler"
)

type testEnv struct {
	t        *testing.T
	net      *simnet.Network
	ctrlers  []*shardctrler.ShardCtrler
	groups   map[int][]*ShardKV
	admin    *shardctrler.Clerk
	nPerGrp  int
	mu       sync.Mutex
	nClients int
}

func ctrlName(i int) string        { return fmt.Sprintf("ctrl%d", i) }
func serverName(gid, i int) string { return fmt.Sprintf("g%d-s%d", gid, i) }

func newEnv(t *testing.T, reliable bool) *testEnv {
	e := &testEnv{t: t, net: simnet.New(time.Now().UnixNano()), groups: map[int][]*ShardKV{}, nPerGrp: 3}
	e.net.SetReliable(reliable)
	for i := 0; i < 3; i++ {
		ends := make([]rpc.ClientEnd, 3)
		for j := range ends {
			ends[j] = e.net.MakeEnd(ctrlName(i), ctrlName(j))
		}
		sc := shardctrler.StartServer(ends, i, raft.NewMemPersister())
		srv := rpc.NewServer()
		sc.Register(srv)
		e.net.AddServer(ctrlName(i), srv)
		e.ctrlers = append(e.ctrlers, sc)
	}
	e.admin = shardctrler.MakeClerk(e.ctrlerEnds("admin"))
	return e
}

func (e *testEnv) ctrlerEnds(from string) []rpc.ClientEnd {
	ends := make([]rpc.ClientEnd, 3)
	for j := range ends {
		ends[j] = e.net.MakeEnd(from, ctrlName(j))
	}
	return ends
}

func (e *testEnv) startGroup(gid int) {
	var servers []*ShardKV
	for i := 0; i < e.nPerGrp; i++ {
		me := serverName(gid, i)
		peers := make([]rpc.ClientEnd, e.nPerGrp)
		for j := range peers {
			peers[j] = e.net.MakeEnd(me, serverName(gid, j))
		}
		makeEnd := func(name string) rpc.ClientEnd { return e.net.MakeEnd(me, name) }
		kv := StartServer(peers, i, raft.NewMemPersister(), 4000, gid, e.ctrlerEnds(me), makeEnd)
		srv := rpc.NewServer()
		kv.Register(srv)
		e.net.AddServer(me, srv)
		servers = append(servers, kv)
	}
	e.groups[gid] = servers
}

func (e *testEnv) join(gid int) {
	var names []string
	for i := 0; i < e.nPerGrp; i++ {
		names = append(names, serverName(gid, i))
	}
	e.admin.Join(map[int][]string{gid: names})
}

func (e *testEnv) clerk() *Clerk {
	e.mu.Lock()
	e.nClients++
	id := fmt.Sprintf("client%d", e.nClients)
	e.mu.Unlock()
	return MakeClerk(e.ctrlerEnds(id), func(name string) rpc.ClientEnd { return e.net.MakeEnd(id, name) })
}

func (e *testEnv) cleanup() {
	for _, g := range e.groups {
		for _, kv := range g {
			kv.Kill()
		}
	}
	for _, sc := range e.ctrlers {
		sc.Kill()
	}
}

func TestDataSurvivesJoinAndLeave(t *testing.T) {
	e := newEnv(t, true)
	defer e.cleanup()
	e.startGroup(100)
	e.join(100)

	ck := e.clerk()
	const nKeys = 20
	want := map[string]string{}
	for i := 0; i < nKeys; i++ {
		k := strconv.Itoa(i)
		ck.Put(k, "v"+k)
		want[k] = "v" + k
	}

	e.startGroup(101)
	e.join(101)
	for i := 0; i < nKeys; i++ {
		k := strconv.Itoa(i)
		ck.Append(k, "+")
		want[k] += "+"
	}

	e.startGroup(102)
	e.join(102)
	e.admin.Leave([]int{100})
	for k, v := range want {
		if got := ck.Get(k); got != v {
			t.Fatalf("key %s: got %q, want %q", k, got, v)
		}
	}
}

func TestConcurrentAppendsDuringMigration(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	e := newEnv(t, false)
	defer e.cleanup()
	for _, gid := range []int{100, 101, 102} {
		e.startGroup(gid)
	}
	e.join(100)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	expected := make([]string, 5)
	for c := 0; c < 5; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			ck := e.clerk()
			key := fmt.Sprintf("key-%d", c)
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				part := fmt.Sprintf("(%d.%d)", c, n)
				ck.Append(key, part)
				expected[c] += part
			}
		}(c)
	}

	e.join(101)
	time.Sleep(time.Second)
	e.join(102)
	time.Sleep(time.Second)
	e.admin.Leave([]int{100})
	time.Sleep(time.Second)
	close(stop)
	wg.Wait()

	ck := e.clerk()
	for c := 0; c < 5; c++ {
		if got := ck.Get(fmt.Sprintf("key-%d", c)); got != expected[c] {
			t.Fatalf("client %d: value mismatch after migration\n got  %q\n want %q", c, got, expected[c])
		}
	}
}
