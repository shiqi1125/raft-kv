package shardctrler

import "testing"

func counts(cfg Config) map[int]int {
	out := map[int]int{}
	for _, gid := range cfg.Shards {
		out[gid]++
	}
	return out
}

func checkBalanced(t *testing.T, cfg Config) {
	c := counts(cfg)
	if c[0] > 0 && len(cfg.Groups) > 0 {
		t.Fatalf("%d shards unassigned with %d groups", c[0], len(cfg.Groups))
	}
	min, max := NShards, 0
	for gid := range cfg.Groups {
		if c[gid] < min {
			min = c[gid]
		}
		if c[gid] > max {
			max = c[gid]
		}
	}
	if len(cfg.Groups) > 0 && max-min > 1 {
		t.Fatalf("unbalanced: %v", c)
	}
}

func TestRebalanceJoinLeave(t *testing.T) {
	cfg := Config{Groups: map[int][]string{}}
	for gid := 1; gid <= 4; gid++ {
		before := cfg.Shards
		cfg.Groups[gid] = []string{"x"}
		rebalance(&cfg)
		checkBalanced(t, cfg)
		moved := 0
		for s := range cfg.Shards {
			if before[s] != 0 && before[s] != cfg.Shards[s] {
				moved++
			}
		}
		if moved > NShards/gid+1 {
			t.Fatalf("join of %d moved %d shards", gid, moved)
		}
	}
	delete(cfg.Groups, 2)
	rebalance(&cfg)
	checkBalanced(t, cfg)
	if counts(cfg)[2] != 0 {
		t.Fatal("removed group still owns shards")
	}
}

func TestRebalanceIsDeterministic(t *testing.T) {
	a := Config{Groups: map[int][]string{3: {"a"}, 1: {"b"}, 7: {"c"}}}
	b := a.Clone()
	rebalance(&a)
	rebalance(&b)
	if a.Shards != b.Shards {
		t.Fatalf("different results: %v vs %v", a.Shards, b.Shards)
	}
}
