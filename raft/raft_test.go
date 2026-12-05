package raft

import (
	"math/rand"
	"testing"
	"time"
)

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, true)
	defer c.cleanup()
	leader := c.checkLeader()
	term1, _ := c.rafts[leader].GetState()
	time.Sleep(2 * electionTimeoutMax)
	term2, _ := c.rafts[leader].GetState()
	if term1 != term2 {
		t.Logf("term changed from %d to %d with no failures", term1, term2)
	}
}

func TestReElectionAfterLeaderLoss(t *testing.T) {
	c := newCluster(t, 3, true)
	defer c.cleanup()
	leader := c.checkLeader()
	c.net.Partition([]string{name(leader)})

	deadline := time.Now().Add(5 * time.Second)
	elected := false
	for !elected && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
		for i, rf := range c.snapshot() {
			if _, ok := rf.GetState(); ok && i != leader {
				elected = true
			}
		}
	}
	if !elected {
		t.Fatal("majority did not elect a new leader")
	}
	c.net.Heal()
	c.one(42, 3, true)
}

func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 5, true)
	defer c.cleanup()
	for i := 1; i <= 5; i++ {
		if idx := c.one(i*100, 5, false); idx != i {
			t.Fatalf("expected index %d, got %d", i, idx)
		}
	}
}

func TestFollowerRejoins(t *testing.T) {
	c := newCluster(t, 3, true)
	defer c.cleanup()
	c.one(101, 3, false)
	leader := c.checkLeader()
	follower := (leader + 1) % 3
	c.net.Partition([]string{name(follower)})
	c.one(102, 2, false)
	c.one(103, 2, false)
	c.net.Heal()
	c.one(104, 3, true)
}

func TestLeaderBacksUpQuicklyOverIncorrectLog(t *testing.T) {
	c := newCluster(t, 5, true)
	defer c.cleanup()
	c.one(rand.Int(), 5, true)

	leader := c.checkLeader()
	// Isolate the leader with one follower; it keeps accepting entries it cannot commit.
	c.net.Partition([]string{name(leader), name((leader + 1) % 5)})
	for i := 0; i < 50; i++ {
		c.rafts[leader].Start(rand.Int())
	}
	time.Sleep(electionTimeoutMax)

	// The other three elect a leader and commit a different history.
	for i := 0; i < 50; i++ {
		c.one(rand.Int(), 3, true)
	}

	c.net.Heal()
	c.one(rand.Int(), 5, true)
}

func TestPersistAcrossCrashes(t *testing.T) {
	c := newCluster(t, 3, true)
	defer c.cleanup()
	c.one(11, 3, true)
	for i := 0; i < 3; i++ {
		c.start(i)
	}
	c.one(12, 3, true)
	leader := c.checkLeader()
	c.crash(leader)
	c.one(13, 2, true)
	c.start(leader)
	c.one(14, 3, true)
}

// TestRandomFaults runs many rounds of crashes, restarts and partitions over an
// unreliable network and checks that every peer applies the same command at every
// index.
func TestRandomFaults(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	const n = 5
	c := newCluster(t, n, false)
	defer c.cleanup()
	c.net.SetLongDelays(true)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	for round := 0; round < 30; round++ {
		for i := 0; i < 10; i++ {
			for _, rf := range c.snapshot() {
				if rf != nil {
					rf.Start(rng.Int())
				}
			}
		}
		switch rng.Intn(3) {
		case 0:
			victim := rng.Intn(n)
			c.crash(victim)
			time.Sleep(time.Duration(rng.Intn(300)) * time.Millisecond)
			c.start(victim)
		case 1:
			perm := rng.Perm(n)
			cut := 1 + rng.Intn(n-1)
			var left []string
			for _, p := range perm[:cut] {
				left = append(left, name(p))
			}
			c.net.Partition(left)
			time.Sleep(time.Duration(200+rng.Intn(600)) * time.Millisecond)
			c.net.Heal()
		default:
			time.Sleep(time.Duration(rng.Intn(200)) * time.Millisecond)
		}
	}

	c.net.SetReliable(true)
	c.net.SetLongDelays(false)
	c.net.Heal()
	for i := 0; i < n; i++ {
		c.mu.Lock()
		up := c.up[i]
		c.mu.Unlock()
		if !up {
			c.start(i)
		}
	}
	c.one(rng.Int(), n, true)
}
