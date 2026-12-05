package raft

import (
	"os"
	"path/filepath"
	"sync"
)

// Persister stores Raft state and the service snapshot. The in-memory version is used
// by tests to simulate crashes; FilePersister writes both blobs atomically to disk.
type Persister interface {
	Save(raftState, snapshot []byte)
	ReadRaftState() []byte
	ReadSnapshot() []byte
	RaftStateSize() int
}

type MemPersister struct {
	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
}

func NewMemPersister() *MemPersister { return &MemPersister{} }

// Copy returns an independent persister with the same contents, which is what a
// restarted server sees after a crash.
func (p *MemPersister) Copy() *MemPersister {
	p.mu.Lock()
	defer p.mu.Unlock()
	return &MemPersister{
		raftState: append([]byte(nil), p.raftState...),
		snapshot:  append([]byte(nil), p.snapshot...),
	}
}

func (p *MemPersister) Save(raftState, snapshot []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.raftState = append([]byte(nil), raftState...)
	if snapshot != nil {
		p.snapshot = append([]byte(nil), snapshot...)
	}
}

func (p *MemPersister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.raftState...)
}

func (p *MemPersister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.snapshot...)
}

func (p *MemPersister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.raftState)
}

type FilePersister struct {
	mu  sync.Mutex
	dir string
}

func NewFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &FilePersister{dir: dir}, nil
}

func (p *FilePersister) write(name string, data []byte) {
	tmp := filepath.Join(p.dir, name+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		panic(err)
	}
	if _, err := f.Write(data); err != nil {
		panic(err)
	}
	if err := f.Sync(); err != nil {
		panic(err)
	}
	f.Close()
	if err := os.Rename(tmp, filepath.Join(p.dir, name)); err != nil {
		panic(err)
	}
}

func (p *FilePersister) read(name string) []byte {
	b, _ := os.ReadFile(filepath.Join(p.dir, name))
	return b
}

func (p *FilePersister) Save(raftState, snapshot []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if snapshot != nil {
		p.write("snapshot", snapshot)
	}
	p.write("raftstate", raftState)
}

func (p *FilePersister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.read("raftstate")
}

func (p *FilePersister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.read("snapshot")
}

func (p *FilePersister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	fi, err := os.Stat(filepath.Join(p.dir, "raftstate"))
	if err != nil {
		return 0
	}
	return int(fi.Size())
}
