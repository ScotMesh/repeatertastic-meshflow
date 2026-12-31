package feeder

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ScotMesh/RepeaterTastic/pb"

	"github.com/ScotMesh/repeatertastic-meshflow/internal/meshflow"
)

const (
	saveEvery  = 5 * time.Minute
	forgetNode = 30 * 24 * time.Hour // a node not heard for this long isn't kept
)

// savedNode is what the feeder has heard a node say about itself.
type savedNode struct {
	Num       uint32    `json:"num"`
	User      []byte    `json:"user,omitempty"`
	Position  []byte    `json:"position,omitempty"`
	PosAt     time.Time `json:"position_at,omitzero"`
	LastHeard time.Time `json:"last_heard"`
}

// loadNodes reads the nodes heard before a restart. Without a data folder there are none.
func (r *reporter) loadNodes() error {
	if r.file == "" {
		return nil
	}
	b, err := os.ReadFile(r.file)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var saved []savedNode
	if err := json.Unmarshal(b, &saved); err != nil {
		return err
	}
	r.nodesMu.Lock()
	defer r.nodesMu.Unlock()
	for _, s := range saved {
		if time.Since(s.LastHeard) > forgetNode {
			continue
		}
		st := &nodeState{Node: meshflow.Node{Num: s.Num, PosAt: s.PosAt}, lastHeard: s.LastHeard}
		if u := (&pb.User{}); len(s.User) > 0 && proto.Unmarshal(s.User, u) == nil {
			st.User = u
		}
		if p := (&pb.Position{}); len(s.Position) > 0 && proto.Unmarshal(s.Position, p) == nil {
			st.Position = p
		}
		r.nodes[s.Num] = st
	}
	return nil
}

// saveNodes writes the nodes if any changed since the last save.
func (r *reporter) saveNodes() error {
	r.nodesMu.Lock()
	if r.file == "" || !r.changed {
		r.nodesMu.Unlock()
		return nil
	}
	r.changed = false
	saved := make([]savedNode, 0, len(r.nodes))
	for _, st := range r.nodes {
		s := savedNode{Num: st.Num, PosAt: st.PosAt, LastHeard: st.lastHeard}
		if st.User != nil {
			s.User, _ = proto.Marshal(st.User)
		}
		if st.Position != nil {
			s.Position, _ = proto.Marshal(st.Position)
		}
		saved = append(saved, s)
	}
	r.nodesMu.Unlock()
	b, err := json.Marshal(saved)
	if err == nil {
		tmp := r.file + ".tmp"
		if err = os.WriteFile(tmp, b, 0o600); err == nil {
			err = os.Rename(tmp, r.file)
		}
	}
	if err != nil {
		r.nodesMu.Lock()
		r.changed = true
		r.nodesMu.Unlock()
	}
	return err
}

// keepSaving saves the nodes now and then, and once more at the end.
func (r *reporter) keepSaving() {
	t := time.NewTicker(saveEvery)
	defer t.Stop()
	for done := false; !done; {
		select {
		case <-r.ctx.Done():
			done = true
		case <-t.C:
		}
		if err := r.saveNodes(); err != nil {
			r.logOnce("save", "warn", "can't save the nodes heard: %v", err)
		}
	}
}

func nodesFile(dir, radioID, nodeID string) string {
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "nodes-"+filepath.Base(radioID)+"-"+filepath.Base(nodeID)[1:]+".json")
}
