package feeder

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ScotMesh/RepeaterTastic/pb"
	pluginv1 "github.com/ScotMesh/RepeaterTastic/pluginapi/v1"
)

// A message from another of the site's nodes goes up once somebody repeats it, and only once.
func TestOwnMessageIsUploadedWhenRepeated(t *testing.T) {
	mf := &fakeMeshflow{}
	f := start(t, mf, Settings{Radios: List{"main"}, UploadNodes: new(bool)})
	const bridge = 0xabcd
	sent := event(t, "ours", 0, bridge, broadcast, pb.PortNum_TEXT_MESSAGE_APP, []byte("not repeated yet"))
	sent.Direction = "tx"
	f.Packet(sent)
	f.Packet(event(t, "echo", -1, bridge, broadcast, pb.PortNum_TEXT_MESSAGE_APP, []byte("a private channel")))
	f.Packet(event(t, "echo", 0, relayNum, broadcast, pb.PortNum_TEXT_MESSAGE_APP, []byte("the feeder's own")))
	f.Packet(event(t, "echo", 0, bridge, broadcast, pb.PortNum_TEXT_MESSAGE_APP, []byte("testing the link")))
	f.Packet(event(t, "echo", 0, bridge, broadcast, pb.PortNum_TEXT_MESSAGE_APP, []byte("testing the link")))
	waitFor(t, "the message", func() bool { return len(mf.find("testing the link")) >= 1 })
	time.Sleep(200 * time.Millisecond)
	if in := mf.find("/ingest/"); len(in) != 1 {
		t.Fatalf("uploaded %v", in)
	}
}

// A node named before a restart is uploaded from its next position, without waiting for its name.
func TestNamesSurviveARestart(t *testing.T) {
	mf := &fakeMeshflow{}
	srv := httptest.NewServer(http.HandlerFunc(mf.handler))
	defer srv.Close()
	dir, no := t.TempDir(), false
	run := func() *Feeder {
		f := New(fakeHost{}, func(_, format string, a ...any) { t.Logf(format, a...) }, "test", dir)
		f.Configure(context.Background(), Settings{APIURL: srv.URL, APIKey: "k", AcceptTraceroutes: &no}, []*pluginv1.Radio{
			{Id: "main", Relay: &pluginv1.Identity{NodeId: "!11cbe35a", NodeNum: relayNum}}})
		return f
	}
	info, _ := proto.Marshal(&pb.User{LongName: "Bot Controlled", ShortName: "BotC"})
	pos, _ := proto.Marshal(&pb.Position{LatitudeI: proto.Int32(561119232), LongitudeI: proto.Int32(-39452672)})
	live := func(port pb.PortNum, b []byte) *pluginv1.PacketEvent {
		ev := event(t, "heard", 0, 7, broadcast, port, b)
		p := &pb.MeshPacket{}
		_ = proto.Unmarshal(ev.MeshPacket, p)
		p.RxTime = proto.Uint32(uint32(time.Now().Unix()))
		ev.MeshPacket, _ = proto.Marshal(p)
		return ev
	}

	f := run()
	f.Packet(live(pb.PortNum_NODEINFO_APP, info))
	f.Stop()
	before := len(mf.find("Bot Controlled"))
	f = run()
	defer f.Stop()
	f.Packet(live(pb.PortNum_POSITION_APP, pos))
	waitFor(t, "the named node with its position", func() bool {
		up := mf.find("Bot Controlled")
		return len(up) > before && strings.Contains(up[len(up)-1], "56.1119232")
	})
}
