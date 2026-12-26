package audio

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/nats-io/nats.go"
)

func TestScopedLeases(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	lifetime := time.Minute
	grant := func(subject, room string, publish bool) string {
		t.Helper()
		v := jwt.MapClaims{"roomJoin": true, "room": room, "canPublish": publish, "canSubscribe": !publish, "canPublishData": publish, "hidden": !publish}
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"sub": subject, "iss": "local", "nbf": now.Unix(), "exp": now.Add(lifetime).Unix(), "video": v}).SignedString([]byte("test key"))
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	c := command{Version: 1, Node: "edge-1", Meeting: "room", User: "alice", Issued: now, Expires: now.Add(15 * time.Second), Source: grant("audio:source", "room", false), Slots: grant("audio:slots", "audio:room:alice", true)}
	accept := func(cmd command, at time.Time) bool {
		data, err := json.Marshal(cmd)
		if err != nil {
			t.Fatal(err)
		}
		_, ok := parse(data, "edge-1", at)
		return ok
	}
	if !accept(c, now) || accept(c, c.Expires) || accept(c, now.Add(-time.Second)) {
		t.Fatal("wrong lease interval")
	}
	for _, duration := range []time.Duration{10 * time.Second, 2 * time.Minute} {
		lifetime = duration
		bad := c
		bad.Slots = grant("audio:slots", "audio:room:alice", true)
		if accept(bad, now) {
			t.Errorf("accepted JWT lifetime %s", duration)
		}
	}
	lifetime = time.Minute
	for name, mutate := range map[string]func(*command){
		"another listener": func(c *command) { c.User = "bob" },
		"another room":     func(c *command) { c.Meeting = "other" },
		"another node":     func(c *command) { c.Node = "origin-1" },
		"another role":     func(c *command) { c.Source = grant("audio:source", "room", true) },
		"extended renewal": func(c *command) { c.Expires = c.Expires.Add(time.Second) },
		"short renewal":    func(c *command) { c.Expires = c.Expires.Add(-time.Second) },
	} {
		bad := c
		mutate(&bad)
		if accept(bad, now) {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestFanoutHoldsPacketsUntilLastListener(t *testing.T) {
	fan := newFanout()
	old := &output{slots: layout{"speaker"}, queue: make(chan delivery, 1)}
	slow := &output{slots: layout{"speaker"}, queue: make(chan delivery, 1)}
	fan.listeners["alice"], fan.listeners["bob"] = old, slow
	p := acquirePacket()
	defer p.release() // retain the producer's reference while inspecting the count
	now := time.Now()
	fan.dispatch(nil, "speaker", p, now)
	fan.dispatch(nil, "speaker", p, now) // both queues are full
	if got := p.refs.Load(); got != 3 {
		t.Fatalf("want producer and two queued packets, got %d references", got)
	}
	d := <-slow.queue
	replacement := &output{slots: layout{"speaker"}, queue: make(chan delivery, 1)}
	fan.listeners["alice"] = replacement
	fan.detach("alice", old)
	fan.detach("bob", slow)
	if got := p.refs.Load(); got != 2 || d.packet != p {
		t.Fatalf("detach must preserve the in-flight delivery, got %d references", got)
	}
	d.packet.release()
	fan.dispatch(nil, "speaker", p, now)
	if len(replacement.queue) != 1 {
		t.Fatal("old listener detached its replacement")
	}
	fan.detach("alice", replacement)
	if got := p.refs.Load(); got != 1 {
		t.Fatalf("undelivered packets left %d references", got)
	}
}

func TestFanoutConcurrentDetach(t *testing.T) {
	fan := newFanout()
	out := &output{slots: layout{"speaker"}, queue: make(chan delivery, 8)}
	fan.listeners["alice"] = out
	p := acquirePacket()
	defer p.release()
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			fan.dispatch(nil, "speaker", p, time.Now())
		}
	})
	wg.Go(func() {
		(<-out.queue).packet.release()
		fan.detach("alice", out)
	})
	wg.Wait()
	if got := p.refs.Load(); got != 1 {
		t.Fatalf("concurrent disconnect left %d references", got)
	}
}

func TestFanoutExcludesOwnAndDoesNotWaitForStalledListener(t *testing.T) {
	fan := newFanout()
	fan.listeners["stalled"] = &output{queue: make(chan delivery)}
	for _, user := range []string{"alice", "bob"} {
		fan.listeners[user] = &output{queue: make(chan delivery, 8)}
	}
	now := time.Now()
	top := []string{"alice", "bob", "c", "d", "e", "f"}
	fan.dispatch(top, "", nil, now)
	for i, user := range top {
		p := acquirePacket()
		p.Payload = []byte{byte(i)}
		fan.dispatch(nil, user, p, now)
		p.release()
	}
	for _, user := range []string{"alice", "bob"} {
		q := fan.listeners[user].queue
		if len(q) != 6 {
			t.Fatalf("%s: expected one assignment and five packets; got %d", user, len(q))
		}
		l := (<-q).slots
		for range 5 {
			d := <-q
			source := top[d.packet.Payload[0]]
			d.packet.release()
			if source == user || source != l[d.index] {
				t.Fatalf("delivered %s to %s in %v", source, user, l)
			}
		}
	}
}

func TestRelayedLevelAffectsOnlyCurrentMedia(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	bus := levelBus{node: "origin-1", meeting: "conference"}
	inputs := map[string]*input{"z": {bridge: "edge-1"}}
	src := inputs["z"]
	report := func(node string, at time.Time, level float32) {
		data, err := json.Marshal(levelSnapshot{at, map[string]float32{"z": level, "unknown": 1}})
		if err != nil {
			t.Fatal(err)
		}
		bus.accept(&nats.Msg{Subject: bus.subject(node), Data: data}, inputs, now)
	}
	report("edge-2", now, 1)
	report("edge-1", now.Add(-time.Second), 1)
	if src.reading(now) != 0 {
		t.Fatal("wrong node or stale level")
	}
	report("edge-1", now, 0.5)
	report("edge-1", now.Add(-time.Millisecond), 0.125)
	if src.reading(now) != 0.5 || src.reading(now.Add(levelTTL)) != 0 || len(inputs) != 1 {
		t.Fatal("unexpected level lifetime or source creation")
	}
	var s selector
	s.push("a", voicePacket(1, 0, 1), 0, 0.125, now)
	s.push("z", voicePacket(1, 0, 1), 0, src.reading(now), now)
	s.push("x", withLevel(t, 127, 1), 1, 1, now)
	if top := s.top(now); len(top) != 2 || top[0] != "z" {
		t.Fatalf("expected measured loud speaker first, RFC silence excluded: %v", top)
	}
}

func TestOnlyBridgeMayNameSource(t *testing.T) {
	for _, tc := range []struct{ identity, track, want string }{
		{"bridge:edge-1", "alice", "alice"}, {"bob", "alice", "bob"},
		{"audio:slots", "slot:0", ""}, {"bridge:edge-1", "recorder:private", ""},
	} {
		if got := original(tc.identity, tc.track); got != tc.want {
			t.Errorf("%q as %q: got %q", tc.identity, tc.track, got)
		}
	}
}
