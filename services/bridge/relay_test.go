package main

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

func TestSourceIdentity(t *testing.T) {
	for _, tc := range []struct{ participant, name, want string }{
		{"Alice", "Bob", "Alice"}, {"bridge:mr-3", "Alice", "Alice"}, {"bridge:mr-1", "Alice", "Alice"},
		{"bridge:mr-2", "Alice", ""}, {"recorder", "Alice", ""}, {"audio:slots", "Alice", ""},
		{"bridge:mr-1", "recorder", ""}, {"bridge:mr-1", "audio:slots", ""}, {"bridge:", "Alice", ""},
		{"unknown:x", "Alice", ""}, {"bridge:mr-1", "", ""}, {strings.Repeat("a", 129), "Alice", ""},
	} {
		if got, ok := sourceIdentity("bridge:mr-2", tc.participant, tc.name); got != tc.want || ok != (tc.want != "") {
			t.Errorf("%q / %q: got %q, %t", tc.participant, tc.name, got, ok)
		}
	}
}

func TestPublicationWindow(t *testing.T) {
	a, b := lksdk.NewRoom(nil), lksdk.NewRoom(nil)
	defer func() {
		for _, room := range []*lksdk.Room{a, b} {
			room.Disconnect()
			<-room.Done()
		}
	}()
	forward, reverse := newDirection(a, b, newFeedbackRouter()), newDirection(b, a, newFeedbackRouter())
	r := &relay{local: &localTrack{}, release: forward.reservePublication()}
	for range 9 {
		if forward.reservePublication() == nil {
			t.Fatal("window closed too soon")
		}
	}
	if reverse.reservePublication() == nil {
		t.Fatal("reverse direction blocked")
	}
	check := func(want bool) {
		t.Helper()
		if ready, err := r.status(); err != nil || ready != want {
			t.Fatalf("ready=%v err=%v, want %v", ready, err, want)
		}
	}
	r.setMuted(true)
	check(false)
	r.local.bound.Store(true)
	check(false)
	if forward.reservePublication() != nil {
		t.Fatal("eleventh before publication")
	}
	r.local.bound.Store(false)
	r.publication.Store(&lksdk.LocalTrackPublication{})
	check(false)
	if forward.reservePublication() != nil {
		t.Fatal("eleventh before Bind")
	}
	r.local.bound.Store(true)
	check(true)
	if forward.reservePublication() == nil {
		t.Fatal("eleventh blocked after Bind and publication")
	}
	requests := 0
	r.requestKeyframe = func() { requests++ }
	r.forwarded.Store(true)
	r.setMuted(false)
	check(false)
	if requests != 1 {
		t.Fatalf("unmute keyframe requests: %d", requests)
	}
	r.forwarded.Store(true)
	check(true)
	if forward.reservePublication() != nil {
		t.Fatal("repeated status returned slot twice")
	}
	r.local.lost.Store(true)
	if _, err := r.status(); err == nil {
		t.Fatal("output loss ignored")
	}
}

func TestReplacedPendingRelay(t *testing.T) {
	for _, replacePub := range []bool{false, true} {
		pub, remote := &lksdk.RemoteTrackPublication{}, &webrtc.TrackRemote{}
		ctx, cancel := context.WithCancel(t.Context())
		old := &relay{ctx: ctx, cancel: cancel, local: &localTrack{}, remote: remote}
		d := &direction{tracks: map[string]*subscription{"sid": {pub: pub, relay: old}}}
		if current := d.current("sid", pub, remote); current.relay != old || ctx.Err() != nil {
			t.Fatal("unchanged source restarted during Publish")
		}
		if replacePub {
			pub = &lksdk.RemoteTrackPublication{}
		} else {
			remote = &webrtc.TrackRemote{}
		}
		current := d.current("sid", pub, remote)
		if ctx.Err() == nil || (current == nil) != replacePub || current != nil && current.relay != nil {
			t.Fatal("replacement retained old reader or lost an unchanged subscription")
		}
		if current == nil {
			current = &subscription{pub: pub}
			d.tracks["sid"] = current
		}
		next := &relay{local: &localTrack{}, remote: remote}
		current.relay = next
		old.failure.Store(&relayFailure{err: linkFailure("late failure")})
		if _, err := d.current("sid", pub, remote).relay.status(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRelayReadGraceDoesNotMaskWriteError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &relay{local: &localTrack{}}
		r.failure.Store(&relayFailure{err: linkFailure("read"), deadline: time.Now().Add(2 * time.Second)})
		time.Sleep(2*time.Second - time.Nanosecond)
		if ready, err := r.status(); ready || err != nil {
			t.Fatalf("during unpublish: %v %v", ready, err)
		}
		time.Sleep(time.Nanosecond)
		if _, err := r.status(); err != linkFailure("read") {
			t.Fatal("read loss not reported after grace")
		}
		r.failure.Store(&relayFailure{err: linkFailure("write")})
		if _, err := r.status(); err != linkFailure("write") {
			t.Fatal("write error must not wait for unpublish")
		}
	})
}
