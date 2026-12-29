package signaling

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/binary"
	"net/url"
	"strings"
	"testing"
)

func bytesField(n int, b []byte) []byte {
	r := binary.AppendUvarint(nil, uint64(n<<3|2))
	r = binary.AppendUvarint(r, uint64(len(b)))
	return append(r, b...)
}
func intField(n int, v uint64) []byte {
	return binary.AppendUvarint(binary.AppendUvarint(nil, uint64(n<<3)), v)
}
func wrappedJoin(b []byte, compression uint64) string {
	return base64.URLEncoding.EncodeToString(append(intField(1, compression), bytesField(2, b)...))
}
func compressedJoin(t *testing.T, b []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	z := gzip.NewWriter(&out)
	if _, err := z.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestSDKJoinPathsAndResume(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		join := append(bytesField(1, intField(1, 1)), bytesField(2, intField(1, 1))...)
		join = append(join, intField(7, 1)...)
		join = append(join, bytesField(9, []byte("PA_live"))...)
		compression := uint64(0)
		if compressed {
			join = compressedJoin(t, join)
			compression = 1
		}
		for _, v1 := range []bool{false, true} {
			p, err := parseConnect(url.Values{"access_token": {"bearer"}, "join_request": {wrappedJoin(join, compression)}}, v1)
			if err != nil || !p.reconnect || p.sid != "PA_live" || p.token != "bearer" {
				t.Fatalf("wrapped SDK resume: %+v %v", p, err)
			}
		}
	}
	p, err := parseConnect(url.Values{"reconnect": {"1"}, "sid": {"PA_live"}, "sdk": {"js"}, "version": {"2.26.3"}}, false)
	if err != nil || !p.reconnect || p.sid != "PA_live" {
		t.Fatalf("legacy resume: %+v %v", p, err)
	}
}

func TestRejectMalformedAndUnboundedJoins(t *testing.T) {
	valid := bytesField(1, intField(1, 1))
	for name, q := range map[string]url.Values{
		"duplicate bearer":          {"access_token": {"a", "b"}},
		"missing v1 join":           {},
		"bad base64":                {"join_request": {"!!!"}},
		"unsupported compression":   {"join_request": {wrappedJoin(valid, 2)}},
		"gzip corrupt":              {"join_request": {wrappedJoin([]byte("bad"), 1)}},
		"compressed bomb":           {"join_request": {wrappedJoin(compressedJoin(t, bytes.Repeat([]byte{0}, maxJoin+1)), 1)}},
		"encoded oversize":          {"join_request": {strings.Repeat("a", maxJoin*2+1)}},
		"decoded oversize":          {"join_request": {base64.URLEncoding.EncodeToString(make([]byte, maxJoin+1))}},
		"metadata override":         {"join_request": {wrappedJoin(bytesField(3, []byte("override")), 0)}},
		"attribute override":        {"join_request": {wrappedJoin(bytesField(4, bytesField(1, []byte("vks_session_id"))), 0)}},
		"wrapper wrong type":        {"join_request": {base64.URLEncoding.EncodeToString(bytesField(1, []byte{1}))}},
		"duplicate compression":     {"join_request": {base64.URLEncoding.EncodeToString(append(intField(1, 0), append(intField(1, 1), bytesField(2, valid)...)...))}},
		"duplicate reconnect":       {"join_request": {wrappedJoin(append(intField(7, 0), intField(7, 1)...), 0)}},
		"reconnect wrong type":      {"join_request": {wrappedJoin(bytesField(7, []byte{1}), 0)}},
		"reconnect nonboolean":      {"join_request": {wrappedJoin(intField(7, 2), 0)}},
		"resume missing sid":        {"join_request": {wrappedJoin(intField(7, 1), 0)}},
		"sid without resume":        {"join_request": {wrappedJoin(bytesField(9, []byte("PA_live")), 0)}},
		"conflicting legacy resume": {"join_request": {wrappedJoin(valid, 0)}, "sid": {"PA_live"}},
		"legacy metadata":           {"metadata": {"evil"}, "join_request": {wrappedJoin(valid, 0)}},
		"publish override":          {"publish": {"true"}, "join_request": {wrappedJoin(valid, 0)}},
		"truncated wire":            {"join_request": {wrappedJoin([]byte{10, 255}, 0)}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseConnect(q, true); err == nil {
				t.Fatal("accepted invalid join")
			}
		})
	}
	for _, q := range []url.Values{{"reconnect": {"1"}}, {"sid": {"PA_live"}}, {"reconnect": {"maybe"}}, {"attributes": {"{}"}}} {
		if _, err := parseConnect(q, false); err == nil {
			t.Fatal("accepted invalid legacy join")
		}
	}
}

func binaryJoin(sid, user, room string) []byte {
	j := append(bytesField(1, bytesField(2, []byte(room))), bytesField(2, append(bytesField(1, []byte(sid)), bytesField(2, []byte(user))...))...)
	return bytesField(1, j)
}
func TestSignalFramesPreserveSIDAndRejectMigration(t *testing.T) {
	for _, tc := range []struct {
		name    string
		kind    int
		body    []byte
		denied  bool
		invalid bool
	}{
		{"text join", 1, []byte(`{"join":{"room":{"name":"meeting"},"participant":{"sid":"PA_live","identity":"user"}}}`), false, false},
		{"binary join", 2, binaryJoin("PA_live", "user", "meeting"), false, false},
		{"text move", 1, []byte(`{"roomMoved":{"url":"wss://private","token":"secret"}}`), true, false},
		{"binary move", 2, bytesField(24, nil), true, false},
		{"text redirect", 1, []byte(`{"join":{"alternativeUrl":"wss://private"}}`), true, false},
		{"binary redirect", 2, bytesField(1, bytesField(7, []byte("wss://private"))), true, false},
		{"text regions", 1, []byte(`{"leave":{"regions":{}}}`), true, false},
		{"binary regions", 2, bytesField(8, bytesField(4, nil)), true, false},
		{"binary pong", 2, intField(18, 100), false, false},
		{"text pong", 1, []byte(`{"pong":"100"}`), false, false},
		{"empty refresh", 1, []byte(`{"refreshToken":""}`), false, true},
		{"binary empty refresh", 2, bytesField(16, nil), false, true},
		{"ambiguous frame", 2, append(bytesField(19, nil), bytesField(24, nil)...), false, true},
		{"ambiguous text", 1, []byte(`{"reconnect":{},"roomMoved":{}}`), false, true},
		{"truncated frame", 2, []byte{10, 255}, false, true},
		{"empty frame", 2, nil, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := parseSignal(tc.kind, tc.body)
			if (err != nil) != tc.invalid {
				t.Fatalf("error=%v", err)
			}
			if tc.invalid {
				return
			}
			if e.denied != tc.denied {
				t.Fatal("migration not rejected")
			}
			if strings.HasSuffix(tc.name, "join") && (e.sid != "PA_live" || e.user != "user" || e.room != "meeting" || !e.joined) {
				t.Fatalf("binding lost: %+v", e)
			}
		})
	}
}
