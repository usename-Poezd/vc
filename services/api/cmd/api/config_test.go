package main

import (
	"os"
	"strings"
	"testing"
)

func TestAnonymousMeetings(t *testing.T) {
	const key = "ALLOW_ANONYMOUS_MEETINGS"
	t.Setenv(key, "")
	if err := os.Unsetenv(key); err != nil {
		t.Fatal(err)
	}
	if on, err := anonymousMeetings(); on || err != nil {
		t.Fatal("enabled by default")
	}
	for _, value := range []string{"", "false", "true", "1", "TRUE", "ture"} {
		t.Setenv(key, value)
		on, err := anonymousMeetings()
		valid := value == "" || value == "true" || value == "false"
		if on != (value == "true") || (err == nil) != valid || err != nil && err.Error() != key+" must be true or false" {
			t.Fatalf("value %q: enabled=%v err=%v", value, on, err)
		}
	}
}

func TestIssueTokenIgnoresServerFlag(t *testing.T) {
	t.Setenv("ALLOW_ANONYMOUS_MEETINGS", "invalid")
	t.Setenv("API_JWT_SECRET", strings.Repeat("a", 32))
	args, stdout := os.Args, os.Stdout
	defer func() { os.Args, os.Stdout = args, stdout }()
	out, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	os.Stdout = out
	os.Args = []string{"api", "issue-token", "-user", "teacher", "-organizer"}
	if err := run(); err != nil {
		t.Fatal(err)
	}
}

func configureTestNodes(t *testing.T) {
	t.Helper()
	t.Setenv("LIVEKIT_NODES", "mr-1:MR1,mr-2:MR2")
	t.Setenv("API_JWT_SECRET", strings.Repeat("a", 32))
	for i, prefix := range []string{"MR1", "MR2"} {
		t.Setenv(prefix+"_LIVEKIT_API_KEY", prefix+"-key")
		t.Setenv(prefix+"_LIVEKIT_API_SECRET", strings.Repeat(string(rune('b'+i)), 32))
		t.Setenv(prefix+"_CONTROL_TOKEN", strings.Repeat(string(rune('d'+i)), 32))
		t.Setenv(prefix+"_SIGNALING_URL", "ws://"+prefix+":7880")
		t.Setenv(prefix+"_CONTROL_URL", "http://"+prefix+":7980")
		t.Setenv(prefix+"_RECORDER_ENABLED", "false")
	}
	t.Setenv("MR1_RECORDER_ENABLED", "true")
}

func TestResourcesUseTrustedPerResourceConfiguration(t *testing.T) {
	configureTestNodes(t)
	resources, keys, err := nodes()
	if err != nil {
		t.Fatal(err)
	}
	first, second := resources["mr-1"], resources["mr-2"]
	if first.ID != "mr-1" || !first.Recorder || second.Recorder ||
		second.SignalingURL != "ws://MR2:7880" || first.ManagementURL != "http://MR1:7980" ||
		first.ManagementToken != strings.Repeat("d", 32) || keys["mr-1"].APIKey != "MR1-key" {
		t.Fatal("resource configuration lost addresses, keys or independent recorder capability")
	}
}

func TestResourcesRejectUnsafeDestinationsAndCredentials(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"MR2_SIGNALING_URL", "https://mr.example.test"},
		{"MR2_SIGNALING_URL", "ws:///missing-host"},
		{"MR2_SIGNALING_URL", "ws://user:password@mr.example.test"},
		{"MR2_SIGNALING_URL", "wss://mr.example.test/#fragment"},
		{"MR2_SIGNALING_URL", "wss://mr.example.test/?token=secret"},
		{"MR2_SIGNALING_URL", "ws://mr.example.test?"},
		{"MR2_CONTROL_URL", "ws://mr.example.test"},
		{"MR2_CONTROL_URL", "http://user:secret@mr.example.test"},
		{"MR2_CONTROL_URL", "http://mr.example.test/?secret=1"},
		{"MR2_CONTROL_TOKEN", ""},
		{"MR2_CONTROL_TOKEN", strings.Repeat("d", 32)},
		{"MR2_CONTROL_TOKEN", strings.Repeat("c", 32)},
		{"MR2_LIVEKIT_API_SECRET", strings.Repeat("a", 32)},
		{"MR2_LIVEKIT_API_SECRET", strings.Repeat("b", 32)},
		{"MR2_RECORDER_ENABLED", ""},
		{"MR2_RECORDER_ENABLED", "TRUE"},
		{"LIVEKIT_NODES", "mr-1:origin:MR1"},
		{"LIVEKIT_NODES", "mr-1:MR1,mr-1:MR2"},
		{"LIVEKIT_NODES", "mr.1:MR1"},
		{"LIVEKIT_NODES", ""},
	} {
		t.Run(tc.key+"/"+tc.value, func(t *testing.T) {
			configureTestNodes(t)
			t.Setenv(tc.key, tc.value)
			if _, _, err := nodes(); err == nil {
				t.Fatal("unsafe resource configuration was accepted")
			}
		})
	}
}
