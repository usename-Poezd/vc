package main

import "testing"

func TestPublicAPIURL(t *testing.T) {
	for raw, want := range map[string]string{
		"http://127.0.0.1:18082":       "http://127.0.0.1:18082",
		"https://vc.example.test":      "https://vc.example.test",
		"https://vc.example.test/":     "https://vc.example.test",
		"http://[::1]:18082":           "http://[::1]:18082",
		"https://VC.EXAMPLE.TEST:443/": "https://vc.example.test",
		"http://[::1]:80":              "http://[::1]",
	} {
		t.Run(raw, func(t *testing.T) {
			t.Setenv("API_PUBLIC_URL", raw)
			got, err := publicAPIURL()
			if err != nil || got != want {
				t.Fatalf("public origin: got %q, %v; want %q", got, err, want)
			}
		})
	}
	for _, raw := range []string{"", "ws://vc.example.test", "https:///missing-host", "https://user:secret@vc.example.test", "https://vc.example.test/signal", "https://vc.example.test/?token=secret", "https://vc.example.test?", "https://vc.example.test/#fragment", "https://vc.example.test/%2f"} {
		t.Run("reject "+raw, func(t *testing.T) {
			t.Setenv("API_PUBLIC_URL", raw)
			if _, err := publicAPIURL(); err == nil {
				t.Fatal("accepted unsafe public signaling origin")
			}
		})
	}
}
