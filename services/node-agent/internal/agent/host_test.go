package agent

import (
	"strings"
	"testing"
)

func TestNICReadsOnlyExactRequestedInterface(t *testing.T) {
	text := `Inter-| Receive | Transmit
 face |bytes packets errs drop fifo frame compressed multicast|bytes packets errs drop fifo colls carrier compressed
 veth0: 9999 1 0 0 0 0 0 0 9999 1 0 0 0 0 0 0
 eth0: 100 1 0 0 0 0 0 0 250 1 0 0 0 0 0 0
 docker0: 9999 1 0 0 0 0 0 0 9999 1 0 0 0 0 0 0
`

	got, err := parseNIC(strings.NewReader(text), "eth0")
	if err != nil {
		t.Fatal(err)
	}
	if got.rx != 100 || got.tx != 250 {
		t.Fatal("interface counters were summed with bridges or veth")
	}
	if _, err := parseNIC(strings.NewReader(text), "eth"); err == nil {
		t.Fatal("partial interface name matched")
	}
	for _, bad := range []string{"eth0: 1 2\n", "eth0: -1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0\n", "eth0: 0 0 0 0 0 0 0 0 bad 0 0 0 0 0 0 0\n"} {
		if _, err := parseNIC(strings.NewReader(bad), "eth0"); err == nil {
			t.Fatal("malformed counters accepted")
		}
	}
}

func TestCPUDeltasExcludeGuestsAndTreatIOWaitAsIdle(t *testing.T) {
	first, err := parseCPU(strings.NewReader("cpu 100 10 20 100 10 5 5 0 80 2\ncpu0 1 1 1 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := parseCPU(strings.NewReader("cpu 110 10 30 130 20 5 5 0 90 2\n"))
	if err != nil {
		t.Fatal(err)
	}

	var sampler cpuSampler
	if sampler.observe(&first) != nil {
		t.Fatal("first CPU point must be unknown")
	}

	closeFloat(t, sampler.observe(&second), 100.0/3)

	if sampler.observe(&second) != nil {
		t.Fatal("zero CPU delta must be unknown")
	}

	if sampler.observe(nil) != nil || sampler.observe(&second) != nil {
		t.Fatal("source loss must invalidate CPU baseline")
	}

	reset := cpuCounters{1, 1, 1, 1}
	if sampler.observe(&reset) != nil {
		t.Fatal("counter reset must be unknown")
	}
}

func TestCPUParsingRejectsMalformedAggregate(t *testing.T) {
	for _, text := range []string{"", "cpu0 1 2 3 4\n", "cpu 1 2\n", "cpu 1 -2 3 4\n", "cpu 1 2 bad 4\n"} {
		if _, err := parseCPU(strings.NewReader(text)); err == nil {
			t.Fatal("invalid aggregate CPU counters accepted")
		}
	}
}
