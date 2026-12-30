package rtc

import "github.com/livekit/protocol/livekit"

// Removal from the reporter group can race a tick already in progress.
// Serialize the final report with ticks, never with forwarding.
func (out *output) Report() {
	out.reportMu.Lock()
	defer out.reportMu.Unlock()

	packets, octets := out.stats.SlotSenderTotals()
	if packets == out.packets && octets == out.octets {
		return
	}
	stream := &livekit.AnalyticsStream{
		PrimaryPackets: uint32(packets - out.packets),
		PrimaryBytes:   octets - out.octets,
	}
	out.packets, out.octets = packets, octets
	out.listener.OnTrackStats(out.key, &livekit.AnalyticsStat{Streams: []*livekit.AnalyticsStream{stream}})
}
