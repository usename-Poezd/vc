package telemetry

import (
	"testing"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/livekit"
)

func vcBarrier(t *testing.T, svc *telemetryService) {
	t.Helper()
	done := make(chan struct{})
	svc.enqueue(func() { close(done) })
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("telemetry queue did not reach barrier")
	}
}

func vcService(t *testing.T) *telemetryService {
	t.Helper()
	require.NoError(t, prometheus.Init("test", livekit.NodeType_SERVER))
	svc := NewTelemetryService(nil, NullAnalyticService{}).(*telemetryService)
	t.Cleanup(svc.Stop)
	return svc
}

func vcSnapshot(t *testing.T) map[string]uint64 {
	t.Helper()
	families, err := promclient.DefaultGatherer.Gather()
	require.NoError(t, err)
	values := make(map[string]uint64)
	for _, family := range families {
		if family.GetName() != "livekit_packet_bytes" && family.GetName() != "vc_bridge_bytes_total" {
			continue
		}
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			values[labels["direction"]+"/"+labels["transmission"]+labels["network"]] += uint64(metric.GetCounter().GetValue())
		}
	}
	return values
}

func vcDelta(t *testing.T, before, after, want map[string]uint64) {
	t.Helper()
	delta := make(map[string]uint64)
	for key, value := range after {
		if value != before[key] {
			delta[key] = value - before[key]
		}
	}
	require.Equal(t, want, delta, "byte counter deltas")
}

func vcStat(primary, padding, retransmit uint64) *livekit.AnalyticsStat {
	stream := &livekit.AnalyticsStream{
		PrimaryBytes: primary, PaddingBytes: padding, RetransmitBytes: retransmit,
	}
	if primary != 0 {
		stream.PrimaryPackets = 1
	}
	if padding != 0 {
		stream.PaddingPackets = 1
	}
	if retransmit != 0 {
		stream.RetransmitPackets = 1
	}
	return &livekit.AnalyticsStat{Streams: []*livekit.AnalyticsStream{stream}}
}

func vcVideoKey(direction livekit.StreamType, participant livekit.ParticipantID, network string) StatsKey {
	return StatsKeyForTrack("DE", direction, participant, "TR_bridge_video", livekit.TrackSource_CAMERA, livekit.TrackType_VIDEO).
		WithBridgeBytes(prometheus.BridgeBytesFor(network))
}

func TestVCBridgeReportAccounting(t *testing.T) {
	svc := vcService(t)
	before := vcSnapshot(t)
	for _, direction := range []livekit.StreamType{livekit.StreamType_UPSTREAM, livekit.StreamType_DOWNSTREAM} {
		for _, report := range []struct {
			network string
			stat    *livekit.AnalyticsStat
		}{
			{"", vcStat(900, 80, 20)},
			{"local", &livekit.AnalyticsStat{Streams: []*livekit.AnalyticsStream{
				vcStat(11, 2, 3).Streams[0], vcStat(17, 5, 7).Streams[0],
			}}},
			{"internal", vcStat(400, 50, 50)},
			{"external", vcStat(250, 0, 50)},
			{"internal", &livekit.AnalyticsStat{}},
			{"internal", vcStat(0, 0, 0)},
		} {
			svc.TrackStats("RM_reports", "reports", vcVideoKey(direction, "PA_no_worker", report.network), report.stat)
		}
		// DataChannel and data tracks work without an analytics worker. Attaching
		// Bridge counters to a copy must not classify the original recipient key.
		for _, data := range []struct {
			track livekit.TrackID
			bytes uint64
		}{{"", 41}, {"DT_payload", 59}} {
			key := StatsKeyForData("DE", direction, "PA_no_worker", data.track)
			svc.TrackStats("RM_reports", "reports", key.WithBridgeBytes(prometheus.BridgeBytesFor("local")), vcStat(data.bytes, 0, 0))
			svc.TrackStats("RM_reports", "reports", key, vcStat(data.bytes, 0, 0))
		}
	}
	vcBarrier(t, svc)
	// Upstream RTX belongs to initial bytes; downstream RTX is separate.
	vcDelta(t, before, vcSnapshot(t), map[string]uint64{
		"incoming/initial": 2045, "outgoing/initial": 1915, "outgoing/retransmit": 130,
		"incoming/local": 145, "incoming/internal": 500, "incoming/external": 300,
		"outgoing/local": 145, "outgoing/internal": 500, "outgoing/external": 300,
	})
}

func TestVCBridgeSessionChurn(t *testing.T) {
	svc := vcService(t)
	before := vcSnapshot(t)
	room := &livekit.Room{Sid: "RM_churn", Name: "churn"}
	old := &livekit.ParticipantInfo{Sid: "PA_old", Identity: "bridge:shared"}
	next := &livekit.ParticipantInfo{Sid: "PA_next", Identity: old.Identity}
	oldGuard, nextGuard := &ReferenceGuard{}, &ReferenceGuard{}
	oldKey := vcVideoKey(livekit.StreamType_DOWNSTREAM, livekit.ParticipantID(old.Sid), "local")
	nextKey := vcVideoKey(livekit.StreamType_DOWNSTREAM, livekit.ParticipantID(next.Sid), "external")
	report := func(key StatsKey, bytes uint64) {
		svc.TrackStats(livekit.RoomID(room.Sid), livekit.RoomName(room.Name), key, vcStat(bytes, 0, 0))
	}

	report(oldKey, 7) // Media may arrive before join telemetry.
	svc.ParticipantJoined(t.Context(), room, old, nil, nil, false, oldGuard)
	report(oldKey, 13)
	vcBarrier(t, svc)
	worker, found := svc.getWorker(livekit.RoomID(room.Sid), livekit.ParticipantID(old.Sid))
	require.True(t, found)
	svc.ParticipantLeft(t.Context(), room, old, false, oldGuard)
	svc.ParticipantJoined(t.Context(), room, next, nil, nil, false, nextGuard)
	report(oldKey, 19)
	report(nextKey, 37)
	vcBarrier(t, svc)

	worker.lock.Lock()
	closedAt := worker.closedAt
	worker.closedAt = time.Now().Add(-workerCleanupWait - time.Second)
	worker.lock.Unlock()
	require.False(t, closedAt.IsZero())
	svc.FlushStats()
	_, found = svc.getWorker(livekit.RoomID(room.Sid), livekit.ParticipantID(old.Sid))
	require.False(t, found)
	report(oldKey, 29) // A final report retains the old session's class after cleanup.
	svc.ParticipantLeft(t.Context(), room, next, false, nextGuard)
	vcBarrier(t, svc)
	vcDelta(t, before, vcSnapshot(t), map[string]uint64{
		"outgoing/initial": 105, "outgoing/local": 68, "outgoing/external": 37,
	})
}
