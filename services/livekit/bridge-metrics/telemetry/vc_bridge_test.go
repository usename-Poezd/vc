package telemetry

import (
	"context"
	"testing"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/livekit"
)

func vcBarrier(t *testing.T, svc *telemetryService) {
	t.Helper()
	done := make(chan struct{})
	svc.enqueue(func() { close(done) })
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		t.Fatal("telemetry queue did not reach barrier")
	}
}

func vcSnapshot(t *testing.T) map[string]uint64 {
	t.Helper()
	require.NoError(t, prometheus.Init("test", livekit.NodeType_SERVER))
	families, err := promclient.DefaultGatherer.Gather()
	require.NoError(t, err)
	return vcFamilySnapshot(t, families)
}

func vcFamilySnapshot(t *testing.T, families []*dto.MetricFamily) map[string]uint64 {
	t.Helper()
	values := map[string]uint64{
		"incoming": 0, "outgoing": 0,
		"incoming:local": 0, "outgoing:local": 0,
		"incoming:internal": 0, "outgoing:internal": 0,
		"incoming:external": 0, "outgoing:external": 0,
	}
	foundPackets, foundBridge := false, false
	for _, family := range families {
		if family.GetName() != "livekit_packet_bytes" && family.GetName() != "vc_bridge_bytes_total" {
			continue
		}
		seen := make(map[string]bool)
		for _, metric := range family.Metric {
			var direction, transmission, network string
			for _, label := range metric.Label {
				switch label.GetName() {
				case "direction":
					direction = label.GetValue()
				case "transmission":
					transmission = label.GetValue()
				case "network":
					network = label.GetValue()
				}
			}
			require.Contains(t, []string{"incoming", "outgoing"}, direction)
			require.NotNil(t, metric.Counter)
			value := metric.GetCounter().GetValue()
			require.GreaterOrEqual(t, value, float64(0))
			require.Equal(t, float64(uint64(value)), value, "byte counter must be integral")
			if family.GetName() == "livekit_packet_bytes" {
				foundPackets = true
				require.Contains(t, []string{"initial", "retransmit"}, transmission)
				values[direction] += uint64(value)
			} else {
				foundBridge = true
				require.Contains(t, []string{"local", "internal", "external"}, network)
				key := direction + ":" + network
				require.False(t, seen[key], "duplicate Bridge series %s", key)
				seen[key] = true
				values[key] = uint64(value)
			}
		}
		if family.GetName() == "vc_bridge_bytes_total" {
			require.Len(t, seen, 6, "all Bridge series must exist before traffic")
		}
	}
	require.True(t, foundPackets, "packet byte family is missing")
	require.True(t, foundBridge, "Bridge byte family is missing")
	return values
}

func vcService(t *testing.T) *telemetryService {
	t.Helper()
	require.NoError(t, prometheus.Init("test", livekit.NodeType_SERVER))
	svc := NewTelemetryService(nil, NullAnalyticService{}).(*telemetryService)
	t.Cleanup(svc.Stop)
	return svc
}

func vcDelta(t *testing.T, before, after, want map[string]uint64) {
	t.Helper()
	for key, baseline := range before {
		require.GreaterOrEqual(t, after[key], baseline, "counter regressed: %s", key)
		require.Equal(t, want[key], after[key]-baseline, "byte delta: %s", key)
	}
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

func vcVideoKey(country string, direction livekit.StreamType, participant livekit.ParticipantID, network string) StatsKey {
	return StatsKeyForTrack(country, direction, participant, "TR_bridge_video", livekit.TrackSource_CAMERA, livekit.TrackType_VIDEO).
		WithBridgeBytes(prometheus.BridgeBytesFor(network))
}

func TestVCBridgeNumericContract(t *testing.T) {
	svc := vcService(t)
	before := vcSnapshot(t)
	for _, report := range []struct {
		participant livekit.ParticipantID
		country     string
		network     string
		primary     uint64
		padding     uint64
		retransmit  uint64
	}{
		{"PA_client", "US", "", 900, 80, 20},
		{"PA_local", "DE", "local", 200, 0, 0},
		{"PA_internal", "US", "internal", 400, 50, 50},
		{"PA_external", "DE", "external", 250, 0, 50},
	} {
		svc.TrackStats("RM_numeric", "numeric", vcVideoKey(report.country, livekit.StreamType_DOWNSTREAM, report.participant, report.network), vcStat(report.primary, report.padding, report.retransmit))
	}
	vcBarrier(t, svc)
	after := vcSnapshot(t)
	vcDelta(t, before, after, map[string]uint64{
		"outgoing": 2000, "outgoing:local": 200, "outgoing:internal": 500, "outgoing:external": 300,
	})
	wan := after["outgoing"] - before["outgoing"] - (after["outgoing:local"] - before["outgoing:local"]) - (after["outgoing:internal"] - before["outgoing:internal"])
	require.Equal(t, uint64(1300), wan)

	// RX retransmissions are already included in the initial byte count.
	svc.TrackStats("RM_numeric", "numeric", vcVideoKey("DE", livekit.StreamType_UPSTREAM, "PA_internal", "internal"), vcStat(400, 50, 50))
	vcBarrier(t, svc)
	received := vcSnapshot(t)
	vcDelta(t, after, received, map[string]uint64{"incoming": 500, "incoming:internal": 500})

	// Both recipients receive the Bridge's track, but neither connection is a Bridge.
	for _, recipient := range []livekit.ParticipantID{"PA_viewer_one", "PA_viewer_two"} {
		svc.TrackStats("RM_numeric", "numeric", vcVideoKey("US", livekit.StreamType_DOWNSTREAM, recipient, ""), vcStat(400, 50, 50))
	}
	vcBarrier(t, svc)
	vcDelta(t, received, vcSnapshot(t), map[string]uint64{"outgoing": 1000})
}

func TestVCBridgeMultipleStreamsAndZeroReport(t *testing.T) {
	svc := vcService(t)
	before := vcSnapshot(t)
	for _, direction := range []livekit.StreamType{livekit.StreamType_UPSTREAM, livekit.StreamType_DOWNSTREAM} {
		stat := &livekit.AnalyticsStat{Streams: []*livekit.AnalyticsStream{
			vcStat(11, 2, 3).Streams[0],
			vcStat(17, 5, 7).Streams[0],
		}}
		svc.TrackStats("RM_streams", "streams", vcVideoKey("US", direction, "PA_streams", "internal"), stat)
	}
	vcBarrier(t, svc)
	after := vcSnapshot(t)
	vcDelta(t, before, after, map[string]uint64{
		"incoming": 45, "outgoing": 45, "incoming:internal": 45, "outgoing:internal": 45,
	})
	for _, direction := range []livekit.StreamType{livekit.StreamType_UPSTREAM, livekit.StreamType_DOWNSTREAM} {
		key := vcVideoKey("DE", direction, "PA_streams", "internal")
		svc.TrackStats("RM_streams", "streams", key, &livekit.AnalyticsStat{})
		svc.TrackStats("RM_streams", "streams", key, vcStat(0, 0, 0))
	}
	vcBarrier(t, svc)
	vcDelta(t, after, vcSnapshot(t), nil)
}

func TestVCBridgeDataStatsWithoutWorker(t *testing.T) {
	svc := vcService(t)
	before := vcSnapshot(t)
	for _, direction := range []livekit.StreamType{livekit.StreamType_UPSTREAM, livekit.StreamType_DOWNSTREAM} {
		for _, data := range []struct {
			track livekit.TrackID
			bytes uint64
		}{
			{"", 41}, // DataChannel
			{"DT_payload", 59},
		} {
			key := StatsKeyForData("DE", direction, "PA_no_worker", data.track)
			for _, network := range []string{"local", "internal", "external"} {
				svc.TrackStats("RM_data", "data", key.WithBridgeBytes(prometheus.BridgeBytesFor(network)), vcStat(data.bytes, 0, 0))
			}
			// WithBridgeBytes must not attach a class to the original key.
			svc.TrackStats("RM_data", "data", key, vcStat(data.bytes, 0, 0))
		}
	}
	vcBarrier(t, svc)
	_, found := svc.getWorker("RM_data", "PA_no_worker")
	require.False(t, found)
	vcDelta(t, before, vcSnapshot(t), map[string]uint64{
		"incoming": 400, "outgoing": 400,
		"incoming:local": 100, "outgoing:local": 100,
		"incoming:internal": 100, "outgoing:internal": 100,
		"incoming:external": 100, "outgoing:external": 100,
	})
}

func TestVCBridgeSessionChurn(t *testing.T) {
	svc := vcService(t)
	ctx := context.Background()
	before := vcSnapshot(t)
	roomOne := &livekit.Room{Sid: "RM_churn_one", Name: "churn-one"}
	roomTwo := &livekit.Room{Sid: "RM_churn_two", Name: "churn-two"}
	local := &livekit.ParticipantInfo{Sid: "PA_churn_local", Identity: "bridge:shared"}
	internal := &livekit.ParticipantInfo{Sid: "PA_churn_internal", Identity: local.Identity}
	external := &livekit.ParticipantInfo{Sid: "PA_churn_external", Identity: local.Identity}
	localGuard, internalGuard, externalGuard := &ReferenceGuard{}, &ReferenceGuard{}, &ReferenceGuard{}
	localKey := vcVideoKey("US", livekit.StreamType_DOWNSTREAM, livekit.ParticipantID(local.Sid), "local")
	internalKey := vcVideoKey("DE", livekit.StreamType_UPSTREAM, livekit.ParticipantID(internal.Sid), "internal")
	externalKey := vcVideoKey("US", livekit.StreamType_DOWNSTREAM, livekit.ParticipantID(external.Sid), "external")
	report := func(room *livekit.Room, key StatsKey, bytes uint64) {
		svc.TrackStats(livekit.RoomID(room.Sid), livekit.RoomName(room.Name), key, vcStat(bytes, 0, 0))
	}

	// Join telemetry can lag the first media report in both rooms.
	report(roomOne, localKey, 7)
	report(roomTwo, internalKey, 11)
	vcBarrier(t, svc)
	vcDelta(t, before, vcSnapshot(t), map[string]uint64{
		"outgoing": 7, "outgoing:local": 7, "incoming": 11, "incoming:internal": 11,
	})
	svc.ParticipantJoined(ctx, roomOne, local, nil, nil, false, localGuard)
	svc.ParticipantJoined(ctx, roomTwo, internal, nil, nil, false, internalGuard)
	report(roomOne, localKey, 13)
	report(roomTwo, internalKey, 17)
	vcBarrier(t, svc)
	localWorker, found := svc.getWorker(livekit.RoomID(roomOne.Sid), livekit.ParticipantID(local.Sid))
	require.True(t, found)
	internalWorker, found := svc.getWorker(livekit.RoomID(roomTwo.Sid), livekit.ParticipantID(internal.Sid))
	require.True(t, found)
	vcDelta(t, before, vcSnapshot(t), map[string]uint64{
		"outgoing": 20, "outgoing:local": 20, "incoming": 28, "incoming:internal": 28,
	})

	svc.ParticipantLeft(ctx, roomOne, local, false, localGuard)
	svc.ParticipantLeft(ctx, roomTwo, internal, false, internalGuard)
	// The same identity rejoins with a new SID and a different signed class.
	svc.ParticipantJoined(ctx, roomOne, external, nil, nil, false, externalGuard)
	report(roomOne, localKey, 19)
	report(roomTwo, internalKey, 23)
	report(roomOne, externalKey, 37)
	vcBarrier(t, svc)
	vcDelta(t, before, vcSnapshot(t), map[string]uint64{
		"outgoing": 76, "outgoing:local": 39, "outgoing:external": 37,
		"incoming": 51, "incoming:internal": 51,
	})

	// Age closed workers without waiting for the production cleanup interval.
	for _, worker := range []*StatsWorker{localWorker, internalWorker} {
		worker.lock.Lock()
		closedAt := worker.closedAt
		if !closedAt.IsZero() {
			worker.closedAt = time.Now().Add(-workerCleanupWait - time.Second)
		}
		worker.lock.Unlock()
		require.False(t, closedAt.IsZero(), "ParticipantLeft must close its worker")
	}
	svc.FlushStats()
	_, found = svc.getWorker(livekit.RoomID(roomOne.Sid), livekit.ParticipantID(local.Sid))
	require.False(t, found)
	_, found = svc.getWorker(livekit.RoomID(roomTwo.Sid), livekit.ParticipantID(internal.Sid))
	require.False(t, found)

	// Reports retain their session's counters even after cleanup and a new Join.
	report(roomOne, localKey, 29)
	report(roomTwo, internalKey, 31)
	vcBarrier(t, svc)
	vcDelta(t, before, vcSnapshot(t), map[string]uint64{
		"outgoing": 105, "outgoing:local": 68, "outgoing:external": 37,
		"incoming": 82, "incoming:internal": 82,
	})
	svc.ParticipantLeft(ctx, roomOne, external, false, externalGuard)
	vcBarrier(t, svc)
}
