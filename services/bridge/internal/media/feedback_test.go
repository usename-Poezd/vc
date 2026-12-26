package media

import (
	"bytes"
	"io"
	"testing"

	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
)

func TestFeedbackRoutesPLIAndFIRToTheirOriginalSpeakers(t *testing.T) {
	router := &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
	first, second := &localTrack{}, &localTrack{}
	firstPLI, secondPLI := 0, 0
	router.add(100, first, func() { firstPLI++ })
	router.add(200, second, func() { secondPLI++ })
	router.route([]rtcp.Packet{
		&rtcp.PictureLossIndication{MediaSSRC: 100},
		&rtcp.PictureLossIndication{MediaSSRC: 999},
		&rtcp.FullIntraRequest{FIR: []rtcp.FIREntry{{SSRC: 200}}},
		&rtcp.TransportLayerNack{MediaSSRC: 100},
	})
	if firstPLI != 1 || secondPLI != 1 {
		t.Fatalf("keyframe requests crossed speakers: first=%d, second=%d", firstPLI, secondPLI)
	}
	router.remove(100, first)
	router.route([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: 100}})
	if firstPLI != 1 {
		t.Fatal("unpublished track still received keyframe requests")
	}
	// Поздний cleanup старого трека не удаляет нового владельца того же SSRC.
	router.add(100, second, func() { secondPLI++ })
	router.remove(100, first)
	router.route([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: 100}})
	if secondPLI != 2 {
		t.Fatal("late cleanup removed a reused transport SSRC")
	}
}

func TestFeedbackInterceptorObservesWithoutConsumingSDKRTCP(t *testing.T) {
	router := &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
	requests := 0
	router.add(100, &localTrack{}, func() { requests++ })
	packets := []rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: 100}, &rtcp.ReceiverReport{SSRC: 22}}
	wire, err := rtcp.Marshal(packets)
	if err != nil {
		t.Fatal(err)
	}
	factoryResult, err := router.NewInterceptor("edge")
	if err != nil {
		t.Fatal(err)
	}
	reader := factoryResult.BindRTCPReader(interceptor.RTCPReaderFunc(func(buf []byte, attributes interceptor.Attributes) (int, interceptor.Attributes, error) {
		return copy(buf, wire), attributes, nil
	}))
	buf := make([]byte, 1500)
	n, _, err := reader.Read(buf, nil)
	if err != nil || n != len(wire) || !bytes.Equal(buf[:n], wire) || requests != 1 {
		t.Fatal("interceptor consumed or modified SDK RTCP")
	}
	decoded, err := rtcp.Unmarshal(buf[:n])
	if err != nil || len(decoded) != 2 {
		t.Fatal("NACK/report interceptors no longer receive the original RTCP compound packet")
	}
}

func TestFeedbackInterceptorReturnsReadErrorsWithoutRoutingStaleBytes(t *testing.T) {
	router := &feedbackRouter{targets: make(map[uint32]feedbackTarget)}
	requests := 0
	router.add(100, &localTrack{}, func() { requests++ })
	wire, err := rtcp.Marshal([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: 100}})
	if err != nil {
		t.Fatal(err)
	}
	reader := (&feedbackInterceptor{router: router}).BindRTCPReader(interceptor.RTCPReaderFunc(func(buf []byte, attributes interceptor.Attributes) (int, interceptor.Attributes, error) {
		return 0, attributes, io.EOF
	}))
	if n, _, err := reader.Read(wire, nil); n != 0 || err != io.EOF || requests != 0 {
		t.Fatal("failed RTCP read dispatched stale feedback or hid EOF")
	}
}
