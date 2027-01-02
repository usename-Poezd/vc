package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"dipl/bridge/pkg/metrics"
	"github.com/pion/interceptor"
	"github.com/pion/interceptor/pkg/nack"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
)

type metricsTestSeries struct {
	direction string
	network   string
}

func metricsTestSnapshot(t *testing.T, m *metrics.Metrics) map[metricsTestSeries]uint64 {
	t.Helper()
	response := httptest.NewRecorder()
	m.ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	got := make(map[metricsTestSeries]uint64)
	for _, line := range strings.Split(response.Body.String(), "\n") {
		if !strings.HasPrefix(line, "bridge_upstream_bytes_total{") {
			continue
		}
		end := strings.IndexByte(line, '}')
		if end < 0 {
			t.Fatalf("invalid counter sample %q", line)
		}
		labels := make(map[string]string)
		for _, pair := range strings.Split(line[len("bridge_upstream_bytes_total{"):end], ",") {
			key, value, ok := strings.Cut(strings.TrimSpace(pair), "=")
			if !ok {
				t.Fatalf("invalid counter label %q", pair)
			}
			value, err := strconv.Unquote(value)
			if err != nil {
				t.Fatal(err)
			}
			labels[key] = value
		}
		if len(labels) != 2 {
			t.Fatalf("unexpected counter labels: %v", labels)
		}
		key := metricsTestSeries{labels["direction"], labels["network"]}
		if _, exists := got[key]; exists {
			t.Fatalf("duplicate counter series: %+v", key)
		}
		value, err := strconv.ParseUint(strings.TrimSpace(line[end+1:]), 10, 64)
		if err != nil {
			t.Fatalf("invalid counter sample %q: %v", line, err)
		}
		got[key] = value
	}
	return got
}

func metricsTestWant(t *testing.T, m *metrics.Metrics, nonzero map[metricsTestSeries]uint64) {
	t.Helper()
	want := make(map[metricsTestSeries]uint64, 4)
	for _, direction := range []string{"incoming", "outgoing"} {
		for _, network := range []string{"internal", "external"} {
			key := metricsTestSeries{direction, network}
			want[key] = nonzero[key]
		}
	}
	if got := metricsTestSnapshot(t, m); !reflect.DeepEqual(got, want) {
		t.Fatalf("RTP counters = %v, want %v", got, want)
	}
}

func metricsTestChain(t *testing.T, m *metrics.Metrics, network, pc string, extra ...interceptor.Factory) interceptor.Interceptor {
	t.Helper()
	return metricsTestBuild(t, append(sessionInterceptors(m, network, newFeedbackRouter()), extra...), pc)
}

func metricsTestBuild(t *testing.T, factories []interceptor.Factory, pc string) interceptor.Interceptor {
	t.Helper()
	registry := &interceptor.Registry{}
	for _, factory := range factories {
		registry.Add(factory)
	}
	chain, err := registry.Build(pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := chain.Close(); err != nil {
			t.Errorf("close interceptor: %v", err)
		}
	})
	return chain
}

func metricsTestPacket(payloadSize int) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{Version: 2, SSRC: 1001, PayloadType: 98, SequenceNumber: 42, Timestamp: 90000},
		Payload: bytes.Repeat([]byte{0xab}, payloadSize),
	}
}

func TestMetricsOutgoingCountsPlainRTPAfterSuccessfulWrite(t *testing.T) {
	writeErr := errors.New("transport write failed")
	for _, tc := range []struct {
		name       string
		payload    int
		padding    byte
		extensions bool
		result     int
		err        error
		want       uint64
	}{
		{name: "primary", payload: 100, result: 128, want: 112},
		{name: "padding only", padding: 20, result: 48, want: 32},
		{name: "RTX with original sequence number", payload: 102, result: 130, want: 114},
		{name: "positive short result is still one RTP packet", payload: 100, result: 1, want: 112},
		{name: "header extensions and CSRCs", payload: 100, padding: 7, extensions: true, result: 163, want: 147},
		{name: "zero write", payload: 100},
		{name: "failed write", payload: 100, err: writeErr},
		{name: "positive result with error", payload: 100, result: 128, err: writeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := metrics.New()
			chain := metricsTestChain(t, m, "internal", "publisher")
			packet := metricsTestPacket(tc.payload)
			packet.Padding, packet.Header.PaddingSize = tc.padding != 0, tc.padding
			if tc.extensions {
				packet.CSRC = []uint32{7, 8}
				packet.Extension, packet.ExtensionProfile = true, rtp.ExtensionProfileTwoByte
				if err := packet.SetExtension(20, bytes.Repeat([]byte{1}, 13)); err != nil {
					t.Fatal(err)
				}
			}
			attributes := interceptor.Attributes{"marker": "outgoing"}
			calls := 0
			writer := chain.BindLocalStream(&interceptor.StreamInfo{SSRC: packet.SSRC}, interceptor.RTPWriterFunc(func(header *rtp.Header, payload []byte, attrs interceptor.Attributes) (int, error) {
				calls++
				if header != &packet.Header || !bytes.Equal(payload, packet.Payload) || attrs["marker"] != "outgoing" {
					t.Error("counter changed the RTP write")
				}
				metricsTestWant(t, m, nil)
				return tc.result, tc.err
			}))
			n, err := writer.Write(&packet.Header, packet.Payload, attributes)
			if n != tc.result || !errors.Is(err, tc.err) || calls != 1 {
				t.Fatalf("Write = %d, %v; calls = %d", n, err, calls)
			}
			metricsTestWant(t, m, map[metricsTestSeries]uint64{{"outgoing", "internal"}: tc.want})
		})
	}
}

func TestMetricsIncomingCountsSuccessfulReadLengthBeforeRTXUnpacking(t *testing.T) {
	readErr := errors.New("transport read failed")
	for _, tc := range []struct {
		name    string
		payload int
		padding byte
		zero    bool
		err     error
		want    uint64
	}{
		{name: "primary", payload: 100, want: 112},
		{name: "padding only", padding: 20, want: 32},
		{name: "RTX includes original sequence number", payload: 102, want: 114},
		{name: "zero read", payload: 100, zero: true},
		{name: "failed read", payload: 100, zero: true, err: readErr},
		{name: "end of stream", payload: 100, zero: true, err: io.EOF},
		{name: "positive result with error", payload: 100, err: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := metrics.New()
			chain := metricsTestChain(t, m, "external", "subscriber")
			packet := metricsTestPacket(tc.payload)
			packet.Padding, packet.Header.PaddingSize = tc.padding != 0, tc.padding
			wire, err := packet.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			result := len(wire)
			if tc.zero {
				result = 0
			}
			calls := 0
			reader := chain.BindRemoteStream(&interceptor.StreamInfo{SSRC: packet.SSRC}, interceptor.RTPReaderFunc(func(buf []byte, attrs interceptor.Attributes) (int, interceptor.Attributes, error) {
				calls++
				if attrs["marker"] != "incoming" {
					t.Error("counter changed read attributes")
				}
				copy(buf, wire)
				metricsTestWant(t, m, nil)
				return result, interceptor.Attributes{"returned": true}, tc.err
			}))
			buf := make([]byte, 1500)
			n, attrs, err := reader.Read(buf, interceptor.Attributes{"marker": "incoming"})
			if n != result || !errors.Is(err, tc.err) || attrs["returned"] != true || calls != 1 || !bytes.Equal(buf[:len(wire)], wire) {
				t.Fatalf("Read changed result: n=%d attrs=%v err=%v calls=%d", n, attrs, err, calls)
			}
			metricsTestWant(t, m, map[metricsTestSeries]uint64{{"incoming", "external"}: tc.want})
		})
	}
}

func TestMetricsSharesBothPCsButSeparatesNetworkAndLocal(t *testing.T) {
	m := metrics.New()
	want := make(map[metricsTestSeries]uint64)
	for _, network := range []string{"local", "internal", "external"} {
		factories := sessionInterceptors(m, network, newFeedbackRouter())
		for _, pc := range []string{"publisher", "subscriber"} {
			chain := metricsTestBuild(t, factories, pc)
			info := &interceptor.StreamInfo{ID: pc, SSRC: 1001}
			packet := metricsTestPacket(100)
			wire, err := packet.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			writer := chain.BindLocalStream(info, interceptor.RTPWriterFunc(func(*rtp.Header, []byte, interceptor.Attributes) (int, error) {
				return 128, nil
			}))
			reader := chain.BindRemoteStream(info, interceptor.RTPReaderFunc(func(buf []byte, attrs interceptor.Attributes) (int, interceptor.Attributes, error) {
				return copy(buf, wire), attrs, nil
			}))
			for range 3 {
				if _, err := writer.Write(&packet.Header, packet.Payload, nil); err != nil {
					t.Fatal(err)
				}
				if _, _, err := reader.Read(make([]byte, 1500), nil); err != nil {
					t.Fatal(err)
				}
			}
			if network != "local" {
				want[metricsTestSeries{"incoming", network}] += 336
				want[metricsTestSeries{"outgoing", network}] += 336
			}
			metricsTestWant(t, m, want)
			chain.UnbindLocalStream(info)
			chain.UnbindRemoteStream(info)
			if err := chain.Close(); err != nil {
				t.Fatal(err)
			}
			metricsTestWant(t, m, want)
		}
	}
	// Closing every Room's interceptors must not reset process-wide totals.
	chain := metricsTestChain(t, m, "internal", "replacement-publisher")
	packet := metricsTestPacket(100)
	writer := chain.BindLocalStream(&interceptor.StreamInfo{SSRC: packet.SSRC}, interceptor.RTPWriterFunc(func(*rtp.Header, []byte, interceptor.Attributes) (int, error) {
		return 128, nil
	}))
	if _, err := writer.Write(&packet.Header, packet.Payload, nil); err != nil {
		t.Fatal(err)
	}
	want[metricsTestSeries{"outgoing", "internal"}] += 112
	metricsTestWant(t, m, want)
}

func TestMetricsConcurrentPCReadsAndWrites(t *testing.T) {
	m := metrics.New()
	var workers sync.WaitGroup
	for _, network := range []string{"internal", "external"} {
		factories := sessionInterceptors(m, network, newFeedbackRouter())
		for _, pc := range []string{"publisher", "subscriber"} {
			chain := metricsTestBuild(t, factories, pc)
			packet := metricsTestPacket(100)
			writer := chain.BindLocalStream(&interceptor.StreamInfo{SSRC: packet.SSRC}, interceptor.RTPWriterFunc(func(*rtp.Header, []byte, interceptor.Attributes) (int, error) {
				return 128, nil
			}))
			reader := chain.BindRemoteStream(&interceptor.StreamInfo{SSRC: packet.SSRC}, interceptor.RTPReaderFunc(func([]byte, interceptor.Attributes) (int, interceptor.Attributes, error) {
				return 114, nil, nil
			}))
			workers.Go(func() {
				for range 100 {
					if _, err := writer.Write(&packet.Header, packet.Payload, nil); err != nil {
						t.Error(err)
					}
				}
			})
			workers.Go(func() {
				buf := make([]byte, 1500)
				for range 100 {
					if _, _, err := reader.Read(buf, nil); err != nil {
						t.Error(err)
					}
				}
			})
		}
	}
	workers.Wait()
	metricsTestWant(t, m, map[metricsTestSeries]uint64{
		{"incoming", "internal"}: 22800, {"incoming", "external"}: 22800,
		{"outgoing", "internal"}: 22400, {"outgoing", "external"}: 22400,
	})
}

func TestMetricsIgnoresRTCP(t *testing.T) {
	for _, network := range []string{"local", "internal", "external"} {
		for _, pc := range []string{"publisher", "subscriber"} {
			t.Run(network+"/"+pc, func(t *testing.T) {
				m := metrics.New()
				chain := metricsTestChain(t, m, network, pc)
				packets := []rtcp.Packet{
					&rtcp.PictureLossIndication{SenderSSRC: 99, MediaSSRC: 1001},
					&rtcp.ReceiverReport{SSRC: 99},
				}
				wire, err := rtcp.Marshal(packets)
				if err != nil {
					t.Fatal(err)
				}
				writer := chain.BindRTCPWriter(interceptor.RTCPWriterFunc(func(got []rtcp.Packet, attrs interceptor.Attributes) (int, error) {
					if !reflect.DeepEqual(got, packets) || attrs["marker"] != "RTCP" {
						t.Error("counter changed RTCP write")
					}
					return len(wire), nil
				}))
				if n, err := writer.Write(packets, interceptor.Attributes{"marker": "RTCP"}); n != len(wire) || err != nil {
					t.Fatalf("RTCP Write = %d, %v", n, err)
				}
				reader := chain.BindRTCPReader(interceptor.RTCPReaderFunc(func(buf []byte, attrs interceptor.Attributes) (int, interceptor.Attributes, error) {
					return copy(buf, wire), attrs, nil
				}))
				buf := make([]byte, 1500)
				if n, attrs, err := reader.Read(buf, interceptor.Attributes{"marker": "RTCP"}); n != len(wire) || err != nil || attrs["marker"] != "RTCP" || !bytes.Equal(buf[:n], wire) {
					t.Fatalf("RTCP Read = %d, %v, %v", n, attrs, err)
				}
				metricsTestWant(t, m, nil)
			})
		}
	}
}

func TestMetricsCountsRealNACKResponderRetransmissions(t *testing.T) {
	for _, network := range []string{"internal", "external"} {
		for _, pc := range []string{"publisher", "subscriber"} {
			for _, rtx := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/RTX=%t", network, pc, rtx), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						m := metrics.New()
						responder, err := nack.NewResponderInterceptor()
						if err != nil {
							t.Fatal(err)
						}
						// SDK appends its default NACK responder after our factories.
						// Retransmissions use the writer captured inside that responder,
						// so a counter registered after it would miss every retry.
						chain := metricsTestChain(t, m, network, pc, responder)
						info := &interceptor.StreamInfo{
							SSRC: 1001, PayloadType: 98,
							RTCPFeedback: []interceptor.RTCPFeedback{{Type: "nack"}},
						}
						if rtx {
							info.SSRCRetransmission, info.PayloadTypeRetransmission = 1002, 99
						}
						written := make(chan []byte, 4)
						writer := chain.BindLocalStream(info, interceptor.RTPWriterFunc(func(header *rtp.Header, payload []byte, _ interceptor.Attributes) (int, error) {
							wire, err := (&rtp.Packet{Header: *header, Payload: payload}).Marshal()
							if err != nil {
								return 0, err
							}
							written <- wire
							return len(wire) + 16, nil // A transport may report SRTP overhead.
						}))
						packet := metricsTestPacket(100)
						if n, err := writer.Write(&packet.Header, packet.Payload, nil); n != 128 || err != nil {
							t.Fatalf("primary Write = %d, %v", n, err)
						}
						primary := <-written
						if len(primary) != 112 {
							t.Fatalf("primary length = %d", len(primary))
						}
						key := metricsTestSeries{"outgoing", network}
						want := map[metricsTestSeries]uint64{key: 112}
						metricsTestWant(t, m, want)
						for i, sequence := range []uint16{packet.SequenceNumber, packet.SequenceNumber, packet.SequenceNumber + 1} {
							if i == 1 {
								// Pion suppresses repeat NACKs for RTT + 5 ms (no RTT samples here).
								time.Sleep(10 * time.Millisecond)
							}
							nackWire, err := rtcp.Marshal([]rtcp.Packet{&rtcp.TransportLayerNack{
								SenderSSRC: 2001, MediaSSRC: info.SSRC,
								Nacks: []rtcp.NackPair{{PacketID: sequence}},
							}})
							if err != nil {
								t.Fatal(err)
							}
							reader := chain.BindRTCPReader(interceptor.RTCPReaderFunc(func(buf []byte, attrs interceptor.Attributes) (int, interceptor.Attributes, error) {
								return copy(buf, nackWire), attrs, nil
							}))
							if _, _, err := reader.Read(make([]byte, 1500), nil); err != nil {
								t.Fatal(err)
							}
							synctest.Wait()
							if sequence != packet.SequenceNumber {
								select {
								case <-written:
									t.Fatal("NACK for a missing sequence wrote an RTP packet")
								default:
								}
								metricsTestWant(t, m, want)
								continue
							}
							var retry []byte
							select {
							case retry = <-written:
							default:
								t.Fatal("NACK responder did not retransmit the cached packet")
							}
							decoded := &rtp.Packet{}
							if err := decoded.Unmarshal(retry); err != nil {
								t.Fatal(err)
							}
							if rtx {
								if len(retry) != 114 || decoded.SSRC != 1002 || decoded.PayloadType != 99 || len(decoded.Payload) != 102 || binary.BigEndian.Uint16(decoded.Payload[:2]) != packet.SequenceNumber || !bytes.Equal(decoded.Payload[2:], packet.Payload) {
									t.Fatalf("invalid RTX packet: %+v", decoded)
								}
								want[key] += 114
							} else {
								if !bytes.Equal(retry, primary) {
									t.Fatal("non-RTX retransmission changed the original packet")
								}
								want[key] += 112
							}
							metricsTestWant(t, m, want)
							select {
							case <-written:
								t.Fatal("one NACK retransmitted more than one packet")
							default:
							}
						}
						chain.UnbindLocalStream(info)
						if err := chain.Close(); err != nil {
							t.Fatal(err)
						}
						metricsTestWant(t, m, want)
					})
				})
			}
		}
	}
}
