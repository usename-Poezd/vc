package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime/metrics"

	"github.com/go-logr/logr"
	"github.com/livekit/protocol/logger"
	lk "github.com/livekit/server-sdk-go/v2"
)

// Keep the generator and all client decoders out of media CPU, RSS and heap
// measurements. The same worker survives Bridge restarts.
type mediaProcess struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out *json.Decoder
}

type mediaStats struct{ Allocated uint64 }

func startMedia(ctx context.Context, o options) (*mediaProcess, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, exe, append(os.Args[1:], "-meeting", o.meeting)...)
	cmd.Env = append(os.Environ(), "TOP5_PROBE_MEDIA=1")
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &mediaProcess{cmd, in, json.NewDecoder(out)}, nil
}

func (m *mediaProcess) call(op string) (mediaStats, error) {
	var s mediaStats
	if _, err := fmt.Fprintln(m.in, op); err != nil {
		return s, err
	}
	err := m.out.Decode(&s)
	return s, err
}

func (m *mediaProcess) close() {
	_ = m.in.Close()
	_ = m.cmd.Wait()
}

func runMedia(parent context.Context, o options) error {
	ctx, cancel := context.WithCancel(parent)
	p := &probe{o: o, ctx: ctx, cancel: cancel, failure: make(chan error, 1)}
	defer p.close()
	lk.SetLogger(logger.LogRLogger(logr.Discard()))
	in := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	for in.Scan() {
		select {
		case err := <-p.failure:
			return err
		default:
		}
		switch in.Text() {
		case "start":
			if err := p.startBridge(); err != nil {
				return err
			}
			if err := p.waitBridge(); err != nil {
				return err
			}
		case "stop":
			if err := p.stopBridge(); err != nil {
				return err
			}
		case "stats":
		default:
			return fmt.Errorf("invalid media command %q", in.Text())
		}
		samples := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
		metrics.Read(samples)
		if err := out.Encode(mediaStats{Allocated: samples[0].Value.Uint64()}); err != nil {
			return err
		}
	}
	return in.Err()
}
