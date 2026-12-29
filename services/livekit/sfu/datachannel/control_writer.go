package datachannel

import (
	"io"
	"time"
)

// WriteControl never waits behind a slow media/data writer and never retries a
// deadline. The caller must close the affected control transport on any error:
// room transitions may not be silently dropped.
func (w *DataChannelWriter[T]) WriteControl(p []byte, maxBufferedAmount uint64) error {
	if !w.writeMu.TryLock() {
		return ErrDataChannelBufferFull
	}
	defer w.writeMu.Unlock()
	if w.bufferGetter.BufferedAmount()+uint64(len(p)) > maxBufferedAmount {
		return ErrDataChannelBufferFull
	}
	if err := w.rawDC.SetWriteDeadline(time.Now().Add(singleWriteTimeout)); err != nil {
		return err
	}
	n, err := w.rawDC.Write(p)
	if err == nil && n != len(p) {
		return io.ErrShortWrite
	}
	return err
}
