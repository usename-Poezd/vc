package storage

import (
	"context"
	"errors"
	"os"
	"testing"
)

func TestPartBoundaries(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "raw")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if err := f.Truncate(partSize + 1); err != nil {
		t.Fatal(err)
	}

	closed := make(chan struct{})
	n, err := nextPart(t.Context(), f, 0, closed)
	if err != nil || n != partSize {
		t.Fatalf("размер первой части %d: %v", n, err)
	}

	// До закрытия остаток не является последней частью и его нельзя отправлять.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := nextPart(ctx, f, n, closed); !errors.Is(err, context.Canceled) {
		t.Fatal("незавершённый хвост отправлен во время остановки")
	}

	close(closed)
	tail, err := nextPart(t.Context(), f, n, closed)
	if err != nil || tail != 1 {
		t.Fatalf("потерян последний байт: %d, %v", tail, err)
	}
	if extra, err := nextPart(t.Context(), f, n+tail, closed); err != nil || extra != 0 {
		t.Fatal("после конца файла осталась лишняя часть")
	}
}
