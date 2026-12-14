package transport

import (
	"math/rand"
	"testing"
)

func TestInFlowMaybeAdjustRespectsExistingDelta(t *testing.T) {
	t.Run("partial_read_then_second_maybeAdjust_does_not_desync", func(t *testing.T) {
		f := &inFlow{limit: 65535}
		senderWin := int64(f.limit)

		// First read requests 100,000 bytes (> limit=65535).
		if wu := f.maybeAdjust(100000); wu > 0 {
			senderWin += int64(wu)
		}

		// Peer sends 60,000 bytes and application reads them, leaving delta = 40,000.
		if err := f.onData(60000); err != nil {
			t.Fatalf("onData(60000): %v", err)
		}
		senderWin -= 60000
		if wu := f.onRead(60000); wu > 0 {
			senderWin += int64(wu)
		}

		// Second read requests 100,000 bytes while delta = 40,000 is still active.
		if wu := f.maybeAdjust(100000); wu > 0 {
			senderWin += int64(wu)
		}

		// Sender must be able to legally transmit its entire advertised window
		// without receiver rejecting it with a flow control error!
		if senderWin > int64(maxWindowSize) {
			t.Fatalf("sender window overflowed HTTP/2 maxWindowSize: %d > %d", senderWin, maxWindowSize)
		}
		if err := f.onData(uint32(senderWin)); err != nil {
			t.Fatalf("receiver rejected legal sender data matching advertised window (%d bytes): %v", senderWin, err)
		}
	})

	t.Run("repeated_large_maybeAdjust_never_overflows_maxWindowSize", func(t *testing.T) {
		f := &inFlow{limit: 65535}
		senderWin := int64(f.limit)

		if wu := f.maybeAdjust(maxWindowSize); wu > 0 {
			senderWin += int64(wu)
		}
		if wu := f.maybeAdjust(maxWindowSize); wu > 0 {
			senderWin += int64(wu)
		}
		if senderWin > int64(maxWindowSize) {
			t.Fatalf("sender window overflowed HTTP/2 maxWindowSize (2^31-1): got %d > %d", senderWin, maxWindowSize)
		}
	})

	t.Run("randomized_model_check", func(t *testing.T) {
		rng := rand.New(rand.NewSource(42))
		f := &inFlow{limit: 65535}
		senderWin := int64(f.limit)
		var buffered uint32

		for step := 0; step < 5000; step++ {
			switch rng.Intn(3) {
			case 0: // maybeAdjust
				req := uint32(1 + rng.Intn(300000))
				if rng.Intn(20) == 0 {
					req = maxWindowSize
				}
				if wu := f.maybeAdjust(req); wu > 0 {
					senderWin += int64(wu)
				}
			case 1: // sender sends some data within senderWin
				if senderWin > 0 {
					maxSend := senderWin
					if maxSend > 100000 {
						maxSend = 100000
					}
					n := uint32(1 + rng.Int63n(maxSend))
					if err := f.onData(n); err != nil {
						t.Fatalf("step %d: onData(%d) failed with senderWin=%d: %v", step, n, senderWin, err)
					}
					senderWin -= int64(n)
					buffered += n
				}
			case 2: // application reads buffered data
				if buffered > 0 {
					n := uint32(1 + rng.Intn(int(buffered)))
					if wu := f.onRead(n); wu > 0 {
						senderWin += int64(wu)
					}
					buffered -= n
				}
			}
			if senderWin > int64(maxWindowSize) {
				t.Fatalf("step %d: senderWin %d exceeded maxWindowSize %d", step, senderWin, maxWindowSize)
			}
		}
	})
}
