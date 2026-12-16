package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
	"runtime"
)

// --- Test Helpers ---

func sendPut(conn net.Conn, key, value string) error {
	req := make([]byte, 10+len(key)+len(value))
	req[0] = magicByte
	req[1] = opPut
	binary.BigEndian.PutUint32(req[2:6], uint32(len(key)))
	binary.BigEndian.PutUint32(req[6:10], uint32(len(value)))
	copy(req[10:], key)
	copy(req[10+len(key):], value)
	_, err := conn.Write(req)
	return err
}

func sendGet(conn net.Conn, key string) error {
	req := make([]byte, 10+len(key))
	req[0] = magicByte
	req[1] = opGet
	binary.BigEndian.PutUint32(req[2:6], uint32(len(key)))
	binary.BigEndian.PutUint32(req[6:10], 0)
	copy(req[10:], key)
	_, err := conn.Write(req)
	return err
}

func sendDelete(conn net.Conn, key string) error {
	req := make([]byte, 10+len(key))
	req[0] = magicByte
	req[1] = opDelete
	binary.BigEndian.PutUint32(req[2:6], uint32(len(key)))
	binary.BigEndian.PutUint32(req[6:10], 0)
	copy(req[10:], key)
	_, err := conn.Write(req)
	return err
}

// --- Tests ---

func TestPutGetDelete(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := tmpDir + "/test.wal"

	store, err := OpenStore(walPath)
	if err != nil {
		t.Fatalf("failed to open store: %v", err)
	}
	defer store.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go serveListener(ctx, ln, store) // 3 arguments now

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()

	if err := sendPut(conn, "city", "Lakhisarai"); err != nil {
		t.Fatalf("PUT failed: %v", err)
	}
	status, _, err := readResponse(conn)
	if err != nil || status != statusOK {
		t.Fatalf("PUT response failed: status=%d, err=%v", status, err)
	}

	if err := sendGet(conn, "city"); err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	status, value, err := readResponse(conn)
	if err != nil || status != statusOK || string(value) != "Lakhisarai" {
		t.Fatalf("GET response failed: status=%d, value=%q, err=%v", status, string(value), err)
	}

	if err := sendDelete(conn, "city"); err != nil {
		t.Fatalf("DELETE failed: %v", err)
	}
	status, _, err = readResponse(conn)
	if err != nil || status != statusOK {
		t.Fatalf("DELETE response failed: status=%d, err=%v", status, err)
	}

	if err := sendGet(conn, "city"); err != nil {
		t.Fatalf("GET after DELETE failed: %v", err)
	}
	status, _, err = readResponse(conn)
	if err != nil || status != statusNotFound {
		t.Fatalf("GET after DELETE should be NotFound: status=%d, err=%v", status, err)
	}
}

func TestConcurrentClients(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := tmpDir + "/test.wal"

	store, err := OpenStore(walPath)
	if err != nil {
		t.Fatalf("failed to open store: %v", err)
	}
	defer store.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go serveListener(ctx, ln, store) // 3 arguments now

	numClients := 20
	iterations := 50
	var clientWg sync.WaitGroup

	for i := 0; i < numClients; i++ {
		clientWg.Add(1)
		go func(clientID int) {
			defer clientWg.Done()

			conn, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Errorf("client %d: failed to connect: %v", clientID, err)
				return
			}
			defer conn.Close()

			uniqueKey := fmt.Sprintf("key-%d", clientID)
			uniqueValue := fmt.Sprintf("value-%d", clientID)

			for j := 0; j < iterations; j++ {
				if err := sendPut(conn, uniqueKey, uniqueValue); err != nil {
					t.Errorf("client %d: PUT failed: %v", clientID, err)
					return
				}
				status, _, err := readResponse(conn)
				if err != nil || status != statusOK {
					t.Errorf("client %d: PUT response failed", clientID)
					return
				}
			}

			sharedKey := "shared-key"
			for j := 0; j < iterations; j++ {
				if clientID%2 == 0 {
					val := fmt.Sprintf("client-%d-iter-%d", clientID, j)
					if err := sendPut(conn, sharedKey, val); err != nil {
						t.Errorf("client %d: shared PUT failed: %v", clientID, err)
						return
					}
					status, _, err := readResponse(conn)
					if err != nil || status != statusOK {
						t.Errorf("client %d: shared PUT response failed", clientID)
						return
					}
				} else {
					if err := sendGet(conn, sharedKey); err != nil {
						t.Errorf("client %d: shared GET failed: %v", clientID, err)
						return
					}
					conn.SetReadDeadline(time.Now().Add(2 * time.Second))
					status, val, err := readResponse(conn)
					conn.SetReadDeadline(time.Time{})

					if err != nil {
						t.Errorf("client %d: shared GET response failed: %v", clientID, err)
						return
					}
					if status != statusOK && status != statusNotFound {
						t.Errorf("client %d: shared GET unexpected status: %d", clientID, status)
						return
					}
					if status == statusOK && !strings.HasPrefix(string(val), "client-") {
						t.Errorf("client %d: shared GET returned garbage: %q", clientID, string(val))
					}
				}
			}
		}(i)
	}

	clientWg.Wait()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err == nil {
		defer conn.Close()
		if err := sendGet(conn, "shared-key"); err == nil {
			status, val, _ := readResponse(conn)
			if status == statusOK && !strings.HasPrefix(string(val), "client-") {
				t.Errorf("Final state corruption: shared-key has invalid value: %q", string(val))
			}
		}
	}
}

func TestInvalidMagicByte(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := tmpDir + "/test.wal"

	store, err := OpenStore(walPath)
	if err != nil {
		t.Fatalf("failed to open store: %v", err)
	}
	defer store.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go serveListener(ctx, ln, store) // 3 arguments now

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()

	invalidFrame := make([]byte, 10)
	invalidFrame[0] = 0xFF
	invalidFrame[1] = opGet
	binary.BigEndian.PutUint32(invalidFrame[2:6], 3)
	binary.BigEndian.PutUint32(invalidFrame[6:10], 0)

	if _, err := conn.Write(invalidFrame); err != nil {
		t.Fatalf("failed to send invalid frame: %v", err)
	}

	status, _, err := readResponse(conn)
	if err != nil {
		t.Fatalf("failed to read response: %v", err)
	}
	if status != statusErr {
		t.Errorf("status = %d, want %d", status, statusErr)
	}

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = conn.Read(make([]byte, 1))
	if err != io.EOF {
		t.Errorf("expected io.EOF after error, got %v", err)
	}
}

func TestOversizedLength(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := tmpDir + "/test.wal"

	store, err := OpenStore(walPath)
	if err != nil {
		t.Fatalf("failed to open store: %v", err)
	}
	defer store.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go serveListener(ctx, ln, store) // 3 arguments now

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}

	bad := make([]byte, 10)
	bad[0] = magicByte
	bad[1] = opGet
	binary.BigEndian.PutUint32(bad[2:6], 0xFFFFFFFF)
	binary.BigEndian.PutUint32(bad[6:10], 0)

	if _, err := conn.Write(bad); err != nil {
		t.Fatalf("failed to send oversized frame: %v", err)
	}

	status, _, err := readResponse(conn)
	if err != nil {
		t.Fatalf("failed to read response: %v", err)
	}
	if status != statusErr {
		t.Errorf("oversized length status = %d, want %d", status, statusErr)
	}
	conn.Close()

	conn2, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("server crashed or is unresponsive after oversized payload: %v", err)
	}
	defer conn2.Close()

	if err := sendPut(conn2, "survived", "yes"); err != nil {
		t.Fatalf("server failed to process valid request after attack: %v", err)
	}
	status, _, err = readResponse(conn2)
	if err != nil || status != statusOK {
		t.Fatalf("PUT after attack failed: status=%d, err=%v", status, err)
	}

	if err := sendGet(conn2, "survived"); err != nil {
		t.Fatalf("GET after attack failed: %v", err)
	}
	status, val, err := readResponse(conn2)
	if err != nil || status != statusOK || string(val) != "yes" {
		t.Errorf("server state corrupted after attack: status=%d, val=%q, want 'yes'", status, string(val))
	}
}

func TestRecoveryAfterReopen(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := tmpDir + "/test.wal"

	store1, err := OpenStore(walPath)
	if err != nil {
		t.Fatalf("failed to open store1: %v", err)
	}
	defer store1.Close()

	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen1: %v", err)
	}
	defer ln1.Close()

	ctx1, cancel1 := context.WithCancel(context.Background())
	
	// Channel to know exactly when serveListener has fully shut down
	done := make(chan struct{})
	go func() {
		serveListener(ctx1, ln1, store1) // 3 arguments now
		close(done)
	}()

	conn1, err := net.Dial("tcp", ln1.Addr().String())
	if err != nil {
		t.Fatalf("failed to connect1: %v", err)
	}

	if err := sendPut(conn1, "persistent", "data"); err != nil {
		t.Fatalf("PUT failed: %v", err)
	}

	status, _, err := readResponse(conn1)
	if err != nil || status != statusOK {
		t.Fatalf("PUT response failed: status=%d, err=%v", status, err)
	}

	// 1. Close the client connection first (unblocks the handler)
	conn1.Close()
	
	// 2. Signal shutdown (unblocks Accept and triggers handler conn.Close)
	cancel1()
	
	// 3. Wait for serveListener to return (which internally waits for all handlers)
	<-done
	
	// 4. NOW it is 100% safe to close the store. Zero use-after-close risk.
	store1.Close()

	// --- 2. Start second server instance (triggers WAL replay) ---
	store2, err := OpenStore(walPath)
	if err != nil {
		t.Fatalf("failed to open store2 (recovery): %v", err)
	}
	defer store2.Close()

	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen2: %v", err)
	}
	defer ln2.Close()

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	
	go func() {
		serveListener(ctx2, ln2, store2) // 3 arguments now
	}()

	conn2, err := net.Dial("tcp", ln2.Addr().String())
	if err != nil {
		t.Fatalf("failed to connect2: %v", err)
	}
	defer conn2.Close()

	if err := sendGet(conn2, "persistent"); err != nil {
		t.Fatalf("GET after recovery failed: %v", err)
	}
	status, value, err := readResponse(conn2)
	if err != nil {
		t.Fatalf("read response after recovery failed: %v", err)
	}
	if status != statusOK || string(value) != "data" {
		t.Errorf("Recovery failed: got status=%d, value=%q, want statusOK and 'data'", status, string(value))
	}
}

func TestNoGoroutineLeak(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := tmpDir + "/test.wal"

	store, err := OpenStore(walPath)
	if err != nil {
		t.Fatalf("failed to open store: %v", err)
	}
	defer store.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	go serveListener(ctx, ln, store)

	before := runtime.NumGoroutine()

	// Do a quick round trip
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	if err := sendPut(conn, "leak-test", "value"); err != nil {
		t.Fatalf("PUT failed: %v", err)
	}
	readResponse(conn)
	conn.Close() // Close client connection

	// Give the server a moment to clean up the handler and AfterFunc callback
	time.Sleep(100 * time.Millisecond)

	after := runtime.NumGoroutine()
	
	// Allow a tiny margin for test infrastructure, but a leak would be much larger
	if after > before+2 {
		t.Errorf("goroutine leak detected: before=%d, after=%d", before, after)
	}

	cancel() // Clean shutdown for the test
}