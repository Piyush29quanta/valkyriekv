package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"runtime/debug"
	"sync"
	"time"
)

func handleClient(ctx context.Context, conn net.Conn, store *Store) {
	defer conn.Close()

	stop := context.AfterFunc(ctx, func() {
		conn.Close()
	})
	defer stop()

	for {
		op, key, value, err := readRequest(conn)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				return
			}
			_ = writeResponse(conn, statusErr, []byte(err.Error()))
			return
		}

		switch op {
		case opPut:
			if err := store.Put(key, value); err != nil {
				if werr := writeResponse(conn, statusErr, []byte(err.Error())); werr != nil {
					return
				}
				continue
			}
			if err := writeResponse(conn, statusOK, nil); err != nil {
				return
			}
		case opGet:
			val, ok, err := store.Get(key)
			if err != nil {
				if werr := writeResponse(conn, statusErr, []byte(err.Error())); werr != nil {
					return
				}
				continue
			}
			if !ok {
				if err := writeResponse(conn, statusNotFound, nil); err != nil {
					return
				}
				continue
			}
			if err := writeResponse(conn, statusOK, val); err != nil {
				return
			}
		case opDelete:
			if err := store.Delete(key); err != nil {
				if werr := writeResponse(conn, statusErr, []byte(err.Error())); werr != nil {
					return
				}
				continue
			}
			if err := writeResponse(conn, statusOK, nil); err != nil {
				return
			}
		default:
			if err := writeResponse(conn, statusErr, []byte("unknown operation")); err != nil {
				return
			}
		}
	}
}

func serveListener(ctx context.Context, ln net.Listener, store *Store) error {
	var wg sync.WaitGroup
	defer wg.Wait()

	stop := context.AfterFunc(ctx, func() {
		ln.Close()
	})
	defer stop()

	log.Printf("ValkyrieKV TCP server listening on %s", ln.Addr())

	var backoff time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}

			if backoff == 0 {
				backoff = 5 * time.Millisecond
			} else {
				backoff *= 2
				if backoff > time.Second {
					backoff = time.Second
				}
			}
			log.Printf("accept error: %v (retrying in %v)", err, backoff)
			
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
			}
			continue
		}
		backoff = 0

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					log.Printf("panic in handleClient (%s): %v\n%s", c.RemoteAddr(), r, debug.Stack())
				}
			}()
			handleClient(ctx, c, store)
		}(conn)
	}
}

func serveTCP(ctx context.Context, addr string, store *Store) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer ln.Close()

	return serveListener(ctx, ln, store)
}