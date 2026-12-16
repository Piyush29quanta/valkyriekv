package main

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	magicByte      = 0x56
	opGet    byte  = 1
	opPut    byte  = 2
	opDelete byte  = 3

	statusOK       byte = 0
	statusNotFound byte = 1
	statusErr      byte = 2

	MaxPayloadSize = 10 * 1024 * 1024
)

func readRequest(r io.Reader) (op byte, key []byte, value []byte, err error) {
	hdr := make([]byte, 10)
	if _, err = io.ReadFull(r, hdr); err != nil {
		return 0, nil, nil, err
	}

	if hdr[0] != magicByte {
		return 0, nil, nil, errors.New("invalid magic byte")
	}

	op = hdr[1]
	keyLen := binary.BigEndian.Uint32(hdr[2:6])
	valLen := binary.BigEndian.Uint32(hdr[6:10])

	if keyLen > MaxPayloadSize || valLen > MaxPayloadSize {
		return 0, nil, nil, errors.New("payload size exceeds maximum allowed")
	}

	if keyLen > 0 {
		key = make([]byte, keyLen)
		if _, err = io.ReadFull(r, key); err != nil {
			return 0, nil, nil, err
		}
	}

	if valLen > 0 {
		value = make([]byte, valLen)
		if _, err = io.ReadFull(r, value); err != nil {
			return 0, nil, nil, err
		}
	}
	return op, key, value, nil
}

func writeResponse(w io.Writer, status byte, val []byte) error {
	resp := make([]byte, 5+len(val))
	resp[0] = status
	binary.BigEndian.PutUint32(resp[1:5], uint32(len(val)))
	copy(resp[5:], val)
	
	if _, err := w.Write(resp); err != nil {
		return err
	}
	return nil
}

func readResponse(r io.Reader) (status byte, value []byte, err error) {
	hdr := make([]byte, 5)
	if _, err = io.ReadFull(r, hdr); err != nil {
		return 0, nil, err
	}

	status = hdr[0]
	valLen := binary.BigEndian.Uint32(hdr[1:5])

	if valLen > MaxPayloadSize {
		return 0, nil, errors.New("response payload size exceeds maximum allowed")
	}

	if valLen > 0 {
		value = make([]byte, valLen)
		if _, err = io.ReadFull(r, value); err != nil {
			return 0, nil, err
		}
	}
	return status, value, nil
}
