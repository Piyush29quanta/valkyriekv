package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

func EncodeRecord(lsn uint64, key, value []byte, tombstone byte) []byte {
	buf := make([]byte, 21+len(key)+len(value))
	binary.BigEndian.PutUint64(buf[4:12], lsn)
	buf[12] = tombstone
	binary.BigEndian.PutUint32(buf[13:17], uint32(len(key)))
	binary.BigEndian.PutUint32(buf[17:21], uint32(len(value)))
	copy(buf[21:], key)
	copy(buf[21+len(key):], value)
	binary.BigEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))
	return buf

}

type Entry struct {
	Offset int64
	Size   uint32
}

func DecodeRecord(raw []byte) ([]byte, error) {
	if len(raw) < 21 {
		return nil, errors.New("record is too short")
	}
	if binary.BigEndian.Uint32(raw[0:4]) != crc32.ChecksumIEEE(raw[4:]) {
		return nil, errors.New("checksum mismatch")
	}
	keySize := binary.BigEndian.Uint32(raw[13:17])
	valSize := binary.BigEndian.Uint32(raw[17:21])

	totalLen := uint64(21) + uint64(keySize) + uint64(valSize)

	if uint64(len(raw)) < totalLen {
		return nil, errors.New("corrupt record lengths")
	}
	start := uint64(21) + uint64(keySize)
	end := start + uint64(valSize)

	return raw[start:end], nil

}

func ScanWAL(file *os.File) (map[string]Entry, uint64, error) {
	var offset int64 = 0
	var maxLSN uint64 = 0
	keyDir := make(map[string]Entry)
	header := make([]byte, 21)
	for {
		n, err := file.ReadAt(header, offset)
		if n == 0 && err == io.EOF {
			// Clean end of file right on a record boundary
			break
		}
		if err != nil {
			// Either a torn header (n > 0 && err == io.EOF) or another read error at the tail
			if truncErr := file.Truncate(offset); truncErr != nil {
				return nil, 0, truncErr
			}
			break
		}
		keySize := binary.BigEndian.Uint32(header[13:17])
		valSize := binary.BigEndian.Uint32(header[17:21])
		recSize := int64(21) + int64(keySize) + int64(valSize)
		recBuf := make([]byte, recSize)
		n, err = file.ReadAt(recBuf, offset)
		if err != nil || int64(n) < recSize {
			// Torn payload / incomplete record at the tail
			if truncErr := file.Truncate(offset); truncErr != nil {
				return nil, 0, truncErr
			}
			break
		}
		if binary.BigEndian.Uint32(recBuf[0:4]) != crc32.ChecksumIEEE(recBuf[4:]) {
			if truncErr := file.Truncate(offset); truncErr != nil {
				return nil, 0, truncErr
			}
			break
		}
		lsn := binary.BigEndian.Uint64(recBuf[4:12])
		if lsn > maxLSN {
			maxLSN = lsn
		}
		key := string(recBuf[21 : 21+keySize])
		if recBuf[12] == 1 {
			delete(keyDir, key)
		} else {
			keyDir[key] = Entry{Offset: offset, Size: uint32(recSize)}
		}
		fmt.Printf("offset=%d size=%d\n", offset, recSize)
		offset += recSize
	}
	return keyDir, maxLSN + 1, nil
}