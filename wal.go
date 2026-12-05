package main

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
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
