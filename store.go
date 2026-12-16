package main

import (
	"os"
	"sync"
)

type Store struct {
	mu     sync.RWMutex
	file   *os.File
	keyDir map[string]Entry
	lsn    uint64
}

func OpenStore(path string) (*Store, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	keyDir, nextLSN, err := ScanWAL(file)
	if err != nil {
		file.Close()
		return nil, err
	}

	return &Store{
		file:   file,
		keyDir: keyDir,
		lsn:    nextLSN,
	}, nil
}

func (s *Store) Put(key, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := EncodeRecord(s.lsn, key, value, 0)

	info, err := s.file.Stat()
	if err != nil {
		return err
	}
	offset := info.Size()
	if _, err := s.file.Write(rec); err != nil {
		return err
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	s.keyDir[string(key)] = Entry{
		Offset: offset,
		Size:   uint32(len(rec)),
	}
	s.lsn++
	return nil
}

func (s *Store) Get(key []byte) ([]byte, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.keyDir[string(key)]
	if !ok {
		return nil, false, nil
	}
	buf := make([]byte, entry.Size)
	if _, err := s.file.ReadAt(buf, entry.Offset); err != nil {
		return nil, false, err
	}
	val, err := DecodeRecord(buf)
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := EncodeRecord(s.lsn, key, nil, 1)
	if _, err := s.file.Write(rec); err != nil {
		return err
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	delete(s.keyDir, string(key))

	s.lsn++
	return nil
}

func (s *Store) Close() error {
    return s.file.Close()
}
