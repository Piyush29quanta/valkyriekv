package main

import (
	"fmt"
	"log"
	"os"
)

func main() {
	file, err := os.OpenFile("00001.wal", os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		log.Fatal(err)
	}

	defer file.Close()

	err = file.Sync()

	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Done")

	keyDir := make(map[string]Entry)
	var offset int64

	rec1 := EncodeRecord(1, []byte("user:1"), []byte("Piyush"), 0)
	_, err = file.Write(rec1)
	if err != nil {
		log.Fatal(err)
	}
	keyDir["user:1"] = Entry{Offset: offset, Size: uint32(len(rec1))}
	offset += int64(len(rec1))

	rec2 := EncodeRecord(2, []byte("city"), []byte("Lakhisarai"), 0)
	_, err = file.Write(rec2)
	if err != nil {
		log.Fatal(err)
	}
	keyDir["city"] = Entry{Offset: offset, Size: uint32(len(rec2))}
	offset += int64(len(rec2))

	err = file.Sync()
	if err != nil {
		log.Fatal(err)
	}
	entry, ok := keyDir["city"]
	if !ok {
		log.Fatal("key not found in keyDir")
	}

	buf := make([]byte, entry.Size)
	_, err = file.ReadAt(buf, entry.Offset)
	if err != nil {
		log.Fatal(err)
	}

	val, err := DecodeRecord(buf)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("city =>", string(val))

}
