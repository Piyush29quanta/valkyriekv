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
	keyDir, err := ScanWAL(file)
	if err != nil {
		log.Fatal(err)
	}
	err = file.Sync()

	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Done")

	// keyDir := make(map[string]Entry)
	// var offset int64

	// rec1 := EncodeRecord(1, []byte("user:1"), []byte("Piyush"), 0)
	// _, err = file.Write(rec1)
	// if err != nil {
	// 	log.Fatal(err)
	// }
	// keyDir["user:1"] = Entry{Offset: offset, Size: uint32(len(rec1))}
	// offset += int64(len(rec1))

	// rec2 := EncodeRecord(2, []byte("city"), []byte("Lakhisarai"), 0)
	// _, err = file.Write(rec2)
	// if err != nil {
	// 	log.Fatal(err)
	// }
	// keyDir["city"] = Entry{Offset: offset, Size: uint32(len(rec2))}
	// offset += int64(len(rec2))
	// Suppose your next LSN is 3 (after LSN 1 and LSN 2)
	delRec := EncodeRecord(3, []byte("city"), nil, 1)
	if _, err = file.Write(delRec); err != nil {
		log.Fatal(err)
	}
	if err = file.Sync(); err != nil {
		log.Fatal(err)
	}

	keyDir, err = ScanWAL(file)
	if err != nil {
		log.Fatal(err)
	}

	// 3. Verify "city" is no longer in the rebuilt keyDir
	if _, ok := keyDir["city"]; !ok {
		fmt.Println("city was deleted from keyDir")
	}
	// err = file.Sync()
	// if err != nil {
	// 	log.Fatal(err)
	// }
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
