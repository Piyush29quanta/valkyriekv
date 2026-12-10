package main

import (
	"fmt"
	"log"
)

func main() {
	store, err := OpenStore("00001.wal")
	if err != nil {
		log.Fatal(err)
	}
	defer store.file.Close()

	if err := store.Put([]byte("user:1"), []byte("Piyush")); err != nil {
		log.Fatal(err)
	}
	if err := store.Put([]byte("city"), []byte("Lakhisarai")); err != nil {
		log.Fatal(err)
	}

	val, ok, err := store.Get([]byte("city"))
	if err != nil {
		log.Fatal(err)
	}
	if !ok {
		log.Fatal("expected city key to exist")
	}
	fmt.Println("city =>", string(val))

	if err := store.Delete([]byte("user:1")); err != nil {
		log.Fatal(err)
	}

	_, ok, err = store.Get([]byte("user:1"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("user:1 exists after delete?", ok)

	// Simulate a fresh restart by closing and reopening 00001.wal
	if err := store.file.Close(); err != nil {
		log.Fatal(err)
	}

	reopened, err := OpenStore("00001.wal")
	if err != nil {
		log.Fatal(err)
	}
	defer reopened.file.Close()

	cityVal, cityOK, err := reopened.Get([]byte("city"))
	if err != nil {
		log.Fatal(err)
	}
	_, userOK, err := reopened.Get([]byte("user:1"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("after reopen -> city: %q (ok=%v), user:1 ok=%v\n", string(cityVal), cityOK, userOK)
}