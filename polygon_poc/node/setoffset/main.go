// setoffset marks a snapshot's empty freezer as pruned, so stock Bor opens it.
//
// The PublicNode pruned snapshot ships an empty ancient store and keeps only recent blocks in
// the key-value store. Bor refuses that layout ("ancient chain segments already extracted")
// unless offsetOfCurrentAncientFreezer is set, which is what `bor snapshot prune-block` writes
// after pruning. This tool finds the oldest block the key-value store holds and writes that
// offset. Built inside the Bor source tree: go build -o setoffset ./cmd/setoffset
//
// Usage: setoffset -db <datadir>/bor/chaindata [-write]
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"log"

	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb/pebble"
)

// key builds a rawdb key: prefix + 8-byte big-endian block number + suffix.
func key(prefix string, n uint64, suffix string) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, n)
	return append(append([]byte(prefix), b...), suffix...)
}

func main() {
	path := flag.String("db", "", "chaindata directory")
	write := flag.Bool("write", false, "write the offset")
	flag.Parse()

	db, err := pebble.New(*path, 1024, 1024, "", !*write)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	head, ok := rawdb.ReadHeaderNumber(db, rawdb.ReadHeadHeaderHash(db))
	if !ok {
		log.Fatal("no head header")
	}
	low := head
	for low > 0 {
		if has, _ := db.Has(key("h", low-1, "n")); !has {
			break
		}
		low--
	}
	fmt.Printf("head %d, oldest block in key-value store %d (%d blocks), current offset %d\n",
		head, low, head-low+1, rawdb.ReadOffsetOfCurrentAncientFreezer(db))
	for _, n := range []uint64{low, (low + head) / 2, head} {
		var h [32]byte
		hb, _ := db.Get(key("h", n, "n"))
		copy(h[:], hb)
		body, _ := db.Has(append(key("b", n, ""), h[:]...))
		rcpt, _ := db.Has(append(key("r", n, ""), h[:]...))
		fmt.Printf("block %d: body %v receipts %v\n", n, body, rcpt)
	}
	if *write {
		rawdb.WriteOffsetOfCurrentAncientFreezer(db, low)
		fmt.Printf("wrote offsetOfCurrentAncientFreezer = %d\n", low)
	}
}
