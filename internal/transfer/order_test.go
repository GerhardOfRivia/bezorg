package transfer

import (
	"testing"
	"time"

	"github.com/GerhardOfRivia/bezorg/internal/config"
)

func TestSortFiles(t *testing.T) {
	older := time.Date(2026, 11, 16, 8, 0, 0, 0, time.UTC)
	newer := time.Date(2026, 11, 18, 9, 0, 0, 0, time.UTC)
	base := []remoteFile{
		{rel: "b.txt", size: 20, modTime: older},
		{rel: "a.txt", size: 20, modTime: newer},
		{rel: "c.txt", size: 50, modTime: older},
		{rel: "unknown.bin", size: -1},
	}

	listed := append([]remoteFile(nil), base...)
	if SortFiles(listed, config.OrderListed) {
		t.Fatal("listed order reported a fallback")
	}
	if listed[0].rel != "b.txt" || listed[3].rel != "unknown.bin" {
		t.Fatalf("listed = %v", rels(listed))
	}

	newest := append([]remoteFile(nil), base...)
	if SortFiles(newest, config.OrderNewest) {
		t.Fatal("newest reported a fallback")
	}
	if got := rels(newest); got != "a.txt,b.txt,c.txt,unknown.bin" {
		t.Fatalf("newest = %s", got)
	}

	oldest := append([]remoteFile(nil), base...)
	SortFiles(oldest, config.OrderOldest)
	if got := rels(oldest); got != "b.txt,c.txt,a.txt,unknown.bin" {
		t.Fatalf("oldest = %s", got)
	}

	largest := append([]remoteFile(nil), base...)
	SortFiles(largest, config.OrderLargest)
	if got := rels(largest); got != "c.txt,a.txt,b.txt,unknown.bin" {
		t.Fatalf("largest = %s", got)
	}

	smallest := append([]remoteFile(nil), base...)
	SortFiles(smallest, config.OrderSmallest)
	if got := rels(smallest); got != "a.txt,b.txt,c.txt,unknown.bin" {
		t.Fatalf("smallest = %s", got)
	}

	blank := []remoteFile{{rel: "z.txt", size: 1}, {rel: "a.txt", size: 2}}
	if !SortFiles(blank, config.OrderNewest) {
		t.Fatal("expected path fallback when no file has a time")
	}
	if got := rels(blank); got != "a.txt,z.txt" {
		t.Fatalf("fallback = %s", got)
	}
}

func rels(files []remoteFile) string {
	out := files[0].rel
	for _, file := range files[1:] {
		out += "," + file.rel
	}
	return out
}
