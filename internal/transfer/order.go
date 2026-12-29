package transfer

import (
	"sort"

	"github.com/GerhardOfRivia/bezorg/internal/config"
)

// SortFiles orders files for download. listed leaves walk order unchanged.
// Time and size sorts break ties on the relative path. Unknown times or
// sizes sort last. fallback is true when a time order was requested and no
// file has a modification time; the slice is then ordered by path.
func SortFiles(files []remoteFile, order string) (fallback bool) {
	switch order {
	case "", config.OrderListed:
		return false
	case config.OrderNewest, config.OrderOldest:
		if !anyModTime(files) {
			sort.SliceStable(files, func(i, j int) bool {
				return files[i].rel < files[j].rel
			})
			return true
		}
		newest := order == config.OrderNewest
		sort.SliceStable(files, func(i, j int) bool {
			return compareTime(files[i], files[j], newest)
		})
	case config.OrderLargest, config.OrderSmallest:
		largest := order == config.OrderLargest
		sort.SliceStable(files, func(i, j int) bool {
			return compareSize(files[i], files[j], largest)
		})
	}
	return false
}

func anyModTime(files []remoteFile) bool {
	for _, file := range files {
		if !file.modTime.IsZero() {
			return true
		}
	}
	return false
}

func compareTime(a, b remoteFile, newest bool) bool {
	aUnknown := a.modTime.IsZero()
	bUnknown := b.modTime.IsZero()
	switch {
	case aUnknown && bUnknown:
		return a.rel < b.rel
	case aUnknown:
		return false
	case bUnknown:
		return true
	case a.modTime.Equal(b.modTime):
		return a.rel < b.rel
	case newest:
		return a.modTime.After(b.modTime)
	default:
		return a.modTime.Before(b.modTime)
	}
}

func compareSize(a, b remoteFile, largest bool) bool {
	aUnknown := a.size < 0
	bUnknown := b.size < 0
	switch {
	case aUnknown && bUnknown:
		return a.rel < b.rel
	case aUnknown:
		return false
	case bUnknown:
		return true
	case a.size == b.size:
		return a.rel < b.rel
	case largest:
		return a.size > b.size
	default:
		return a.size < b.size
	}
}
