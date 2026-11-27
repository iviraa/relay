package ring

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strconv"
)

// Virtual nodes smooth out the share each backend gets.
const replicas = 128

type point struct {
	hash    uint32
	backend string
}

type Ring struct {
	points []point
}

func New(backends []string) *Ring {
	r := &Ring{}
	for _, b := range backends {
		for i := range replicas {
			r.points = append(r.points, point{hash(b + "#" + strconv.Itoa(i)), b})
		}
	}
	slices.SortFunc(r.points, func(a, b point) int { return int(int64(a.hash) - int64(b.hash)) })
	return r
}

// Get returns the backend that owns key, or "" if the ring is empty.
func (r *Ring) Get(key string) string {
	if len(r.points) == 0 {
		return ""
	}
	h := hash(key)
	i, _ := slices.BinarySearchFunc(r.points, h, func(p point, h uint32) int { return int(int64(p.hash) - int64(h)) })
	if i == len(r.points) {
		i = 0
	}
	return r.points[i].backend
}

// sha256 because fnv clusters on near-identical names like host:7012 and host:7013.
func hash(s string) uint32 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint32(sum[:4])
}
