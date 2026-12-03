package gateway

import "sync"

// SlabSize is the 16KB buffer size used by the gateway packet/relay slab pool.
const SlabSize = 16384

var slabPool = sync.Pool{
	New: func() any {
		b := make([]byte, SlabSize)
		return &b
	},
}

func getSlab() *[]byte {
	bp := slabPool.Get().(*[]byte)
	*bp = (*bp)[:SlabSize]
	return bp
}

func putSlab(bp *[]byte) {
	if bp != nil && cap(*bp) >= SlabSize {
		*bp = (*bp)[:SlabSize]
		slabPool.Put(bp)
	}
}
