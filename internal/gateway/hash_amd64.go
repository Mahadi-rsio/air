//go:build amd64

package gateway

import "golang.org/x/sys/cpu"

var hasSSE42 = cpu.X86.HasSSE42

//go:noescape
func hashStringSSE42(s string) uint64

func hashRouteKey(s string) uint64 {
	if hasSSE42 {
		return hashStringSSE42(s)
	}
	return fnv1aString(s)
}
