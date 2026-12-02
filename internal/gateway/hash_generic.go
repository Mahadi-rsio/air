//go:build !amd64

package gateway

func hashRouteKey(s string) uint64 {
	return fnv1aString(s)
}
