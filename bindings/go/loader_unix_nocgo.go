//go:build unix && !cgo

package rgraph

import "errors"

var errUnixNoCgo = errors.New("rgraph: Unix dynamic loading requires CGO_ENABLED=1 (or github.com/ebitengine/purego); Windows supports CGO_ENABLED=0 natively via syscall.NewLazyDLL")

func loadDefaultLib() (ffiLib, error) {
	return nil, errUnixNoCgo
}

// LoadLibrary loads a specific librgraph_ffi shared library path as the package default.
func LoadLibrary(_ string) error {
	return errUnixNoCgo
}
