//go:build !unix && !(windows && (amd64 || arm64))

package rgraph

import "fmt"

func loadDefaultLib() (ffiLib, error) {
	return nil, fmt.Errorf("rgraph: native FFI loader is not supported on this target architecture/OS")
}

// LoadLibrary loads a specific rgraph_ffi shared library path as the package default.
func LoadLibrary(path string) error {
	return fmt.Errorf("rgraph: cannot load %q: native FFI loader is not supported on this target architecture/OS", path)
}
