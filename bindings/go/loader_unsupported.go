//go:build !unix && !(windows && (amd64 || arm64))

package rgraph

import "fmt"

func loadDefaultLib() (nativeLib, error) {
	return nil, fmt.Errorf("rgraph: native FFI loader is not supported on this target architecture/OS")
}

func loadLibAt(path string) (nativeLib, error) {
	return nil, fmt.Errorf("rgraph: cannot load %q: native FFI loader is not supported on this target architecture/OS", path)
}
