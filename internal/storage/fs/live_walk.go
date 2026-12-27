package fs

import (
	"errors"
	"io"
	iofs "io/fs"
	"path"
)

const hotWalkBatch = 128

// Index builds sort their own output. ReadDir in batches so a flat directory
// does not have to fit in memory before the first file is processed.
func walkLiveIndex(tree iofs.FS, name string, visit iofs.WalkDirFunc) error {
	file, err := tree.Open(name)
	if err != nil {
		return visit(name, nil, err)
	}
	defer file.Close()
	dir, ok := file.(iofs.ReadDirFile)
	if !ok {
		return visit(name, nil, errors.New("online source does not support directory enumeration"))
	}
	for {
		entries, readErr := dir.ReadDir(hotWalkBatch)
		for _, entry := range entries {
			child := path.Join(name, entry.Name())
			if err := visit(child, entry, nil); err != nil {
				return err
			}
			if entry.IsDir() {
				if err := walkLiveIndex(tree, child, visit); err != nil {
					return err
				}
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return visit(name, nil, readErr)
		}
	}
}
