package strata

import "strings"

// FileCursorSeparator delimits components of the existing online file cursor.
const FileCursorSeparator = "\x00"

func LocalFileCursor(source, name string) string {
	return source + FileCursorSeparator + name
}

func CutFileCursor(cursor string) (string, string, bool) {
	return strings.Cut(cursor, FileCursorSeparator)
}
