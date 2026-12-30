// Package fieldid identifies Iceberg user columns without importing the table I/O implementation.
package fieldid

import "math"

// User excludes nonpositive IDs and the highest 200 IDs reserved for Iceberg metadata columns.
func User(id int32) bool { return id > 0 && id <= math.MaxInt32-200 }
