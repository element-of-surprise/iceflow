// Package flatparquet configures Parquet writers for Iceflow's flat Arrow records.
package flatparquet

import (
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// NewWriter disables dictionary encoding for FLOAT and DOUBLE columns because the pinned dictionary encoder
// coalesces distinct NaN payloads. Other columns retain Arrow's defaults. The caller must close the writer.
func NewWriter(schema *arrow.Schema, sink io.Writer) (*pqarrow.FileWriter, error) {
	var options []parquet.WriterProperty
	for _, field := range schema.Fields() {
		switch field.Type.ID() {
		case arrow.FLOAT32, arrow.FLOAT64:
			options = append(options, parquet.WithDictionaryFor(field.Name, false))
		}
	}
	return pqarrow.NewFileWriter(schema, sink, parquet.NewWriterProperties(options...), pqarrow.DefaultWriterProps())
}
