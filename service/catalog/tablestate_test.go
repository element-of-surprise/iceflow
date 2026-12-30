package catalog

import (
	"fmt"
	"testing"

	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// BenchmarkCatalogTableStates measures both publication projections over a frozen catalog without storage I/O.
func BenchmarkCatalogTableStates(b *testing.B) {
	ctx := b.Context()
	tables := make(map[model.TableName]model.ImTable, 256)
	for i := range 256 {
		name := model.NewTableName("bench", fmt.Sprintf("t%d", i))
		table := model.Table{ID: model.TableID{1, byte(i)}, Name: name,
			Metadata: model.ObjectRef{Location: fmt.Sprintf("az://warehouse/bench/t%d/metadata.json", i)}}
		tables[name] = table.Immutable()
	}
	frozen := immutable.NewMap(tables)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := statesOf(ctx, frozen); err != nil {
			b.Fatal(err)
		}
	}
}
