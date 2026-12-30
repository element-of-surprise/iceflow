package tableio

import (
	"strings"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// BuildRestoreMetadata builds a local forward overwrite on the current parent, selecting the schema of
// source from the current registry for both the table and new snapshot. It accepts only flat schemas,
// an unsorted current write layout, and valid retention, GC, default metrics and metadata-log settings on both versions.
// Column metrics overrides require the exact same top-level name and stable ID in both selections.
// A declared metadata-log limit must be positive and automatic metadata deletion must not be enabled.
// The current settings survive unchanged, even if the historical settings differ. All historical definitions
// must already be retained; no allocation watermark, snapshot reference or property is taken from source.
// Neither version may name the proposed snapshot ID, including as the parent of a retained snapshot.
// The two versions and the output each have [BuildOverwriteMetadata]'s byte ceiling. This local format
// operation neither authenticates ancestry, proves a source was protected, reads data nor verifies a
// replacement manifest. The ordinary same-schema restore writer does not call it.
func BuildRestoreMetadata(ctx context.Context, args OverwriteMetadataArgs, source RestoreVersion) ([]byte, error) {
	return buildSnapshotMetadata(ctx, args, table.OpOverwrite, &source)
}

// restoreMetadataSource returns the checked historical metadata for schema selection and identity checks.
// It refuses snapshot or list reuse visible in either version and refuses to attach name-based properties
// to a different historical field.
func restoreMetadataSource(ctx context.Context, a OverwriteMetadataArgs, head table.Metadata, version RestoreVersion) (table.Metadata, error) {
	ref := version.Table.GetMetadata()
	if !a.Scope.MatchesTableObject(ref.Location, a.Table.GetName(), catalog.RoleIcebergMetadata, "") ||
		version.Table.GetID() != a.Table.GetID() || version.Table.GetName() != a.Table.GetName() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("restore metadata needs a source of the same managed table"))
	}
	if err := checkRestoreRefs(ctx, a.Table.GetMetadata(), ref); err != nil {
		return nil, err
	}
	src, err := version.metadataAgainst(ctx, RestoreVersion{Table: a.Table, Metadata: a.Parent}, head)
	if err != nil {
		return nil, err
	}
	if err := checkRegistryPair(ctx, head, src, a.Table.GetMetadata().Location, ref.Location); err != nil {
		return nil, err
	}
	if head.DefaultSortOrder() != 0 {
		return nil, flatRefusal(ctx, "evolved restore metadata requires unsorted output")
	}
	currentSchema, sourceSchema := head.CurrentSchema(), src.CurrentSchema()
	if _, err := projectSchema(ctx, currentSchema); err != nil {
		return nil, err
	}
	if _, err := projectSchema(ctx, sourceSchema); err != nil {
		return nil, err
	}
	for _, m := range []table.Metadata{head, src} {
		for key, value := range m.Properties() {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			ok, err := schemaPolicy(ctx, key, value)
			if err != nil {
				return nil, err
			}
			if !ok {
				name, metrics := strings.CutPrefix(key, table.MetricsModeColumnConfPrefix+".")
				if !metrics || !sameMetricsField(currentSchema, sourceSchema, name) {
					return nil, flatRefusal(ctx, "unsupported or differently bound table property for evolved restore")
				}
				if _, err := parseColumnMode(ctx, value); err != nil {
					return nil, err
				}
			}
		}
		if err := checkUnusedSnapshot(ctx, m, a.SnapshotID, a.ManifestList); err != nil {
			return nil, err
		}
	}
	return src, nil
}

// sameMetricsField reports whether an exact name keeps its field ID in two already validated flat schemas.
func sameMetricsField(current, source *ice.Schema, name string) bool {
	field, found := current.FindFieldByName(name)
	if !found || field.Name != name {
		return false
	}
	other, found := source.FindFieldByID(field.ID)
	return found && other.Name == name
}
