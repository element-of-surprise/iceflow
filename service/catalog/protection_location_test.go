package catalog

import (
	"strconv"
	"testing"

	"github.com/element-of-surprise/iceflow/service/model"
)

// TestReadRootLocationIndex distinguishes missing names, ambiguous names and a unique key with an all-zero digest.
// Three distinct digests at one name must remain ambiguous regardless of map iteration order.
func TestReadRootLocationIndex(t *testing.T) {
	t.Parallel()
	unique := model.NewObjectKey("unique", model.Digest{})
	r := ReadRoot{objects: map[model.ObjectKey]ClosureObject{unique: {}}}
	for i := range 3 {
		r.objects[model.NewObjectKey("shared", model.Digest{byte(i)})] = ClosureObject{}
	}
	tests := []struct {
		location string
		want     model.ObjectKey
		present  bool
	}{
		{"shared", model.ObjectKey{}, true},
		{"unique", unique, true},
		{"absent", model.ObjectKey{}, false},
	}
	for _, test := range tests {
		if got, ok := r.locationKey(test.location); ok != test.present || got != test.want {
			t.Fatalf("location %q: got %v, %t; want %v, %t", test.location, got, ok, test.want, test.present)
		}
	}
}

// BenchmarkReadRootLocation compares repeated membership lookup with scanning the same immutable closure. Neither
// measurement includes first-use index construction, credential checks, registration renewal or Blob reads.
func BenchmarkReadRootLocation(b *testing.B) {
	r := ReadRoot{objects: make(map[model.ObjectKey]ClosureObject)}
	for i := range 4096 {
		ref := model.ObjectRef{Location: "objects/" + strconv.Itoa(i), Size: 1}
		r.objects[model.NewObjectKey(ref.Location, ref.Digest)] = ClosureObject{Ref: ref, Role: RoleData}
	}
	const location = "objects/3069"
	want, ok := r.locationKey(location)
	if !ok || want.Location() != location {
		b.Fatal("fixture location not indexed")
	}
	b.Run("scan", func(b *testing.B) {
		for b.Loop() {
			var found ClosureObject
			for _, object := range r.objects {
				if object.Ref.Location == location {
					if found.Role != RoleUnknown || object.Role != RoleData {
						b.Fatal("ambiguous or wrong-role location")
					}
					found = object
				}
			}
			if found.Role != RoleData {
				b.Fatal("missing location")
			}
		}
	})
	b.Run("indexed", func(b *testing.B) {
		for b.Loop() {
			key, ok := r.locationKey(location)
			if !ok || key.Location() == "" || r.objects[key].Role != RoleData {
				b.Fatal("missing, ambiguous or wrong-role location")
			}
		}
	})
}
