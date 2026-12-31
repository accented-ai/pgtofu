package generator //nolint:testpackage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/accented-ai/pgtofu/internal/differ"
)

func TestDependsOnObject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		dependentObj string
		dependencies []string
		targetObj    string
		want         bool
	}{
		{
			name:         "unqualified public dependency matches public target",
			dependentObj: "public.worker_summary",
			dependencies: []string{"worker_digests"},
			targetObj:    "public.worker_digests",
			want:         true,
		},
		{
			name:         "unqualified dependent defaults to public schema",
			dependentObj: "worker_summary",
			dependencies: []string{"worker_digests"},
			targetObj:    "public.worker_digests",
			want:         true,
		},
		{
			name:         "non-public unqualified dependency matches same schema",
			dependentObj: "analytics.v",
			dependencies: []string{"items"},
			targetObj:    "analytics.items",
			want:         true,
		},
		{
			name:         "non-public unqualified dependency does not match public",
			dependentObj: "analytics.v",
			dependencies: []string{"items"},
			targetObj:    "public.items",
			want:         false,
		},
		{
			name:         "non-public qualified dependency matches public",
			dependentObj: "analytics.v",
			dependencies: []string{"public.items"},
			targetObj:    "public.items",
			want:         true,
		},
		{
			name:         "qualified function signature with schema-qualified arg matches",
			dependentObj: "analytics.v",
			dependencies: []string{"public.format_item(public.item_status)"},
			targetObj:    "public.format_item(public.item_status)",
			want:         true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(
				t,
				tt.want,
				dependsOnObject(tt.dependentObj, tt.dependencies, tt.targetObj),
			)
		})
	}
}

func TestOrderChangesForDownCrossSchemaUnqualifiedDependency(t *testing.T) {
	t.Parallel()

	// analytics.v references unqualified "items" (meaning analytics.items),
	// while public.items is a view referencing analytics.v. Rollback must not
	// report a cycle and must drop public.items -> analytics.v -> analytics.items.
	changes := []differ.Change{
		{
			Type:       differ.ChangeTypeAddView,
			ObjectType: "view",
			ObjectName: "analytics.v",
			DependsOn:  []string{"items"},
		},
		{
			Type:       differ.ChangeTypeAddColumn,
			ObjectType: "column",
			ObjectName: "analytics.items",
		},
		{
			Type:       differ.ChangeTypeAddView,
			ObjectType: "view",
			ObjectName: "public.items",
			DependsOn:  []string{"analytics.v"},
		},
	}

	ordered, err := orderChangesForDown(changes)
	require.NoError(t, err)
	require.Len(t, ordered, 3)

	positions := make(map[string]int, len(ordered))
	for i, change := range ordered {
		positions[change.ObjectName] = i
	}

	assert.Less(t, positions["public.items"], positions["analytics.v"])
	assert.Less(t, positions["analytics.v"], positions["analytics.items"])
}
