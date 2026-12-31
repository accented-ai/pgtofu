package differ_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/accented-ai/pgtofu/internal/differ"
	"github.com/accented-ai/pgtofu/internal/parser"
	"github.com/accented-ai/pgtofu/internal/schema"
)

func parseTestSchema(t *testing.T, sql string) *schema.Database {
	t.Helper()

	db := &schema.Database{}
	p := parser.New()
	require.NoError(t, p.ParseSQL(sql, db))
	require.Empty(t, p.GetErrors())

	return db
}

func assertViewRecreated(t *testing.T, changes []differ.Change, viewName string) {
	t.Helper()

	dropIndex, addIndex := -1, -1

	for i, change := range changes {
		if change.ObjectName != viewName {
			continue
		}

		switch change.Type {
		case differ.ChangeTypeDropView:
			dropIndex = i
		case differ.ChangeTypeAddView:
			addIndex = i
		case differ.ChangeTypeModifyView:
			_, hasOldComment := change.Details["old_comment"]
			if !hasOldComment {
				t.Errorf("expected %s to be recreated, got ModifyView", viewName)
			}
		}
	}

	require.NotEqual(t, -1, dropIndex, "expected DROP_VIEW for %s", viewName)
	require.NotEqual(t, -1, addIndex, "expected ADD_VIEW for %s", viewName)
	assert.Less(t, dropIndex, addIndex, "DROP_VIEW must precede ADD_VIEW for %s", viewName)
}

func assertViewModifiedInPlace(t *testing.T, changes []differ.Change, viewName string) {
	t.Helper()

	hasModify := false

	for _, change := range changes {
		if change.ObjectName != viewName {
			continue
		}

		switch change.Type {
		case differ.ChangeTypeDropView, differ.ChangeTypeAddView:
			t.Errorf("expected %s to stay ModifyView, got %s", viewName, change.Type)
		case differ.ChangeTypeModifyView:
			hasModify = true
		}
	}

	assert.True(t, hasModify, "expected ModifyView for %s", viewName)
}

func TestViewOutputTypeChangeReplacesTableColumnAndCascades(t *testing.T) {
	t.Parallel()

	current := parseTestSchema(t, `
CREATE TABLE public.workers (
    worker_id BIGINT PRIMARY KEY,
    digest_sha256 BYTEA
);
CREATE VIEW public.worker_digests WITH (security_invoker = true) AS
SELECT
    w.worker_id,
    w.digest_sha256
FROM public.workers AS w;
CREATE VIEW public.worker_summary WITH (security_invoker = true) AS
SELECT
    d.worker_id,
    d.digest_sha256
FROM public.worker_digests AS d;
`)
	desired := parseTestSchema(t, `
CREATE TABLE public.workers (
    worker_id BIGINT PRIMARY KEY,
    digest_sha256s BYTEA[]
);
CREATE VIEW public.worker_digests WITH (security_invoker = true) AS
SELECT
    w.worker_id,
    w.digest_sha256s
FROM public.workers AS w;
CREATE VIEW public.worker_summary WITH (security_invoker = true) AS
SELECT
    d.worker_id,
    d.digest_sha256s
FROM public.worker_digests AS d;
`)

	result, err := differ.New(differ.DefaultOptions()).Compare(current, desired)
	require.NoError(t, err)

	assertViewRecreated(t, result.Changes, "public.worker_digests")
	assertViewRecreated(t, result.Changes, "public.worker_summary")

	var (
		dropDependent, dropBase, dropCol = -1, -1, -1
		addCol, addBase, addDependent    = -1, -1, -1
	)

	for i, change := range result.Changes {
		switch {
		case change.Type == differ.ChangeTypeDropView &&
			change.ObjectName == "public.worker_summary":
			dropDependent = i
		case change.Type == differ.ChangeTypeDropView &&
			change.ObjectName == "public.worker_digests":
			dropBase = i
		case change.Type == differ.ChangeTypeDropColumn &&
			change.ObjectName == "public.workers":
			dropCol = i
		case change.Type == differ.ChangeTypeAddColumn &&
			change.ObjectName == "public.workers":
			addCol = i
		case change.Type == differ.ChangeTypeAddView &&
			change.ObjectName == "public.worker_digests":
			addBase = i
		case change.Type == differ.ChangeTypeAddView &&
			change.ObjectName == "public.worker_summary":
			addDependent = i
		}
	}

	require.NotEqual(t, -1, dropCol)
	require.NotEqual(t, -1, addCol)
	assert.Less(t, dropDependent, dropBase)
	assert.Less(t, dropBase, dropCol)
	assert.Less(t, addCol, addBase)
	assert.Less(t, dropBase, addBase)
	assert.Less(t, addBase, addDependent)
}

func TestViewOutputTypeChangeRecreatesWithoutTableChanges(t *testing.T) {
	t.Parallel()

	baseTable := `
CREATE TABLE public.items (
    id BIGINT PRIMARY KEY,
    code INTEGER NOT NULL,
    label TEXT NOT NULL,
    digest BYTEA,
    digests BYTEA[],
    amount NUMERIC(10, 2)
);
`

	tests := []struct {
		name       string
		currentSQL string
		desiredSQL string
	}{
		{
			name: "switch bytea column to bytea array column",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT i.id, i.digest AS payload FROM public.items AS i;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT i.id, i.digests AS payload FROM public.items AS i;`,
		},
		{
			name: "switch integer column to text column",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, code AS val FROM public.items;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, label AS val FROM public.items;`,
		},
		{
			name: "explicit cast text to integer",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, code::text AS val FROM public.items;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, code::integer AS val FROM public.items;`,
		},
		{
			name: "explicit cast bytea to bytea array",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, NULL::bytea AS payload FROM public.items;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, NULL::bytea[] AS payload FROM public.items;`,
		},
		{
			name: "explicit cast varchar length change",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, label::varchar(10) AS val FROM public.items;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, label::varchar(20) AS val FROM public.items;`,
		},
		{
			name: "explicit cast numeric scale change",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, amount::numeric(10, 2) AS val FROM public.items;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, amount::numeric(10, 4) AS val FROM public.items;`,
		},
		{
			name: "explicit cast bit length change",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, NULL::bit(8) AS val FROM public.items;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, NULL::bit(16) AS val FROM public.items;`,
		},
		{
			name: "explicit cast vector dimension change",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, NULL::vector(768) AS embedding FROM public.items;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, NULL::vector(1536) AS embedding FROM public.items;`,
		},
		{
			name: "swap columns of different types",
			currentSQL: baseTable +
				`CREATE VIEW public.v AS SELECT id, label FROM public.items;`,
			desiredSQL: baseTable +
				`CREATE VIEW public.v AS SELECT label, id FROM public.items;`,
		},
		{
			name: "cte and coalesce type change",
			currentSQL: baseTable + `
CREATE VIEW public.v AS
WITH base AS (
    SELECT i.id, i.digest AS payload FROM public.items AS i
)
SELECT id, COALESCE(payload, '\x'::bytea) AS payload FROM base;`,
			desiredSQL: baseTable + `
CREATE VIEW public.v AS
WITH base AS (
    SELECT i.id, i.digests AS payload FROM public.items AS i
)
SELECT id, COALESCE(payload, ARRAY[]::bytea[]) AS payload FROM base;`,
		},
		{
			name: "subquery and case with untyped null type change",
			currentSQL: baseTable + `
CREATE VIEW public.v AS
SELECT sub.id, CASE WHEN sub.val IS NOT NULL THEN sub.val ELSE NULL END AS val
FROM (SELECT id, code AS val FROM public.items) AS sub;`,
			desiredSQL: baseTable + `
CREATE VIEW public.v AS
SELECT sub.id, CASE WHEN sub.val IS NOT NULL THEN sub.val ELSE NULL END AS val
FROM (SELECT id, label AS val FROM public.items) AS sub;`,
		},
		{
			name: "union all with null in left branch detects right branch type change",
			currentSQL: baseTable + `
CREATE VIEW public.v AS
SELECT id, NULL AS payload FROM public.items
UNION ALL
SELECT id, digest FROM public.items;`,
			desiredSQL: baseTable + `
CREATE VIEW public.v AS
SELECT id, NULL AS payload FROM public.items
UNION ALL
SELECT id, digests FROM public.items;`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			current := parseTestSchema(t, tt.currentSQL)
			desired := parseTestSchema(t, tt.desiredSQL)

			result, err := differ.New(differ.DefaultOptions()).Compare(current, desired)
			require.NoError(t, err)
			assertViewRecreated(t, result.Changes, "public.v")
		})
	}
}

func TestViewOutputTypeChangeSelectStarOverJoinOn(t *testing.T) {
	t.Parallel()

	current := parseTestSchema(t, `
CREATE TABLE public.a (
    id BIGINT PRIMARY KEY
);
CREATE TABLE public.b (
    b_id BIGINT PRIMARY KEY,
    payload BYTEA
);
CREATE VIEW public.v AS
SELECT a.id, b.b_id, b.payload
FROM public.a
JOIN public.b ON a.id = b.b_id;
`)
	desired := parseTestSchema(t, `
CREATE TABLE public.a (
    id BIGINT PRIMARY KEY
);
CREATE TABLE public.b (
    b_id BIGINT PRIMARY KEY,
    payloads BYTEA[]
);
CREATE VIEW public.v AS
SELECT *
FROM public.a
JOIN public.b ON a.id = b.b_id;
`)

	result, err := differ.New(differ.DefaultOptions()).Compare(current, desired)
	require.NoError(t, err)
	assertViewRecreated(t, result.Changes, "public.v")
}

func TestViewOutputTypeMultiSchemaBoundDefinition(t *testing.T) {
	t.Parallel()

	t.Run("unchanged view referencing public table produces zero diff", func(t *testing.T) {
		t.Parallel()

		current := &schema.Database{
			Schemas: []schema.Schema{{Name: "public"}, {Name: "app"}},
			Tables: []schema.Table{
				{
					Schema: "public",
					Name:   "items",
					Columns: []schema.Column{
						{Name: "id", DataType: "bigint", Position: 1},
						{Name: "val", DataType: "text", Position: 2},
					},
				},
				{
					Schema: "app",
					Name:   "items",
					Columns: []schema.Column{
						{Name: "id", DataType: "bigint", Position: 1},
						{Name: "val", DataType: "integer", Position: 2},
					},
				},
			},
			Views: []schema.View{{
				Schema:     "app",
				Name:       "v",
				Definition: "SELECT items.id, items.val FROM items",
				CatalogDefinition: &schema.CatalogViewDefinition{
					Original:   "SELECT items.id, items.val FROM items",
					Definition: "SELECT items.id, items.val FROM public.items",
				},
			}},
		}
		desired := parseTestSchema(t, `
CREATE SCHEMA app;
CREATE TABLE public.items (id BIGINT NOT NULL, val TEXT NOT NULL);
CREATE TABLE app.items (id BIGINT NOT NULL, val INTEGER NOT NULL);
CREATE VIEW app.v AS SELECT items.id, items.val FROM public.items;
`)

		result, err := differ.New(differ.DefaultOptions()).Compare(current, desired)
		require.NoError(t, err)
		assert.Empty(t, result.Changes)
	})

	t.Run("type change on referenced public table recreates view", func(t *testing.T) {
		t.Parallel()

		current := &schema.Database{
			Schemas: []schema.Schema{{Name: "public"}, {Name: "app"}},
			Tables: []schema.Table{
				{
					Schema: "public",
					Name:   "items",
					Columns: []schema.Column{
						{Name: "id", DataType: "bigint", Position: 1},
						{Name: "digest", DataType: "bytea", Position: 2},
					},
				},
				{
					Schema: "app",
					Name:   "items",
					Columns: []schema.Column{
						{Name: "id", DataType: "bigint", Position: 1},
						{Name: "digest", DataType: "bytea", IsArray: true, Position: 2},
					},
				},
			},
			Views: []schema.View{{
				Schema:     "app",
				Name:       "v",
				Definition: "SELECT id, digest FROM items",
				CatalogDefinition: &schema.CatalogViewDefinition{
					Original:   "SELECT id, digest FROM items",
					Definition: "SELECT items.id, items.digest FROM public.items",
				},
			}},
		}
		desired := parseTestSchema(t, `
CREATE SCHEMA app;
CREATE TABLE public.items (id BIGINT, digests BYTEA[]);
CREATE TABLE app.items (id BIGINT, digest BYTEA[]);
CREATE VIEW app.v AS SELECT id, digests FROM public.items;
`)

		result, err := differ.New(differ.DefaultOptions()).Compare(current, desired)
		require.NoError(t, err)
		assertViewRecreated(t, result.Changes, "app.v")
	})
}

func TestViewOutputTypeUnchangedPreservesModifyView(t *testing.T) {
	t.Parallel()

	t.Run("rename column alias with same underlying type", func(t *testing.T) {
		t.Parallel()

		current := parseTestSchema(t, `
CREATE TABLE public.records (
    record_id BIGINT PRIMARY KEY,
    is_ready BOOLEAN NOT NULL
);
CREATE VIEW public.status_source AS
SELECT
    record_id AS legacy_id,
    is_ready AS legacy_ready
FROM public.records;
`)
		desired := parseTestSchema(t, `
CREATE TABLE public.records (
    record_id BIGINT PRIMARY KEY,
    is_ready BOOLEAN NOT NULL
);
CREATE VIEW public.status_source AS
SELECT
    record_id AS current_id,
    is_ready AS current_ready
FROM public.records;
`)

		result, err := differ.New(differ.DefaultOptions()).Compare(current, desired)
		require.NoError(t, err)
		assertViewModifiedInPlace(t, result.Changes, "public.status_source")
	})

	t.Run("unknown tables preserve ModifyView", func(t *testing.T) {
		t.Parallel()

		current := &schema.Database{
			Views: []schema.View{{
				Schema:     schema.DefaultSchema,
				Name:       "v",
				Definition: "SELECT a AS old_a FROM missing_table",
			}},
		}
		desired := &schema.Database{
			Views: []schema.View{{
				Schema:     schema.DefaultSchema,
				Name:       "v",
				Definition: "SELECT a AS new_a FROM missing_table",
			}},
		}

		result, err := differ.New(differ.DefaultOptions()).Compare(current, desired)
		require.NoError(t, err)
		assertViewModifiedInPlace(t, result.Changes, "public.v")
	})

	t.Run(
		"equivalent vector, timestamp, bpchar, array, and numeric types stay ModifyView",
		func(t *testing.T) {
			t.Parallel()

			ten := 10
			zero := 0
			four := 4
			dim := 1536

			current := &schema.Database{
				Tables: []schema.Table{{
					Schema: schema.DefaultSchema,
					Name:   "items",
					Columns: []schema.Column{
						{Name: "hashes", DataType: "bytea", IsArray: true, Position: 1},
						{
							Name:      "qty",
							DataType:  "numeric",
							Precision: &ten,
							Scale:     &zero,
							Position:  2,
						},
						{
							Name:      "embedding",
							DataType:  "VECTOR",
							Precision: &dim,
							Position:  3,
						},
						{
							Name:     "created_at",
							DataType: "timestamp without time zone",
							Position: 4,
						},
						{
							Name:      "code",
							DataType:  "bpchar",
							MaxLength: &four,
							Position:  5,
						},
					},
				}},
				Views: []schema.View{{
					Schema: schema.DefaultSchema,
					Name:   "v",
					Definition: "SELECT hashes AS old_hashes, qty, embedding, " +
						"created_at, code FROM items",
				}},
			}
			desired := &schema.Database{
				Tables: []schema.Table{{
					Schema: schema.DefaultSchema,
					Name:   "items",
					Columns: []schema.Column{
						{Name: "hashes", DataType: "BYTEA", IsArray: true, Position: 1},
						{
							Name:      "qty",
							DataType:  "NUMERIC",
							Precision: &ten,
							Scale:     &zero,
							Position:  2,
						},
						{
							Name:      "embedding",
							DataType:  "VECTOR",
							Precision: &dim,
							Position:  3,
						},
						{
							Name:     "created_at",
							DataType: "TIMESTAMP",
							Position: 4,
						},
						{
							Name:      "code",
							DataType:  "CHAR",
							MaxLength: &four,
							Position:  5,
						},
					},
				}},
				Views: []schema.View{{
					Schema: schema.DefaultSchema,
					Name:   "v",
					Definition: "SELECT hashes AS new_hashes, " +
						"qty::numeric(10) AS qty, " +
						"embedding::vector(1536) AS embedding, " +
						"created_at::timestamp(6) AS created_at, " +
						"code::char(4) AS code FROM public.items",
				}},
			}

			result, err := differ.New(differ.DefaultOptions()).Compare(current, desired)
			require.NoError(t, err)
			assertViewModifiedInPlace(t, result.Changes, "public.v")
		},
	)
}
