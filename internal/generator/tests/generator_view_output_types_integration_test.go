package generator_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/accented-ai/pgtofu/internal/differ"
	"github.com/accented-ai/pgtofu/internal/extractor"
	"github.com/accented-ai/pgtofu/internal/generator"
	"github.com/accented-ai/pgtofu/internal/parser"
	"github.com/accented-ai/pgtofu/internal/schema"
	"github.com/accented-ai/pgtofu/pkg/database"
)

//nolint:paralleltest // Uses a dedicated mutable database.
func TestPostgresViewOutputTypeChangeRoundTrip(t *testing.T) {
	databaseURL := os.Getenv("PGTOFU_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("PGTOFU_TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	conn, err := pgx.Connect(ctx, databaseURL)
	require.NoError(t, err)

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()

		_, cleanupErr := conn.Exec(cleanupCtx, `
DROP SCHEMA IF EXISTS view_type_change_test CASCADE;
`)
		assert.NoError(t, cleanupErr)
		assert.NoError(t, conn.Close(cleanupCtx))
	})

	_, err = conn.Exec(ctx, `
DROP SCHEMA IF EXISTS view_type_change_test CASCADE;
CREATE SCHEMA view_type_change_test;
CREATE TABLE view_type_change_test.teams (
    team_id BIGINT PRIMARY KEY,
    team_name TEXT NOT NULL
);
CREATE TABLE view_type_change_test.workers (
    worker_id BIGINT PRIMARY KEY,
    team_id BIGINT NOT NULL REFERENCES view_type_change_test.teams (team_id),
    digest_sha256 BYTEA
);
CREATE VIEW view_type_change_test.worker_digests WITH (security_invoker = true) AS
SELECT
    w.worker_id,
    t.team_name,
    w.digest_sha256
FROM view_type_change_test.workers AS w
JOIN view_type_change_test.teams AS t ON t.team_id = w.team_id;
COMMENT ON VIEW view_type_change_test.worker_digests IS 'Worker digests';
CREATE VIEW view_type_change_test.worker_summary WITH (security_invoker = true) AS
SELECT
    worker_id,
    team_name,
    digest_sha256
FROM view_type_change_test.worker_digests;
COMMENT ON VIEW view_type_change_test.worker_summary IS 'Worker summary';
`)
	require.NoError(t, err)

	pool, err := database.NewPoolFromURL(ctx, databaseURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	schemaExtractor, err := extractor.New(ctx, pool, extractor.Options{})
	require.NoError(t, err)

	current, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)
	desired, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)

	schemaParser := parser.New()
	require.NoError(t, schemaParser.ParseSQL(viewTypeChangeDesiredSchema, desired))
	require.Empty(t, schemaParser.GetErrors())

	diffResult, err := differ.New(nil).Compare(current, desired)
	require.NoError(t, err)
	require.True(t, diffResult.HasChanges())

	options := generator.DefaultOptions()
	options.PreviewMode = true
	options.MaxOperationsPerFile = 1
	generated, err := generator.New(options).Generate(diffResult)
	require.NoError(t, err)
	require.NotEmpty(t, generated.Migrations)

	// Apply UP migrations.
	for _, migration := range generated.Migrations {
		_, err = conn.Exec(ctx, migration.UpFile.Content)
		require.NoError(t, err)
	}

	assertViewColumnTypes(t, ctx, conn, "view_type_change_test", "worker_digests", []string{
		"worker_id:bigint",
		"team_name:text",
		"digest_sha256s:bytea[]",
	})
	assertViewColumnTypes(t, ctx, conn, "view_type_change_test", "worker_summary", []string{
		"worker_id:bigint",
		"team_name:text",
		"digest_sha256s:bytea[]",
	})

	afterUp, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)
	upDiff, err := differ.New(nil).Compare(afterUp, desired)
	require.NoError(t, err)
	assert.Empty(t, upDiff.Changes, "expected zero diff after applying UP migration")

	// Apply DOWN migrations in reverse order.
	for i := len(generated.Migrations) - 1; i >= 0; i-- {
		_, err = conn.Exec(ctx, generated.Migrations[i].DownFile.Content)
		require.NoError(t, err)
	}

	assertViewColumnTypes(t, ctx, conn, "view_type_change_test", "worker_digests", []string{
		"worker_id:bigint",
		"team_name:text",
		"digest_sha256:bytea",
	})
	assertViewColumnTypes(t, ctx, conn, "view_type_change_test", "worker_summary", []string{
		"worker_id:bigint",
		"team_name:text",
		"digest_sha256:bytea",
	})

	afterDown, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)
	downDiff, err := differ.New(nil).Compare(afterDown, current)
	require.NoError(t, err)
	assert.Empty(t, downDiff.Changes, "expected zero diff after applying DOWN migration")

	// Re-apply UP migrations.
	for _, migration := range generated.Migrations {
		_, err = conn.Exec(ctx, migration.UpFile.Content)
		require.NoError(t, err)
	}

	afterReUp, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)
	reUpDiff, err := differ.New(nil).Compare(afterReUp, desired)
	require.NoError(t, err)
	assert.Empty(t, reUpDiff.Changes, "expected zero diff after re-applying UP migration")
}

//nolint:paralleltest // Uses a dedicated mutable database.
func TestPostgresViewOutputTypeChangeUnionNullRoundTrip(t *testing.T) {
	databaseURL := os.Getenv("PGTOFU_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("PGTOFU_TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	conn, err := pgx.Connect(ctx, databaseURL)
	require.NoError(t, err)

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()

		_, cleanupErr := conn.Exec(cleanupCtx, `
DROP SCHEMA IF EXISTS view_type_union_test CASCADE;
`)
		assert.NoError(t, cleanupErr)
		assert.NoError(t, conn.Close(cleanupCtx))
	})

	_, err = conn.Exec(ctx, `
DROP SCHEMA IF EXISTS view_type_union_test CASCADE;
CREATE SCHEMA view_type_union_test;
CREATE TABLE view_type_union_test.a (
    id BIGINT PRIMARY KEY
);
CREATE TABLE view_type_union_test.b (
    id BIGINT PRIMARY KEY,
    digest BYTEA
);
CREATE VIEW view_type_union_test.v_union AS
SELECT a.id, NULL AS payload FROM view_type_union_test.a AS a
UNION ALL
SELECT b.id, b.digest AS payload FROM view_type_union_test.b AS b;
`)
	require.NoError(t, err)

	pool, err := database.NewPoolFromURL(ctx, databaseURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	schemaExtractor, err := extractor.New(ctx, pool, extractor.Options{})
	require.NoError(t, err)

	current, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)
	desired, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)

	schemaParser := parser.New()
	require.NoError(t, schemaParser.ParseSQL(`
CREATE TABLE view_type_union_test.a (
    id BIGINT PRIMARY KEY
);
CREATE TABLE view_type_union_test.b (
    id BIGINT PRIMARY KEY,
    digests BYTEA[]
);
CREATE VIEW view_type_union_test.v_union AS
SELECT a.id, NULL AS payload FROM view_type_union_test.a AS a
UNION ALL
SELECT b.id, b.digests AS payload FROM view_type_union_test.b AS b;
`, desired))
	require.Empty(t, schemaParser.GetErrors())

	diffResult, err := differ.New(nil).Compare(current, desired)
	require.NoError(t, err)

	options := generator.DefaultOptions()
	options.PreviewMode = true
	generated, err := generator.New(options).Generate(diffResult)
	require.NoError(t, err)
	require.NotEmpty(t, generated.Migrations)

	for _, migration := range generated.Migrations {
		_, err = conn.Exec(ctx, migration.UpFile.Content)
		require.NoError(t, err)
	}

	assertViewColumnTypes(t, ctx, conn, "view_type_union_test", "v_union", []string{
		"id:bigint",
		"payload:bytea[]",
	})

	afterUp, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)
	upDiff, err := differ.New(nil).Compare(afterUp, desired)
	require.NoError(t, err)
	assertNoViewDropOrAdd(t, upDiff.Changes)

	for i := len(generated.Migrations) - 1; i >= 0; i-- {
		_, err = conn.Exec(ctx, generated.Migrations[i].DownFile.Content)
		require.NoError(t, err)
	}

	assertViewColumnTypes(t, ctx, conn, "view_type_union_test", "v_union", []string{
		"id:bigint",
		"payload:bytea",
	})

	afterDown, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)
	downDiff, err := differ.New(nil).Compare(afterDown, current)
	require.NoError(t, err)
	assert.Empty(t, downDiff.Changes)
}

//nolint:paralleltest // Uses a dedicated mutable database.
func TestPostgresViewOutputTypesUnchangedIdempotent(t *testing.T) {
	databaseURL := os.Getenv("PGTOFU_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("PGTOFU_TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	conn, err := pgx.Connect(ctx, databaseURL)
	require.NoError(t, err)

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()

		_, cleanupErr := conn.Exec(cleanupCtx, `
DROP SCHEMA IF EXISTS view_type_idempotent_test CASCADE;
DROP TABLE IF EXISTS public.view_type_bound_items CASCADE;
`)
		assert.NoError(t, cleanupErr)
		assert.NoError(t, conn.Close(cleanupCtx))
	})

	_, err = conn.Exec(ctx, `
DROP SCHEMA IF EXISTS view_type_idempotent_test CASCADE;
DROP TABLE IF EXISTS public.view_type_bound_items CASCADE;
CREATE SCHEMA view_type_idempotent_test;
`+viewTypeIdempotentSchema)
	require.NoError(t, err)

	pool, err := database.NewPoolFromURL(ctx, databaseURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	schemaExtractor, err := extractor.New(ctx, pool, extractor.Options{})
	require.NoError(t, err)

	current, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)
	desired, err := schemaExtractor.Extract(ctx)
	require.NoError(t, err)

	schemaParser := parser.New()
	require.NoError(t, schemaParser.ParseSQL(viewTypeIdempotentSchema, desired))
	require.Empty(t, schemaParser.GetErrors())

	// With live CatalogDefinition: multi-schema BoundDefinition and UNION ALL
	// produce zero diff, and promoted expressions never trigger DROP/ADD VIEW.
	diffResult, err := differ.New(nil).Compare(current, desired)
	require.NoError(t, err)
	assertNoViewDropOrAdd(t, diffResult.Changes)

	for _, change := range diffResult.Changes {
		assert.NotEqual(t, "view_type_idempotent_test.v_bound", change.ObjectName)
		assert.NotEqual(t, "view_type_idempotent_test.v_union_promoted", change.ObjectName)
	}

	// Compare live pg_get_viewdef output in legacy mode (without CatalogDefinition)
	// so ViewComparator ignores PostgreSQL's promotion casts and any diff could
	// only come from a false positive in viewOutputTypesChange.
	legacyCurrent := *current
	legacyCurrent.Views = make([]schema.View, len(current.Views))

	for i, view := range current.Views {
		if bound := view.BoundDefinition(); bound != "" {
			view.Definition = bound
		}

		view.CatalogDefinition = nil
		legacyCurrent.Views[i] = view
	}

	legacyDiff, err := differ.New(nil).Compare(&legacyCurrent, desired)
	require.NoError(t, err)
	assert.Empty(
		t,
		legacyDiff.Changes,
		"pg_get_viewdef promoted expressions and UNION ALL must produce zero diff",
	)
}

func assertNoViewDropOrAdd(t *testing.T, changes []differ.Change) {
	t.Helper()

	for _, change := range changes {
		assert.NotEqual(t, differ.ChangeTypeDropView, change.Type, change.Description)
		assert.NotEqual(t, differ.ChangeTypeAddView, change.Type, change.Description)
	}
}

func assertViewColumnTypes(
	t *testing.T,
	ctx context.Context,
	conn *pgx.Conn,
	schemaName, viewName string,
	want []string,
) {
	t.Helper()

	rows, err := conn.Query(ctx, `
SELECT a.attname || ':' || pg_catalog.format_type(a.atttypid, a.atttypmod)
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1
  AND c.relname = $2
  AND a.attnum > 0
  AND NOT a.attisdropped
ORDER BY a.attnum
`, schemaName, viewName)
	require.NoError(t, err)

	columns, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Equal(t, want, columns)
}

const viewTypeChangeDesiredSchema = `
CREATE TABLE view_type_change_test.teams (
    team_id BIGINT PRIMARY KEY,
    team_name TEXT NOT NULL
);

CREATE TABLE view_type_change_test.workers (
    worker_id BIGINT PRIMARY KEY,
    team_id BIGINT NOT NULL REFERENCES view_type_change_test.teams (team_id),
    digest_sha256s BYTEA[]
);

CREATE OR REPLACE VIEW view_type_change_test.worker_digests WITH (security_invoker = true) AS
SELECT
    w.worker_id,
    t.team_name,
    w.digest_sha256s
FROM view_type_change_test.workers AS w
JOIN view_type_change_test.teams AS t ON t.team_id = w.team_id;

COMMENT ON VIEW view_type_change_test.worker_digests IS 'Worker digests';

CREATE OR REPLACE VIEW view_type_change_test.worker_summary WITH (security_invoker = true) AS
SELECT
    worker_id,
    team_name,
    digest_sha256s
FROM view_type_change_test.worker_digests;

COMMENT ON VIEW view_type_change_test.worker_summary IS 'Worker summary';
`

const viewTypeIdempotentSchema = `
CREATE TABLE public.view_type_bound_items (
    id BIGINT PRIMARY KEY,
    val TEXT NOT NULL
);

CREATE TABLE view_type_idempotent_test.view_type_bound_items (
    id BIGINT PRIMARY KEY,
    val INTEGER NOT NULL
);

CREATE TABLE view_type_idempotent_test.expr_source (
    id BIGINT PRIMARY KEY,
    small_col SMALLINT,
    date_col DATE,
    flag BOOLEAN NOT NULL,
    varchar_col VARCHAR(50),
    a TEXT NOT NULL,
    b TEXT NOT NULL
);

CREATE TABLE view_type_idempotent_test.union_left (
    id BIGINT PRIMARY KEY,
    small_col SMALLINT NOT NULL,
    label VARCHAR(50) NOT NULL
);

CREATE TABLE view_type_idempotent_test.union_right (
    id BIGINT PRIMARY KEY,
    int_col INTEGER NOT NULL,
    label TEXT NOT NULL
);

CREATE VIEW view_type_idempotent_test.v_promoted_exprs AS
SELECT
    id,
    COALESCE(small_col, 0) AS small_or_zero,
    COALESCE(date_col, now()) AS date_or_now,
    CASE WHEN flag THEN varchar_col ELSE a || b END AS label_or_concat,
    NULLIF(varchar_col, '') AS non_empty_varchar
FROM view_type_idempotent_test.expr_source;

CREATE VIEW view_type_idempotent_test.v_bound AS
SELECT
    id,
    val
FROM public.view_type_bound_items;

CREATE VIEW view_type_idempotent_test.v_union_promoted AS
SELECT l.id, l.label FROM view_type_idempotent_test.union_left AS l
UNION ALL
SELECT r.id, r.label FROM view_type_idempotent_test.union_right AS r;

CREATE VIEW view_type_idempotent_test.v_union_int_promoted AS
SELECT l.id, l.small_col AS amount FROM view_type_idempotent_test.union_left AS l
UNION ALL
SELECT r.id, r.int_col AS amount FROM view_type_idempotent_test.union_right AS r;
`
