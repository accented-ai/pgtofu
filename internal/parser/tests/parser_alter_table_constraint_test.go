package parser_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/accented-ai/pgtofu/internal/parser"
	"github.com/accented-ai/pgtofu/internal/schema"
)

func parseDeferred(t *testing.T, sql string) (*parser.Parser, *schema.Database) {
	t.Helper()

	p := parser.New()
	db := &schema.Database{}
	require.NoError(t, p.ParseSQL(sql, db))
	require.NoError(t, p.ProcessDeferred(db))

	return p, db
}

func parseClean(t *testing.T, sql string) *schema.Database {
	t.Helper()

	p, db := parseDeferred(t, sql)
	require.Empty(t, p.GetErrors())
	require.Empty(t, p.GetWarnings())

	return db
}

func TestAddConstraintMatchesTableDeclaration(t *testing.T) {
	t.Parallel()

	const parents = `
		CREATE TABLE app.orgs (id uuid PRIMARY KEY);
		CREATE TABLE app.proposals (org_id uuid, id text, cycle_id text, PRIMARY KEY (org_id, id, cycle_id));`

	declared := parseClean(t, parents+`
		CREATE TABLE app.events (
			org_id uuid NOT NULL,
			proposal_id text,
			cycle_id text,
			kind integer,
			PRIMARY KEY (org_id, cycle_id),
			CONSTRAINT events_proposal_fkey FOREIGN KEY (org_id, proposal_id, cycle_id)
				REFERENCES app.proposals (org_id, id, cycle_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
			CHECK (kind > 0),
			UNIQUE (org_id, proposal_id),
			FOREIGN KEY (org_id) REFERENCES app.orgs,
			CONSTRAINT events_kind_excl EXCLUDE USING btree (kind WITH =)
		);`)

	// The ALTER statements precede the table, as a constraints file that sorts first would.
	altered := parseClean(t, `
		ALTER TABLE ONLY app.events ADD PRIMARY KEY (org_id, cycle_id);
		ALTER TABLE app.events ADD CONSTRAINT events_proposal_fkey FOREIGN KEY (org_id, proposal_id, cycle_id)
			REFERENCES app.proposals (org_id, id, cycle_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED;
		ALTER TABLE app.events ADD CHECK (kind > 0), ADD UNIQUE (org_id, proposal_id);
		ALTER TABLE app.events ADD FOREIGN KEY (org_id) REFERENCES app.orgs;
		ALTER TABLE app.events ADD CONSTRAINT events_kind_excl EXCLUDE USING btree (kind WITH =) -- one per kind
			;`+parents+`
		CREATE TABLE app.events (
			org_id uuid NOT NULL,
			proposal_id text,
			cycle_id text,
			kind integer
		);`)

	assert.Equal(t, declared.GetTable("app", "events"), altered.GetTable("app", "events"))
	assert.Len(t, altered.GetTable("app", "events").Constraints, 6)
}

func TestAddConstraintAcceptsATableNamedAdd(t *testing.T) {
	t.Parallel()

	db := parseClean(t, `CREATE TABLE "add" (id integer);
		ALTER TABLE "add" ADD CONSTRAINT add_id_check CHECK (id > 0);`)
	assert.Equal(t, "add_id_check", db.Tables[0].Constraints[0].Name)
}

func TestAddConstraintRejectsWhatItCannotRecord(t *testing.T) {
	t.Parallel()

	tests := []struct{ sql, message string }{
		{`ALTER TABLE missing ADD CHECK (id > 0);`, "table public.missing not found"},
		{
			`ALTER TABLE items ADD CONSTRAINT items_check CHECK (id > 0), ADD COLUMN ignored text;`,
			"separately from other ALTER TABLE actions",
		},
		{`ALTER TABLE items ADD CONSTRAINT items_pkey UNIQUE (id);`, "items_pkey already exists"},
		{`ALTER TABLE items ADD PRIMARY KEY (id);`, "already has a primary key"},
		{`ALTER TABLE items ADD CONSTRAINT items_key UNIQUE USING INDEX items_idx;`, "USING INDEX"},
		{`ALTER TABLE items ADD CHECK (id > 0) NOT VALID;`, "NOT VALID"},
		{`ALTER TABLE items ADD CHECK (id > 0) NO INHERIT;`, "NO INHERIT"},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			t.Parallel()

			p, db := parseDeferred(t, `CREATE TABLE items (id integer PRIMARY KEY);`+tt.sql)
			require.Len(t, p.GetErrors(), 1)
			assert.Contains(t, p.GetErrors()[0].Message, tt.message)
			assert.Len(t, db.Tables[0].Constraints, 1)
		})
	}
}

func TestAddConstraintKeepsStateAcrossCallsAndInResults(t *testing.T) {
	t.Parallel()

	p := parser.New()
	db := &schema.Database{}
	require.NoError(t, p.ParseSQL(`CREATE TABLE items (id integer, n integer);
		ALTER TABLE items ADD CONSTRAINT items_id_check CHECK (id > 0 -- positive, always
			AND n > 0);`, db))
	require.NoError(t, p.ParseSQL(`ALTER TABLE items ADD CONSTRAINT items_n_key UNIQUE (n);
		ALTER TABLE missing ADD CHECK (id > 0);
		ALTER TABLE IF EXISTS absent ADD CHECK (id > 0);`, db))
	require.NoError(t, p.ProcessDeferred(db))
	require.Len(t, p.GetErrors(), 1)
	assert.Contains(t, p.GetErrors()[0].Message, "public.missing not found")

	declared := parseClean(t, `CREATE TABLE items (id integer, n integer,
		CONSTRAINT items_id_check CHECK (id > 0 -- positive, always
			AND n > 0),
		CONSTRAINT items_n_key UNIQUE (n));`)
	assert.Equal(t, declared.Tables[0].Constraints, db.Tables[0].Constraints)

	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "tables"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tables", "a.sql"),
		[]byte(`ALTER TABLE missing ADD CHECK (id > 0);`), 0o600))

	result, err := parser.New().ParseDirectory(dir)
	require.NoError(t, err)
	assert.True(t, result.HasErrors())
}

func TestAddConstraintAvoidsIndexNames(t *testing.T) {
	t.Parallel()

	db := parseClean(t, `CREATE TABLE t (id integer);
		CREATE UNIQUE INDEX t_id_key ON t (id);
		ALTER TABLE t ADD UNIQUE (id);`)
	assert.Equal(t, "t_id_key1", db.Tables[0].Constraints[0].Name)

	p, _ := parseDeferred(t, `CREATE TABLE t (id integer);
		CREATE UNIQUE INDEX t_id_key ON t (id);
		ALTER TABLE t ADD CONSTRAINT t_id_key UNIQUE (id);`)
	require.Len(t, p.GetErrors(), 1)
	assert.Contains(t, p.GetErrors()[0].Message, "t_id_key already exists")
}

func TestUnsupportedAlterTableActionWarns(t *testing.T) {
	t.Parallel()

	p, _ := parseDeferred(t, `CREATE TABLE items (id integer);
		ALTER TABLE items ALTER COLUMN id SET STATISTICS 100;`)
	require.Empty(t, p.GetErrors())
	require.Len(t, p.GetWarnings(), 1)
	assert.Contains(t, p.GetWarnings()[0].Message, "unsupported ALTER TABLE action")
	assert.Equal(t, 2, p.GetWarnings()[0].Line)
}
