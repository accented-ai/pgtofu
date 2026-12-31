package generator_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestViewOutputTypeChangeRebuildsWithSecurityInvokerAndComments(t *testing.T) {
	t.Parallel()

	current := foreignKeySchema(t, `
CREATE TABLE public.workers (
    worker_id BIGINT PRIMARY KEY,
    digest_sha256 BYTEA
);
CREATE VIEW public.worker_digests WITH (security_invoker = true) AS
SELECT
    w.worker_id,
    w.digest_sha256
FROM workers AS w;
COMMENT ON VIEW public.worker_digests IS 'Worker digests';
CREATE VIEW public.worker_summary WITH (security_invoker = true) AS
SELECT
    d.worker_id,
    d.digest_sha256
FROM worker_digests AS d;
COMMENT ON VIEW public.worker_summary IS 'Worker summary';
`)
	desired := foreignKeySchema(t, `
CREATE TABLE public.workers (
    worker_id BIGINT PRIMARY KEY,
    digest_sha256s BYTEA[]
);
CREATE VIEW public.worker_digests WITH (security_invoker = true) AS
SELECT
    w.worker_id,
    w.digest_sha256s
FROM workers AS w;
COMMENT ON VIEW public.worker_digests IS 'Worker digests';
CREATE VIEW public.worker_summary WITH (security_invoker = true) AS
SELECT
    d.worker_id,
    d.digest_sha256s
FROM worker_digests AS d;
COMMENT ON VIEW public.worker_summary IS 'Worker summary';
`)

	for _, maxOperations := range []int{1, 50} {
		t.Run(fmt.Sprintf("max_ops_%d", maxOperations), func(t *testing.T) {
			t.Parallel()

			up, down := foreignKeyMigrationSQL(t, current, desired, maxOperations)

			assert.NotContains(t, up, "ALTER VIEW")
			assert.NotContains(t, up, "CREATE OR REPLACE VIEW")
			assert.NotContains(t, down, "ALTER VIEW")
			assert.NotContains(t, down, "CREATE OR REPLACE VIEW")

			requireSQLBefore(
				t,
				up,
				"DROP VIEW IF EXISTS public.worker_summary",
				"DROP VIEW IF EXISTS public.worker_digests",
			)
			requireSQLBefore(
				t,
				up,
				"DROP VIEW IF EXISTS public.worker_digests",
				"DROP COLUMN IF EXISTS digest_sha256",
			)
			requireSQLBefore(
				t,
				up,
				"ADD COLUMN digest_sha256s",
				"CREATE VIEW public.worker_digests WITH (security_invoker = true)",
			)
			requireSQLBefore(
				t,
				up,
				"DROP VIEW IF EXISTS public.worker_digests",
				"CREATE VIEW public.worker_digests WITH (security_invoker = true)",
			)
			requireSQLBefore(
				t,
				up,
				"CREATE VIEW public.worker_digests WITH (security_invoker = true)",
				"CREATE VIEW public.worker_summary WITH (security_invoker = true)",
			)

			requireSQLBefore(
				t,
				down,
				"DROP VIEW IF EXISTS public.worker_summary",
				"DROP VIEW IF EXISTS public.worker_digests",
			)
			requireSQLBefore(
				t,
				down,
				"DROP VIEW IF EXISTS public.worker_digests",
				"DROP COLUMN IF EXISTS digest_sha256s",
			)
			requireSQLBefore(
				t,
				down,
				"ADD COLUMN digest_sha256 BYTEA",
				"CREATE VIEW public.worker_digests WITH (security_invoker = true)",
			)
			requireSQLBefore(
				t,
				down,
				"DROP VIEW IF EXISTS public.worker_digests",
				"CREATE VIEW public.worker_digests WITH (security_invoker = true)",
			)
			requireSQLBefore(
				t,
				down,
				"CREATE VIEW public.worker_digests WITH (security_invoker = true)",
				"CREATE VIEW public.worker_summary WITH (security_invoker = true)",
			)

			for direction, sql := range map[string]string{"up": up, "down": down} {
				assert.Contains(
					t,
					sql,
					"COMMENT ON VIEW public.worker_digests IS 'Worker digests'",
					direction,
				)
				assert.Contains(
					t,
					sql,
					"COMMENT ON VIEW public.worker_summary IS 'Worker summary'",
					direction,
				)
			}
		})
	}
}
