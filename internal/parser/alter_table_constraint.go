package parser

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	pgquery "github.com/pganalyze/pg_query_go/v6"

	"github.com/accented-ai/pgtofu/internal/postgresparse"
	"github.com/accented-ai/pgtofu/internal/schema"
	"github.com/accented-ai/pgtofu/internal/util"
)

// deferredConstraints holds the constraints of one ALTER TABLE ... ADD statement until
// every file is parsed, so the statement may precede its table's CREATE TABLE.
type deferredConstraints struct {
	schema, table string
	constraints   []schema.Constraint
	file, sql     string
	line          int
	missingOK     bool
}

// parseAddConstraints records ALTER TABLE ... ADD [CONSTRAINT name] constraints so they
// reach the desired schema exactly as if declared in CREATE TABLE.
func (p *Parser) parseAddConstraints(sql string, line int) (bool, error) {
	tree, err := postgresparse.Parse(sql)
	if err != nil {
		return false, util.WrapError("parse ALTER TABLE", err)
	}

	if len(tree.GetStmts()) != 1 {
		return false, errors.New("expected one ALTER TABLE statement")
	}

	statement := tree.GetStmts()[0].GetStmt().GetAlterTableStmt()
	if statement == nil || statement.GetObjtype() != pgquery.ObjectType_OBJECT_TABLE {
		return false, nil
	}

	var nodes []*pgquery.Constraint

	for _, node := range statement.GetCmds() {
		cmd := node.GetAlterTableCmd()
		if cmd.GetSubtype() == pgquery.AlterTableType_AT_AddConstraint {
			nodes = append(nodes, cmd.GetDef().GetConstraint())
		}
	}

	if len(nodes) == 0 {
		return false, nil
	}

	if len(nodes) != len(statement.GetCmds()) {
		return true, errors.New("declare ADD CONSTRAINT separately from other ALTER TABLE actions")
	}

	tokens, err := NewLexer(sql).Tokenize()
	if err != nil {
		return true, err
	}

	constraints := make([]schema.Constraint, 0, len(nodes))

	for _, node := range nodes {
		if err := checkRecordable(node); err != nil {
			return true, err
		}

		constraint, err := p.parseConstraint(constraintText(sql, tokens, int(node.GetLocation())))
		if err != nil {
			return true, WrapParseError(err, "parsing added constraint")
		}

		constraints = append(constraints, constraint)
	}

	relation := statement.GetRelation()
	ctx := p.ensureContext()
	ctx.constraints = append(ctx.constraints, deferredConstraints{
		schema:      relation.GetSchemaname(),
		table:       relation.GetRelname(),
		constraints: constraints,
		file:        ctx.currentFile,
		sql:         sql,
		line:        line,
		missingOK:   statement.GetMissingOk(),
	})
	p.constraints = ctx.constraints

	return true, nil
}

// checkRecordable refuses constraint properties that the schema model cannot hold, so
// they are never silently replaced by an ordinary validated constraint.
func checkRecordable(node *pgquery.Constraint) error {
	switch {
	case node.GetIndexname() != "":
		return errors.New("ADD CONSTRAINT ... USING INDEX is not supported; declare the columns")
	case node.GetSkipValidation():
		return errors.New("NOT VALID constraints are not supported")
	case node.GetIsNoInherit():
		return errors.New("NO INHERIT constraints are not supported")
	default:
		return nil
	}
}

// constraintText returns the constraint that starts at location, without its delimiter
// and with comments stripped as CREATE TABLE strips them.
func constraintText(sql string, tokens []Token, location int) string {
	end := len(sql)
	depth := 0

	for _, token := range tokens {
		if token.Start < location || token.Type == TokenComment {
			continue
		}

		switch token.Type {
		case TokenLParen:
			depth++
		case TokenRParen:
			depth--
		case TokenComma, TokenSemicolon, TokenEOF:
			if depth == 0 {
				return strings.TrimSpace(stripComments(sql[location:end]))
			}
		}

		end = token.End
	}

	return strings.TrimSpace(stripComments(sql[location:end]))
}

func (p *Parser) attachDeferredConstraints(db *schema.Database) {
	ctx := p.ensureContext()

	for _, deferred := range ctx.constraints {
		if err := p.attachConstraints(db, deferred); err != nil {
			ctx.errors = append(ctx.errors, ParseError{
				File:    deferred.file,
				Line:    deferred.line,
				Message: err.Error(),
				SQL:     deferred.sql,
				Cause:   err,
			})
		}
	}

	ctx.constraints = nil
	p.constraints = nil
	p.errors = ctx.errors
}

func (p *Parser) attachConstraints(db *schema.Database, deferred deferredConstraints) error {
	table := db.GetTable(deferred.schema, deferred.table)
	if table == nil && deferred.missingOK {
		return nil
	}

	if table == nil {
		return fmt.Errorf("table %s not found for ADD CONSTRAINT",
			schema.QualifiedName(deferred.schema, deferred.table))
	}

	// Constraint and index names share one namespace per schema in PostgreSQL.
	reserved := make(
		[]string,
		0,
		len(table.Constraints)+len(table.Indexes)+len(deferred.constraints),
	)
	hasPrimaryKey := table.GetPrimaryKey() != nil

	for _, existing := range table.Constraints {
		reserved = append(reserved, existing.Name)
	}

	for _, index := range table.Indexes {
		reserved = append(reserved, index.Name)
	}

	for _, constraint := range deferred.constraints {
		if constraint.Name != "" {
			if slices.Contains(reserved, constraint.Name) {
				return fmt.Errorf(
					"constraint %s already exists on %s",
					constraint.Name,
					table.QualifiedName(),
				)
			}

			reserved = append(reserved, constraint.Name)
		}

		if constraint.Type == schema.ConstraintPrimaryKey {
			if hasPrimaryKey {
				return fmt.Errorf("%s already has a primary key", table.QualifiedName())
			}

			hasPrimaryKey = true
		}
	}

	nameAllocator := schema.NewIdentifierAllocator(reserved...)

	for _, constraint := range deferred.constraints {
		p.finalizeConstraint(table, &constraint, nameAllocator)
		table.Constraints = append(table.Constraints, constraint)
	}

	return nil
}
