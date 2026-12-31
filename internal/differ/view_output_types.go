package differ

import (
	"maps"
	"sort"
	"strconv"
	"strings"

	pgquery "github.com/pganalyze/pg_query_go/v6"

	"github.com/accented-ai/pgtofu/internal/postgresparse"
	"github.com/accented-ai/pgtofu/internal/schema"
)

type viewOutputColumn struct {
	name          string
	col           *schema.Column
	isUntypedNull bool
}

type viewRelation struct {
	schemaName string
	alias      string
	columns    []viewOutputColumn
}

type viewTypeResolvers struct {
	current *viewTypeResolver
	desired *viewTypeResolver
}

type viewTypeResolver struct {
	db             *schema.Database
	tables         map[string]*schema.Table
	views          map[string]*schema.View
	matViews       map[string]*schema.MaterializedView
	viewOutputs    map[string][]viewOutputColumn
	resolvingViews map[string]bool
}

func newViewTypeResolvers(current, desired *schema.Database) *viewTypeResolvers {
	if current == nil || desired == nil {
		return nil
	}

	return &viewTypeResolvers{
		current: newViewTypeResolver(current),
		desired: newViewTypeResolver(desired),
	}
}

func (r *viewTypeResolvers) outputTypesChange(current, desired schema.View) bool {
	if r == nil {
		return false
	}

	currentOutputs := r.current.resolveViewOutputs(current)
	desiredOutputs := r.desired.resolveViewOutputs(desired)

	if len(currentOutputs) == 0 || len(desiredOutputs) == 0 {
		return false
	}

	if len(currentOutputs) != len(desiredOutputs) {
		return true
	}

	for index := range currentOutputs {
		curType := currentOutputs[index].col
		desType := desiredOutputs[index].col

		if curType == nil || desType == nil {
			continue
		}

		if !viewColumnTypesEqual(curType, desType) {
			return true
		}
	}

	return false
}

func effectiveViewDefinition(definition, bound string) string {
	if bound != "" {
		return bound
	}

	return definition
}

func newViewTypeResolver(db *schema.Database) *viewTypeResolver {
	resolver := &viewTypeResolver{
		db:             db,
		tables:         make(map[string]*schema.Table, len(db.Tables)),
		views:          make(map[string]*schema.View, len(db.Views)),
		matViews:       make(map[string]*schema.MaterializedView, len(db.MaterializedViews)),
		viewOutputs:    make(map[string][]viewOutputColumn),
		resolvingViews: make(map[string]bool),
	}

	for i := range db.Tables {
		key := strings.ToLower(db.Tables[i].QualifiedName())
		resolver.tables[key] = &db.Tables[i]
	}

	for i := range db.Views {
		key := strings.ToLower(db.Views[i].QualifiedName())
		resolver.views[key] = &db.Views[i]
	}

	for i := range db.MaterializedViews {
		key := strings.ToLower(db.MaterializedViews[i].QualifiedName())
		resolver.matViews[key] = &db.MaterializedViews[i]
	}

	return resolver
}

func (r *viewTypeResolver) resolveViewOutputs(view schema.View) []viewOutputColumn {
	def := effectiveViewDefinition(view.Definition, view.BoundDefinition())
	key := strings.ToLower(view.QualifiedName())

	if key != "" {
		if registered, exists := r.views[key]; exists &&
			effectiveViewDefinition(registered.Definition, registered.BoundDefinition()) == def {
			return r.resolveUpstreamView(key, view.Schema, def)
		}
	}

	return r.viewOutputColumns(view.Schema, def)
}

func (r *viewTypeResolver) viewOutputColumns(
	viewSchema, definition string,
) []viewOutputColumn {
	definition = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(definition), ";"))
	if definition == "" {
		return nil
	}

	tree, err := postgresparse.Parse(definition)
	if err != nil || len(tree.GetStmts()) != 1 {
		return nil
	}

	statement := tree.GetStmts()[0].GetStmt().GetSelectStmt()
	if statement == nil {
		return nil
	}

	return r.selectOutputColumns(viewSchema, statement, nil, nil)
}

func (r *viewTypeResolver) selectOutputColumns(
	viewSchema string,
	statement *pgquery.SelectStmt,
	ctes map[string][]viewOutputColumn,
	outerRelations []viewRelation,
) []viewOutputColumn {
	if statement == nil {
		return nil
	}

	if with := statement.GetWithClause(); with != nil {
		ctes = r.resolveCTEs(viewSchema, with, ctes)
	}

	if statement.GetOp() != pgquery.SetOperation_SETOP_NONE &&
		statement.GetLarg() != nil && statement.GetRarg() != nil {
		left := r.selectOutputColumns(viewSchema, statement.GetLarg(), ctes, outerRelations)
		right := r.selectOutputColumns(viewSchema, statement.GetRarg(), ctes, outerRelations)

		return mergeSetOpOutputColumns(left, right)
	}

	if len(statement.GetTargetList()) == 0 {
		return nil
	}

	relations, hasUsingOrNaturalJoin := r.collectFromRelations(
		viewSchema,
		statement.GetFromClause(),
		ctes,
		outerRelations,
	)

	outputs := make([]viewOutputColumn, 0, len(statement.GetTargetList()))
	for _, node := range statement.GetTargetList() {
		target := node.GetResTarget()
		if target == nil {
			return nil
		}

		if colRef := target.GetVal().GetColumnRef(); colRef != nil && isWildcardColumnRef(colRef) {
			expanded, ok := expandTargetWildcard(colRef, relations, hasUsingOrNaturalJoin)
			if !ok {
				return nil
			}

			outputs = append(outputs, expanded...)

			continue
		}

		name := target.GetName()
		if name == "" {
			name = postgresImplicitOutputName(target.GetVal())
		}

		val := target.GetVal()
		colType := resolveExprType(val, relations, outerRelations)
		outputs = append(outputs, viewOutputColumn{
			name:          strings.ToLower(name),
			col:           colType,
			isUntypedNull: colType == nil && isUntypedNullExpr(val),
		})
	}

	return outputs
}

func mergeSetOpOutputColumns(left, right []viewOutputColumn) []viewOutputColumn {
	if len(left) == 0 || len(left) != len(right) {
		return nil
	}

	merged := make([]viewOutputColumn, len(left))
	for i := range left {
		lcol, rcol := left[i], right[i]
		merged[i].name = lcol.name

		switch {
		case lcol.isUntypedNull && rcol.isUntypedNull:
			merged[i].isUntypedNull = true
		case lcol.isUntypedNull:
			merged[i].col = rcol.col
		case rcol.isUntypedNull:
			merged[i].col = lcol.col
		case lcol.col != nil && rcol.col != nil && viewColumnTypesEqual(lcol.col, rcol.col):
			merged[i].col = lcol.col
		}
	}

	return merged
}

func (r *viewTypeResolver) resolveCTEs(
	viewSchema string,
	with *pgquery.WithClause,
	parent map[string][]viewOutputColumn,
) map[string][]viewOutputColumn {
	ctes := maps.Clone(parent)
	if ctes == nil {
		ctes = make(map[string][]viewOutputColumn)
	}

	if with.GetRecursive() {
		for _, node := range with.GetCtes() {
			if cte := node.GetCommonTableExpr(); cte != nil {
				ctes[strings.ToLower(cte.GetCtename())] = nil
			}
		}
	}

	for _, node := range with.GetCtes() {
		cte := node.GetCommonTableExpr()
		if cte == nil || cte.GetCtequery() == nil {
			continue
		}

		var cols []viewOutputColumn
		if sel := cte.GetCtequery().GetSelectStmt(); sel != nil {
			cols = r.selectOutputColumns(viewSchema, sel, ctes, nil)
			cols = applyViewColumnAliases(cols, cte.GetAliascolnames())
		}

		ctes[strings.ToLower(cte.GetCtename())] = cols
	}

	return ctes
}

func (r *viewTypeResolver) collectFromRelations(
	viewSchema string,
	nodes []*pgquery.Node,
	ctes map[string][]viewOutputColumn,
	outerRelations []viewRelation,
) ([]viewRelation, bool) {
	var (
		relations             []viewRelation
		hasUsingOrNaturalJoin bool
	)

	for _, node := range nodes {
		r.appendFromNode(
			viewSchema,
			node,
			ctes,
			outerRelations,
			&relations,
			&hasUsingOrNaturalJoin,
		)
	}

	return relations, hasUsingOrNaturalJoin
}

func (r *viewTypeResolver) appendFromNode(
	viewSchema string,
	node *pgquery.Node,
	ctes map[string][]viewOutputColumn,
	outerRelations []viewRelation,
	relations *[]viewRelation,
	hasUsingOrNaturalJoin *bool,
) {
	if node == nil {
		return
	}

	if rv := node.GetRangeVar(); rv != nil {
		resolvedSchema, cols := r.resolveRangeVar(viewSchema, rv, ctes)
		aliasName := rv.GetRelname()

		if alias := rv.GetAlias(); alias != nil {
			if alias.GetAliasname() != "" {
				aliasName = alias.GetAliasname()
			}

			cols = applyViewColumnAliases(cols, alias.GetColnames())
		}

		*relations = append(*relations, viewRelation{
			schemaName: resolvedSchema,
			alias:      strings.ToLower(aliasName),
			columns:    cols,
		})

		return
	}

	if join := node.GetJoinExpr(); join != nil {
		if len(join.GetUsingClause()) > 0 || join.GetIsNatural() {
			*hasUsingOrNaturalJoin = true
		}

		r.appendFromNode(
			viewSchema,
			join.GetLarg(),
			ctes,
			outerRelations,
			relations,
			hasUsingOrNaturalJoin,
		)
		r.appendFromNode(
			viewSchema,
			join.GetRarg(),
			ctes,
			outerRelations,
			relations,
			hasUsingOrNaturalJoin,
		)

		return
	}

	if sub := node.GetRangeSubselect(); sub != nil {
		var subOuter []viewRelation
		if sub.GetLateral() {
			subOuter = append(append([]viewRelation(nil), *relations...), outerRelations...)
		} else {
			subOuter = outerRelations
		}

		var cols []viewOutputColumn
		if sel := sub.GetSubquery().GetSelectStmt(); sel != nil {
			cols = r.selectOutputColumns(viewSchema, sel, ctes, subOuter)
		}

		aliasName := ""
		if alias := sub.GetAlias(); alias != nil {
			aliasName = alias.GetAliasname()
			cols = applyViewColumnAliases(cols, alias.GetColnames())
		}

		*relations = append(*relations, viewRelation{
			alias:   strings.ToLower(aliasName),
			columns: cols,
		})

		return
	}

	if fn := node.GetRangeFunction(); fn != nil {
		aliasName := ""
		if alias := fn.GetAlias(); alias != nil {
			aliasName = alias.GetAliasname()
		}

		*relations = append(*relations, viewRelation{
			alias: strings.ToLower(aliasName),
		})
	}
}

func (r *viewTypeResolver) resolveRangeVar(
	viewSchema string,
	relation *pgquery.RangeVar,
	ctes map[string][]viewOutputColumn,
) (string, []viewOutputColumn) {
	relName := relation.GetRelname()
	relSchema := relation.GetSchemaname()

	if relSchema != "" {
		key := strings.ToLower(schema.QualifiedName(relSchema, relName))
		cols, _ := r.lookupCatalogRelation(key)

		return strings.ToLower(relSchema), cols
	}

	if cteCols, exists := ctes[strings.ToLower(relName)]; exists {
		return "", cteCols
	}

	if viewSchema != "" {
		key := strings.ToLower(schema.QualifiedName(viewSchema, relName))
		if cols, found := r.lookupCatalogRelation(key); found {
			return strings.ToLower(viewSchema), cols
		}
	}

	if !strings.EqualFold(viewSchema, schema.DefaultSchema) {
		key := strings.ToLower(schema.QualifiedName(schema.DefaultSchema, relName))
		if cols, found := r.lookupCatalogRelation(key); found {
			return schema.DefaultSchema, cols
		}
	}

	return "", nil
}

func (r *viewTypeResolver) lookupCatalogRelation(qualifiedKey string) ([]viewOutputColumn, bool) {
	if table, exists := r.tables[qualifiedKey]; exists {
		return tableOutputColumns(table), true
	}

	if view, exists := r.views[qualifiedKey]; exists {
		def := effectiveViewDefinition(view.Definition, view.BoundDefinition())
		return r.resolveUpstreamView(qualifiedKey, view.Schema, def), true
	}

	if mv, exists := r.matViews[qualifiedKey]; exists {
		def := effectiveViewDefinition(mv.Definition, mv.BoundDefinition())
		return r.resolveUpstreamView(qualifiedKey, mv.Schema, def), true
	}

	return nil, false
}

func (r *viewTypeResolver) resolveUpstreamView(
	key, viewSchema, definition string,
) []viewOutputColumn {
	if cached, exists := r.viewOutputs[key]; exists {
		return cached
	}

	if r.resolvingViews[key] {
		return nil
	}

	r.resolvingViews[key] = true
	defer delete(r.resolvingViews, key)

	outputs := r.viewOutputColumns(viewSchema, definition)
	r.viewOutputs[key] = outputs

	return outputs
}

func tableOutputColumns(table *schema.Table) []viewOutputColumn {
	ordered := append([]schema.Column(nil), table.Columns...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].Position < ordered[j].Position
	})

	outputs := make([]viewOutputColumn, 0, len(ordered))
	for i := range ordered {
		col := normalizeViewColumnType(&ordered[i])
		outputs = append(outputs, viewOutputColumn{
			name: strings.ToLower(ordered[i].Name),
			col:  col,
		})
	}

	return outputs
}

func applyViewColumnAliases(
	columns []viewOutputColumn,
	aliases []*pgquery.Node,
) []viewOutputColumn {
	if len(aliases) == 0 || len(columns) == 0 {
		return columns
	}

	if len(aliases) > len(columns) {
		return nil
	}

	renamed := append([]viewOutputColumn(nil), columns...)

	for index, node := range aliases {
		str := node.GetString_()
		if str == nil {
			return nil
		}

		renamed[index].name = strings.ToLower(str.GetSval())
	}

	return renamed
}

func isWildcardColumnRef(ref *pgquery.ColumnRef) bool {
	fields := ref.GetFields()
	return len(fields) > 0 && fields[len(fields)-1].GetAStar() != nil
}

func expandTargetWildcard(
	ref *pgquery.ColumnRef,
	relations []viewRelation,
	hasUsingOrNaturalJoin bool,
) ([]viewOutputColumn, bool) {
	fields := ref.GetFields()

	switch len(fields) {
	case 1:
		if len(relations) == 0 || hasUsingOrNaturalJoin {
			return nil, false
		}

		var expanded []viewOutputColumn

		for _, rel := range relations {
			if len(rel.columns) == 0 {
				return nil, false
			}

			expanded = append(expanded, rel.columns...)
		}

		return expanded, true
	case 2:
		if fields[0].GetString_() == nil {
			return nil, false
		}

		alias := strings.ToLower(fields[0].GetString_().GetSval())

		return expandQualifiedWildcard("", alias, relations)
	case 3:
		if fields[0].GetString_() == nil || fields[1].GetString_() == nil {
			return nil, false
		}

		schemaName := strings.ToLower(fields[0].GetString_().GetSval())
		alias := strings.ToLower(fields[1].GetString_().GetSval())

		return expandQualifiedWildcard(schemaName, alias, relations)
	default:
		return nil, false
	}
}

func expandQualifiedWildcard(
	schemaName, alias string,
	relations []viewRelation,
) ([]viewOutputColumn, bool) {
	var matched []viewOutputColumn

	matchCount := 0

	for _, rel := range relations {
		if !relationMatchesQualifier(rel, schemaName, alias) {
			continue
		}

		matchCount++
		matched = rel.columns
	}

	if matchCount != 1 || len(matched) == 0 {
		return nil, false
	}

	return matched, true
}

func isUntypedNullExpr(node *pgquery.Node) bool {
	if node == nil {
		return false
	}

	aconst := node.GetAConst()

	return aconst != nil && aconst.GetIsnull()
}

func resolveExprType(
	node *pgquery.Node,
	relations, outerRelations []viewRelation,
) *schema.Column {
	if node == nil {
		return nil
	}

	if colRef := node.GetColumnRef(); colRef != nil {
		return resolveColumnRefType(colRef, relations, outerRelations)
	}

	if cast := node.GetTypeCast(); cast != nil {
		return columnFromPostgresTypeName(cast.GetTypeName())
	}

	if collate := node.GetCollateClause(); collate != nil {
		return resolveExprType(collate.GetArg(), relations, outerRelations)
	}

	if coalesce := node.GetCoalesceExpr(); coalesce != nil {
		return resolveUniformExprTypes(coalesce.GetArgs(), relations, outerRelations)
	}

	if caseExpr := node.GetCaseExpr(); caseExpr != nil {
		branches := make([]*pgquery.Node, 0, len(caseExpr.GetArgs())+1)
		for _, arg := range caseExpr.GetArgs() {
			if when := arg.GetCaseWhen(); when != nil {
				branches = append(branches, when.GetResult())
			}
		}

		if caseExpr.GetDefresult() != nil {
			branches = append(branches, caseExpr.GetDefresult())
		}

		return resolveUniformExprTypes(branches, relations, outerRelations)
	}

	return nil
}

func resolveUniformExprTypes(
	nodes []*pgquery.Node,
	relations, outerRelations []viewRelation,
) *schema.Column {
	var resolved *schema.Column

	for _, node := range nodes {
		if isUntypedNullExpr(node) {
			continue
		}

		col := resolveExprType(node, relations, outerRelations)
		if col == nil {
			return nil
		}

		if resolved == nil {
			resolved = col
			continue
		}

		if !viewColumnTypesEqual(resolved, col) {
			return nil
		}
	}

	return resolved
}

func resolveColumnRefType(
	ref *pgquery.ColumnRef,
	relations, outerRelations []viewRelation,
) *schema.Column {
	fields := ref.GetFields()

	var schemaName, alias, colName string

	switch len(fields) {
	case 1:
		if fields[0].GetString_() == nil {
			return nil
		}

		colName = strings.ToLower(fields[0].GetString_().GetSval())
	case 2:
		if fields[0].GetString_() == nil || fields[1].GetString_() == nil {
			return nil
		}

		alias = strings.ToLower(fields[0].GetString_().GetSval())
		colName = strings.ToLower(fields[1].GetString_().GetSval())
	case 3:
		if fields[0].GetString_() == nil ||
			fields[1].GetString_() == nil ||
			fields[2].GetString_() == nil {
			return nil
		}

		schemaName = strings.ToLower(fields[0].GetString_().GetSval())
		alias = strings.ToLower(fields[1].GetString_().GetSval())
		colName = strings.ToLower(fields[2].GetString_().GetSval())
	default:
		return nil
	}

	if col, matched := lookupColumnInRelations(schemaName, alias, colName, relations); matched {
		return col
	}

	col, _ := lookupColumnInRelations(schemaName, alias, colName, outerRelations)

	return col
}

func lookupColumnInRelations(
	schemaName, alias, colName string,
	relations []viewRelation,
) (*schema.Column, bool) {
	var (
		matchedRelation bool
		matchedColumn   bool
		resolved        *schema.Column
	)

	for _, rel := range relations {
		if alias != "" && !relationMatchesQualifier(rel, schemaName, alias) {
			continue
		}

		if alias != "" {
			matchedRelation = true
		}

		for _, col := range rel.columns {
			if col.name != colName {
				continue
			}

			if !matchedColumn {
				matchedColumn = true
				resolved = col.col

				continue
			}

			if resolved == nil || col.col == nil || !viewColumnTypesEqual(resolved, col.col) {
				return nil, true
			}
		}
	}

	if matchedColumn {
		return resolved, true
	}

	return nil, matchedRelation
}

func relationMatchesQualifier(rel viewRelation, schemaName, alias string) bool {
	if rel.alias != alias {
		return false
	}

	if schemaName == "" {
		return true
	}

	if rel.schemaName == schemaName {
		return true
	}

	return rel.schemaName == "" && schemaName == schema.DefaultSchema
}

func columnFromPostgresTypeName(typeName *pgquery.TypeName) *schema.Column {
	if typeName == nil || len(typeName.GetNames()) == 0 ||
		typeName.GetSetof() || typeName.GetPctType() {
		return nil
	}

	parts := make([]string, 0, len(typeName.GetNames()))
	for _, node := range typeName.GetNames() {
		str := node.GetString_()
		if str == nil || str.GetSval() == "" {
			return nil
		}

		parts = append(parts, strings.ToLower(str.GetSval()))
	}

	col := &schema.Column{
		DataType: strings.Join(parts, "."),
		IsArray:  len(typeName.GetArrayBounds()) > 0,
	}

	return normalizeViewColumnTypeWithMods(col, parsePostgresTypeMods(typeName.GetTypmods()))
}

func parsePostgresTypeMods(typmods []*pgquery.Node) []int {
	if len(typmods) == 0 {
		return nil
	}

	mods := make([]int, 0, len(typmods))
	for _, mod := range typmods {
		aconst := mod.GetAConst()
		if aconst == nil || aconst.GetIval() == nil {
			return nil
		}

		mods = append(mods, int(aconst.GetIval().GetIval()))
	}

	return mods
}

func applyTypeModifiers(col *schema.Column, mods []int) {
	if col.IsArray || len(mods) == 0 {
		return
	}

	normalizedType := NormalizeDataType(col.DataType)

	switch len(mods) {
	case 1:
		val := mods[0]

		switch {
		case normalizedType == "varchar" || normalizedType == "char" ||
			schema.IsBitStringType(normalizedType):
			col.MaxLength = &val
		case !isDateTimeType(normalizedType):
			col.Precision = &val
		}
	case 2:
		if normalizedType == "numeric" {
			prec := mods[0]
			scale := mods[1]
			col.Precision = &prec
			col.Scale = &scale
		}
	}
}

func normalizeViewColumnType(col *schema.Column) *schema.Column {
	return normalizeViewColumnTypeWithMods(col, nil)
}

func normalizeViewColumnTypeWithMods(col *schema.Column, mods []int) *schema.Column {
	if col == nil {
		return nil
	}

	normalized := *col
	dt := strings.TrimSpace(normalized.DataType)

	for strings.HasSuffix(dt, "[]") {
		normalized.IsArray = true
		dt = strings.TrimSpace(strings.TrimSuffix(dt, "[]"))
	}

	dtLower := strings.ToLower(dt)
	switch {
	case strings.HasPrefix(dtLower, "pg_catalog."):
		dt = dt[len("pg_catalog."):]
	case strings.HasPrefix(dtLower, "public."):
		dt = dt[len("public."):]
	}

	if len(mods) == 0 && normalized.MaxLength == nil && normalized.Precision == nil &&
		normalized.Scale == nil {
		if base, inlineMods, ok := parseInlineTypeModifiers(dt); ok {
			dt = base
			mods = inlineMods
		}
	}

	normalized.DataType = dt
	applyTypeModifiers(&normalized, mods)

	normalizedType := NormalizeDataType(normalized.DataType)
	if isDateTimeType(normalizedType) {
		normalized.Precision = nil
	}

	if normalizedType == "numeric" && normalized.Precision != nil && normalized.Scale == nil {
		zero := 0
		normalized.Scale = &zero
	}

	if normalized.IsArray {
		normalized.MaxLength = nil
		normalized.Precision = nil
		normalized.Scale = nil
	}

	return &normalized
}

func parseInlineTypeModifiers(dataType string) (string, []int, bool) {
	openIdx := strings.Index(dataType, "(")

	closeIdx := strings.LastIndex(dataType, ")")
	if openIdx <= 0 || closeIdx <= openIdx || closeIdx != len(dataType)-1 {
		return "", nil, false
	}

	base := strings.TrimSpace(dataType[:openIdx])
	parts := strings.Split(strings.TrimSpace(dataType[openIdx+1:closeIdx]), ",")

	if len(parts) != 1 && (len(parts) != 2 || NormalizeDataType(base) != "numeric") {
		return "", nil, false
	}

	mods := make([]int, 0, len(parts))
	for _, part := range parts {
		val, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil {
			return "", nil, false
		}

		mods = append(mods, val)
	}

	return base, mods, true
}

func isDateTimeType(normalizedType string) bool {
	switch normalizedType {
	case "timestamp without time zone",
		"timestamp with time zone",
		"time without time zone",
		"time with time zone",
		"interval":
		return true
	default:
		return false
	}
}

func viewColumnTypesEqual(current, desired *schema.Column) bool {
	return columnsHaveSameType(
		normalizeViewColumnType(current),
		normalizeViewColumnType(desired),
	)
}
