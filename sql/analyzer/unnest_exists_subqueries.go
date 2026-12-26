// Copyright 2022 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package analyzer

import (
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type aliasDisambiguator struct {
	n                   sql.Node
	scope               *plan.Scope
	aliases             *TableAliases
	disambiguationIndex int
}

func (ad *aliasDisambiguator) GetAliases(ctx *sql.Context) (TableAliases, error) {
	if ad.aliases == nil {
		aliases, err := getTableAliases(ctx, ad.n, ad.scope)
		if err != nil {
			return TableAliases{}, err
		}
		ad.aliases = &aliases
	}
	return *ad.aliases, nil
}

func (ad *aliasDisambiguator) Disambiguate(ctx *sql.Context, alias string) (string, error) {
	nodeAliases, err := ad.GetAliases(ctx)
	if err != nil {
		return "", err
	}

	// all renamed aliases will be of the form <alias>_<disambiguationIndex++>
	for {
		ad.disambiguationIndex++
		aliasName := fmt.Sprintf("%s_%d", alias, ad.disambiguationIndex)
		if _, ok, err := nodeAliases.resolveName(aliasName); !ok {
			if err != nil {
				return "", err
			}
			return aliasName, nil
		}
	}
}

func newAliasDisambiguator(n sql.Node, scope *plan.Scope) *aliasDisambiguator {
	return &aliasDisambiguator{n: n, scope: scope}
}

// unnestExistsSubqueries merges a WHERE EXISTS subquery scope with its outer
// scope when the subquery filters on columns from the outer scope.
//
// For example:
// select * from a where exists (select 1 from b where a.x = b.x)
// =>
// select * from a semi join b on a.x = b.x
func unnestExistsSubqueries(
	ctx *sql.Context,
	a *Analyzer,
	n sql.Node,
	scope *plan.Scope,
	_ RuleSelector,
	qFlags *sql.QueryFlags,
) (sql.Node, transform.TreeIdentity, error) {
	if !qFlags.SubqueryIsSet() {
		return n, transform.SameTree, nil
	}
	aliasDisambig := newAliasDisambiguator(n, scope)
	return unnestSelectExistsHelper(ctx, scope, a, n, aliasDisambig, qFlags)
}

func unnestSelectExistsHelper(ctx *sql.Context, scope *plan.Scope, a *Analyzer, n sql.Node, aliasDisambig *aliasDisambiguator, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	return transform.Node(ctx, n, func(ctx *sql.Context, n sql.Node) (sql.Node, transform.TreeIdentity, error) {
		f, ok := n.(*plan.Filter)
		if !ok {
			return n, transform.SameTree, nil
		}
		return unnestExistSubqueries(ctx, scope, a, f, aliasDisambig, qFlags)
	})
}

// showOuterScope returns |n|, the query of a subquery expression, with outer scope visibility for the derived tables in
// it that read the outer columns |corr|. They normally get it when the subquery is analyzed, but inside a set operation it becomes a join before that.
func showOuterScope(ctx *sql.Context, n sql.Node, corr sql.ColSet) (sql.Node, error) {
	n, _, err := transform.NodeWithOpaque(ctx, n, func(ctx *sql.Context, n sql.Node) (sql.Node, transform.TreeIdentity, error) {
		sqa, ok := n.(*plan.SubqueryAlias)
		if !ok || sqa.OuterScopeVisibility || !sqa.Correlated.Intersects(corr) {
			return n, transform.SameTree, nil
		}
		visible := *sqa
		visible.OuterScopeVisibility = true
		return &visible, transform.NewTree, nil
	})
	return n, err
}

// simplifyPartialJoinParents discards nodes that will not affect an existence check.
func simplifyPartialJoinParents(n sql.Node) (sql.Node, bool) {
	ret := n
	// TODO: This should probably be a transform since we could have multiple layers of these types of nodes wrapped
	//  together.
	for {
		switch n := ret.(type) {
		case *plan.Having:
			return nil, false
		case *plan.GroupBy:
			// An aggregate without grouping expressions produces one row even when its child is empty. Removing it
			// would therefore change the result of the existence check.
			if len(n.GroupByExprs) == 0 {
				return nil, false
			}
			ret = n.Child
		case *plan.TableCountLookup:
			// This stands for such an aggregate, and is not a table that can be joined.
			return nil, false
		case *plan.Project, *plan.Sort, *plan.Distinct, *plan.TopN, *plan.Limit, *plan.Window:
			// TODO: In most cases, it's necessary to remove *plan.Limit because child Filter nodes will have been
			//  hoisted out. But what if Limit.Limit evals to 0? https://github.com/dolthub/dolt/issues/10493
			ret = n.Children()[0]
		default:
			return ret, true
		}
	}
}

// unnestExistSubqueries scans a filter for [NOT] WHERE EXISTS, and then attempts to
// extract the subquery, correlated filters, a modified outer scope (net subquery and filters),
// and the new target joinType
func unnestExistSubqueries(ctx *sql.Context, scope *plan.Scope, a *Analyzer, filter *plan.Filter, aliasDisambig *aliasDisambiguator, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	ret := filter.Child
	var retFilters []sql.Expression
	same := transform.SameTree
	for _, f := range expression.SplitConjunction(ctx, filter.Expression) {
		var s *hoistSubquery
		var err error

		// match subquery expression
		joinType := plan.JoinTypeSemi
		var sq *plan.Subquery
		switch e := f.(type) {
		case *plan.ExistsSubquery:
			sq = e.Query
		case *expression.Not:
			if esq, ok := e.Child.(*plan.ExistsSubquery); ok {
				sq = esq.Query
				joinType = plan.JoinTypeAntiIncludeNulls
			}
		default:
		}
		if sq == nil {
			retFilters = append(retFilters, f)
			continue
		}

		// try to decorrelate
		// TODO: We're currently not able to decorrelate outer columns because we are pushing outerscope/correlated
		//  filters below SubqueryAliases. We likely need to rearrange the ordering of our rules.
		//  https://github.com/dolthub/dolt/issues/10490
		s, err = decorrelateOuterCols(ctx, sq.Query, aliasDisambig, sq.Correlated())
		if err != nil {
			return nil, transform.SameTree, err
		}

		if s == nil {
			retFilters = append(retFilters, f)
			continue
		}

		// The sides of a set operation cannot read the row on the left of a join, so one that is correlated is evaluated
		// for each row instead.
		if hasCorrelatedSetOp(ctx, s.inner, sq.Correlated()) {
			retFilters = append(retFilters, f)
			continue
		}

		// recurse
		if s.inner != nil {
			s.inner, _, err = unnestSelectExistsHelper(ctx, scope.NewScopeFromSubqueryExpression(filter, sq.Correlated()), a, s.inner, aliasDisambig, qFlags)
			if err != nil {
				return nil, transform.SameTree, err
			}
		}

		// TODO: This should be done by walking the entire node instead of just checking the top node. What if we have
		//  a join where one side is a cacheable SQA and the other side is an uncacheable SQA? We should be able to
		//  detect that.
		if sqa, ok := s.inner.(*plan.SubqueryAlias); ok {
			if !sqa.CanCacheResults() {
				return filter, transform.SameTree, nil
			}
		}

		// if we reached here, |s| contains the state we need to
		// decorrelate the subquery expression into a new node
		same = transform.NewTree
		if s.inner != nil {
			s.inner, err = showOuterScope(ctx, s.inner, sq.Correlated())
			if err != nil {
				return nil, transform.SameTree, err
			}
		}
		var comment string
		if c, ok := ret.(sql.CommentedNode); ok {
			comment = c.Comment()
		}

		if s.emptyScope {
			switch joinType {
			case plan.JoinTypeAntiIncludeNulls:
				// ret will be all rows
			case plan.JoinTypeSemi:
				ret = plan.NewEmptyTableWithSchema(ret.Schema(ctx))
			default:
				return filter, transform.SameTree, fmt.Errorf("hoistSelectExists failed on unexpected join type")
			}
			continue
		}

		// The right side of a semi or anti join cannot read the row on the left. Only a lateral join can, which is
		// used for a semi join without a condition.
		if (len(s.joinFilters) > 0 || joinType != plan.JoinTypeSemi) &&
			hasCorrelatedSubqueryAlias(ctx, s.inner, sq.Correlated()) {
			retFilters = append(retFilters, f)
			continue
		}

		if len(s.joinFilters) == 0 {
			// TODO: this is unsafe to do if query was originally wrapped in a Limit that evaluates to zero
			//   https://github.com/dolthub/dolt/issues/10493
			limited := plan.NewLimit(expression.NewLiteral(1, types.Int64), s.inner)
			switch joinType {
			case plan.JoinTypeAntiIncludeNulls:
				ret = plan.NewAntiJoinIncludingNulls(ctx, ret, limited, nil).WithComment(comment)
				qFlags.Set(sql.QFlagInnerJoin)
			case plan.JoinTypeSemi:
				if sq.Correlated().Empty() {
					ret = plan.NewCrossJoin(ctx, ret, limited).WithComment(comment)
				} else {
					// TODO: when does this actually happen? Should we account for this in an AntiJoin? What about when
					//  there are join filters?
					ret = plan.NewLateralCrossJoin(ctx, ret, limited).WithComment(comment)
				}
				qFlags.Set(sql.QFlagCrossJoin)
			default:
				return filter, transform.SameTree, fmt.Errorf("hoistSelectExists failed on unexpected join type")
			}
			continue
		}

		outerFilters := s.joinFilters
		if referencesOuterScope(ctx, outerFilters, scope) {
			retFilters = append(retFilters, f)
			continue
		}

		switch joinType {
		case plan.JoinTypeAntiIncludeNulls, plan.JoinTypeSemi:
			ret = plan.NewJoin(ctx, ret, s.inner, joinType, expression.JoinAnd(outerFilters...)).WithComment(comment)
			qFlags.Set(sql.QFlagInnerJoin)
		default:
			return filter, transform.SameTree, fmt.Errorf("hoistSelectExists failed on unexpected join type")
		}
	}

	if same {
		return filter, transform.SameTree, nil
	}
	if len(retFilters) > 0 {
		ret = plan.NewFilter(ctx, expression.JoinAnd(retFilters...), ret)
	}
	return ret, transform.NewTree, nil
}

// hasCorrelatedSubqueryAlias returns whether |n| contains a subquery alias, as the right side of a lateral join, that
// reads a column in |corr|.
func hasCorrelatedSubqueryAlias(ctx *sql.Context, n sql.Node, corr sql.ColSet) bool {
	var found bool
	transform.InspectWithOpaque(ctx, n, func(ctx *sql.Context, n sql.Node) bool {
		if sqa, ok := n.(*plan.SubqueryAlias); ok && sqa.Correlated.Intersects(corr) {
			found = true
		}
		return !found
	})
	return found
}

// referencesOuterScope returns true if a filter in the set is from an outer scope
func referencesOuterScope(ctx *sql.Context, filters []sql.Expression, scope *plan.Scope) bool {
	if scope == nil {
		return false
	}
	for _, e := range filters {
		if transform.InspectExpr(ctx, e, func(ctx *sql.Context, e sql.Expression) bool {
			gf, ok := e.(*expression.GetField)
			return ok && scope.Correlated().Contains(gf.Id())
		}) {
			return true
		}
	}
	return false
}

// hasCorrelatedSetOp returns whether |n| contains a set operation, on its own or in a derived table, that reads a column
// in |corr|.
func hasCorrelatedSetOp(ctx *sql.Context, n sql.Node, corr sql.ColSet) bool {
	if n == nil || corr.Empty() {
		return false
	}
	var found bool
	transform.InspectWithOpaque(ctx, n, func(ctx *sql.Context, n sql.Node) bool {
		if setOp, ok := n.(*plan.SetOp); ok && !found {
			_, outer := partitionNodeByScope(ctx, setOp, corr)
			found = !outer.Empty()
		}
		return !found
	})
	return found
}

type hoistSubquery struct {
	inner       sql.Node
	joinFilters []sql.Expression
	emptyScope  bool
}

// decorrelateOuterCols extracts correlated JOIN and WHERE predicates
// from |sqChild| referencing outer columns in |corr|, returning the
// rewritten subquery child and extracted filters.
//
// If |sqChild| contains aliases conflicting with outside aliases,
// conflicting aliases in the returned subtree and filters are renamed
// via |aliasDisambig|.
//
// It returns nil and a nil error if decorrelation cannot proceed
// safely, such as when an offset is encountered.
func decorrelateOuterCols(ctx *sql.Context, sqChild sql.Node, aliasDisambig *aliasDisambiguator, corr sql.ColSet) (*hoistSubquery, error) {
	var joinFilters []sql.Expression
	var filtersToKeep []sql.Expression
	var emptyScope bool
	var cantDecorrelate bool
	n, _, _ := transform.NodeWithCtx(ctx, sqChild, decorrelateSelector, func(ctx *sql.Context, c transform.Context) (sql.Node, transform.TreeIdentity, error) {
		if emptyScope {
			return c.Node, transform.SameTree, nil
		}
		switch f := c.Node.(type) {
		case *plan.Offset:
			cantDecorrelate = true
			return c.Node, transform.SameTree, nil
		case *plan.EmptyTable:
			emptyScope = true
			return c.Node, transform.SameTree, nil
		case *plan.Filter:
			extracted, keep := decorrelateCondition(ctx, f.Expression, corr)
			if len(extracted) == 0 {
				return f, transform.SameTree, nil
			}
			joinFilters = append(joinFilters, extracted...)
			filtersToKeep = append(filtersToKeep, keep...)
			return f.Child, transform.NewTree, nil
		case *plan.JoinNode:
			// Outer join conditions cannot be hoisted: hoisting them
			// turns an optional match into a mandatory filter on
			// preserved rows, dropping rows that should survive.
			if !f.JoinType().IsInner() || f.Filter == nil {
				return c.Node, transform.SameTree, nil
			}
			extracted, keep := decorrelateCondition(ctx, f.Filter, corr)
			if len(extracted) == 0 {
				return c.Node, transform.SameTree, nil
			}
			joinFilters = append(joinFilters, extracted...)
			return f.WithFilter(expression.JoinAnd(keep...)), transform.NewTree, nil
		default:
			return c.Node, transform.SameTree, nil
		}
	})

	if emptyScope {
		return &hoistSubquery{
			emptyScope: true,
		}, nil
	}

	if cantDecorrelate {
		return nil, nil
	}

	nodeAliases, err := getTableAliases(ctx, n, nil)
	if err != nil {
		return nil, err
	}

	outsideAliases, err := aliasDisambig.GetAliases(ctx)
	if err != nil {
		return nil, err
	}
	conflicts, nonConflicted := outsideAliases.findConflicts(nodeAliases)
	for _, goodAlias := range nonConflicted {
		target, ok, err := nodeAliases.resolveName(goodAlias)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("node alias %s is not in nodeAliases", goodAlias)
		}
		err = outsideAliases.addUnqualified(goodAlias, target)
		if err != nil {
			return nil, err
		}
	}

	if len(conflicts) > 0 {
		for _, conflict := range conflicts {

			// conflict, need to rename
			newAlias, err := aliasDisambig.Disambiguate(ctx, conflict)
			if err != nil {
				return nil, err
			}
			same := transform.SameTree
			n, same, err = renameAliases(ctx, n, conflict, newAlias)
			if err != nil {
				return nil, err
			}

			if same {
				return nil, fmt.Errorf("tree is unchanged after attempted rename")
			}

			// rename the aliases in the expressions
			joinFilters, err = renameAliasesInExpressions(ctx, joinFilters, conflict, newAlias)
			if err != nil {
				return nil, err
			}

			filtersToKeep, err = renameAliasesInExpressions(ctx, filtersToKeep, conflict, newAlias)
			if err != nil {
				return nil, err
			}

			// alias was renamed, need to get the renamed target before adding to the outside aliases collection
			nodeAliases, err = getTableAliases(ctx, n, nil)
			if err != nil {
				return nil, err
			}

			// retrieve the new target
			target, ok, err := nodeAliases.resolveName(newAlias)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, fmt.Errorf("node alias %s is not in nodeAliases", newAlias)
			}

			// add the new target to the outside aliases collection
			err = outsideAliases.addUnqualified(newAlias, target)
			if err != nil {
				return nil, err
			}
		}
	}

	n, ok := simplifyPartialJoinParents(n)
	if !ok {
		return nil, nil
	}
	if len(filtersToKeep) > 0 {
		n = plan.NewFilter(ctx, expression.JoinAnd(filtersToKeep...), n)
	}

	return &hoistSubquery{
		inner:       n,
		joinFilters: joinFilters,
	}, nil
}

// decorrelateCondition splits |cond| into correlated predicates
// referencing outer columns in |corr| and uncorrelated predicates that
// remain in scope.
//
// Predicates referencing any column in |corr| or a subquery correlated
// with |corr| are returned in |correlated|. All remaining predicates
// are returned in |inScope|.
func decorrelateCondition(ctx *sql.Context, cond sql.Expression, corr sql.ColSet) (correlated, inScope []sql.Expression) {
	preds := expression.SplitConjunction(ctx, cond)
	if corr.Empty() {
		return nil, preds
	}
	correlated = make([]sql.Expression, 0, len(preds))
	inScope = make([]sql.Expression, 0, len(preds))
	for _, pred := range preds {
		// A condition is correlated if it refers to any column from an
		// outer query outside this subquery.
		isCorrelated := transform.InspectExpr(ctx, pred, func(ctx *sql.Context, e sql.Expression) bool {
			if gf, ok := e.(*expression.GetField); ok && corr.Contains(gf.Id()) {
				return true
			}
			if sq, ok := e.(*plan.Subquery); ok {
				if !sq.Correlated().Intersection(corr).Empty() {
					return true
				}
			}
			return false
		})
		if isCorrelated {
			correlated = append(correlated, pred)
		} else {
			inScope = append(inScope, pred)
		}
	}
	return correlated, inScope
}

// decorrelateSelector reports whether traversal in |c| should enter
// child nodes to extract decorrelated join conditions.
func decorrelateSelector(_ *sql.Context, c transform.Context) bool {
	if gb, ok := c.Parent.(*plan.GroupBy); ok && len(gb.GroupByExprs) == 0 {
		// An aggregate without grouping expressions returns one row whatever is below it, an empty table included.
		return false
	}
	jn, ok := c.Parent.(*plan.JoinNode)
	if !ok {
		return true
	}
	return jn.JoinType().IsPreservedTable(c.ChildNum)
}
