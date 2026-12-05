#include "pgduckdb/pgduckdb_unsupported_type_optimizer.hpp"
#include "pgddb/pgddb_types.hpp"

#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/extension_type_info.hpp"

extern "C" {
#include "postgres.h"
#include "utils/elog.h"
}

namespace pgduckdb {

void
UnsupportedTypeOptimizer::VisitExpression(duckdb::unique_ptr<duckdb::Expression> *expression) {
	if (*expression) {
		CheckExpressionForUnsupportedTypes(**expression);
	}

	// Call parent implementation to continue traversal
	LogicalOperatorVisitor::VisitExpression(expression);
}

void
UnsupportedTypeOptimizer::CheckExpressionForUnsupportedTypes(duckdb::Expression &expr) {
	pgddb::CheckForUnsupportedPostgresType(expr.GetReturnType());
}

// DuckDB 2.0 pushes a filter on a column into the scan as a table filter, where no expression reaches
// VisitExpression, so check the types of every column a scan reads, filter-only columns included.
void
UnsupportedTypeOptimizer::CheckScannedColumns(duckdb::LogicalOperator &op) {
	if (op.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<duckdb::LogicalGet>();
		for (auto &column_index : get.GetColumnIds()) {
			if (column_index.IsVirtualColumn()) {
				continue;
			}
			pgddb::CheckForUnsupportedPostgresType(get.GetColumnType(column_index));
		}
	}
	for (auto &child : op.children) {
		CheckScannedColumns(*child);
	}
}

void
UnsupportedTypeOptimizer::OptimizeFunction(duckdb::OptimizerExtensionInput & /* input */,
                                           duckdb::unique_ptr<duckdb::LogicalOperator> &plan) {
	UnsupportedTypeOptimizer visitor;
	visitor.CheckScannedColumns(*plan);
	visitor.VisitOperator(*plan);
}

duckdb::OptimizerExtension
UnsupportedTypeOptimizer::GetOptimizerExtension() {
	duckdb::OptimizerExtension extension;
	extension.optimize_function = OptimizeFunction;
	return extension;
}

} // namespace pgduckdb
