#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/main/capi_v2/capi_v2_internal.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include <cstring>

#ifdef _WIN32
#define MEMEX_BRIDGE_EXPORT __declspec(dllexport)
#else
#define MEMEX_BRIDGE_EXPORT __attribute__((visibility("default")))
#endif

namespace {
using namespace duckdb;
using namespace duckdb::capiv2;

// The views point into the runtime expressions and are borrowed during the C init callback.
using StringFilters = unordered_map<column_t, vector<duckdb_v2_str>>;
thread_local const StringFilters *active_filters = nullptr;

struct FilterScope {
	explicit FilterScope(const StringFilters &filters) : previous(active_filters) {
		active_filters = &filters;
	}
	~FilterScope() {
		active_filters = previous;
	}
	const StringFilters *previous;
};

bool IsBinaryString(const LogicalType &type) {
	return type.id() == LogicalTypeId::VARCHAR && StringType::GetCollation(type).empty();
}

bool IsStringReference(const Expression &expr) {
	return IsBinaryString(expr.GetReturnType()) && expr.GetExpressionClass() == ExpressionClass::BOUND_REF &&
	       expr.Cast<BoundReferenceExpression>().Index() == 0;
}

bool AppendString(const Expression &expr, vector<duckdb_v2_str> &values) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT || !IsBinaryString(expr.GetReturnType())) {
		return false;
	}
	const auto &value = expr.Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull()) {
		return false;
	}
	values.push_back(Convert(StringValue::Get(value)));
	return true;
}

vector<duckdb_v2_str> ExactStringSet(const Expression &expr) {
	if (auto child = ExpressionFilter::GetOptionalFilterChild(expr)) {
		return ExactStringSet(*child);
	}
	// Every AND arm is necessary. A single usable arm suffices; an OR arm does not.
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
	    expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (const auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			auto values = ExactStringSet(*child);
			if (!values.empty()) {
				return values;
			}
		}
		return {};
	}
	vector<duckdb_v2_str> values;
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
	    expr.GetExpressionType() == ExpressionType::COMPARE_IN) {
		const auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
		if (children.size() < 2 || !IsStringReference(*children[0])) {
			return {};
		}
		for (idx_t i = 1; i < children.size(); i++) {
			if (!AppendString(*children[i], values)) {
				return {};
			}
		}
	} else if (expr.GetExpressionType() == ExpressionType::COMPARE_EQUAL &&
	           BoundComparisonExpression::IsComparison(expr)) {
		const auto &comparison = expr.Cast<BoundFunctionExpression>();
		const auto &left = BoundComparisonExpression::Left(comparison);
		const auto &right = BoundComparisonExpression::Right(comparison);
		if (IsStringReference(left)) {
			AppendString(right, values);
		} else if (IsStringReference(right)) {
			AppendString(left, values);
		}
	}
	return values;
}

StringFilters ReadHints(const TableFunctionInitInput &input, const TableFilterSet &filters) {
	StringFilters result;
	for (const auto &entry : filters) {
		const auto &column = input.column_indexes.at(entry.GetIndex().GetIndex());
		if (!column.HasPrimaryIndex() || column.IsVirtualColumn() || column.HasChildren()) {
			continue;
		}
		const auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "Memex runtime filters");
		auto values = ExactStringSet(*filter.expr);
		if (!values.empty()) {
			result.emplace(column.GetPrimaryIndex(), std::move(values));
		}
	}
	return result;
}

void RemoveOptionalFilters(unique_ptr<Expression> &expr) {
	if (ExpressionFilter::IsRootOptionalExpression(*expr)) {
		expr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
		return;
	}
	ExpressionIterator::EnumerateChildren(*expr, RemoveOptionalFilters);
}

unique_ptr<Expression> RequiredPredicate(const PhysicalTableScan &scan) {
	if (!scan.table_filters) {
		return nullptr;
	}
	// The supplied C scan emits column_ids in order. The wrapper leaves filter_prune off.
	if (!scan.projection_ids.empty()) {
		throw InternalException("Memex runtime filter adapter requires an unpruned scan projection");
	}
	auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	for (const auto &entry : *scan.table_filters) {
		const auto pos = entry.GetIndex().GetIndex();
		const auto column = scan.column_ids.at(pos).GetPrimaryIndex();
		BoundReferenceExpression reference(scan.returned_types.at(column), pos);
		auto expr = entry.Filter().ToExpression(reference);
		RemoveOptionalFilters(expr);
		conjunction->GetChildrenMutable().push_back(std::move(expr));
	}
	for (auto &entry : scan.table_filters->GetMultiColumnFilters()) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry, "Memex static filters");
		auto expr = filter.expr->Copy();
		ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
		    expr, [&](BoundReferenceExpression &reference, unique_ptr<Expression> &) {
			    reference.IndexMutable() = filter.column_indexes.at(reference.Index()).GetIndex();
		    });
		RemoveOptionalFilters(expr);
		conjunction->GetChildrenMutable().push_back(std::move(expr));
	}
	if (conjunction->GetChildren().empty()) {
		return nullptr;
	}
	return std::move(conjunction);
}

struct BridgeInfo : TableFunctionInfo {
	explicit BridgeInfo(TableFunction original_p) : original(std::move(original_p)) {
	}
	TableFunction original;
};

struct GlobalState : GlobalTableFunctionState {
	explicit GlobalState(const BridgeInfo &info_p) : info(info_p) {
	}
	idx_t MaxThreads() const override {
		return inner->MaxThreads();
	}
	const BridgeInfo &info;
	unique_ptr<GlobalTableFunctionState> inner;
	unique_ptr<Expression> predicate;
};

struct LocalState : LocalTableFunctionState {
	unique_ptr<LocalTableFunctionState> inner;
	unique_ptr<ExpressionExecutor> predicate;
};

unique_ptr<FunctionData> Bind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &types,
                              vector<Identifier> &names) {
	const auto &original = input.info->Cast<BridgeInfo>().original;
	auto forwarded = input;
	forwarded.info = original.function_info.get();
	return original.bind(context, forwarded, types, names);
}

unique_ptr<GlobalTableFunctionState> InitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	const auto &scan = input.op->Cast<PhysicalTableScan>();
	auto &info = scan.function.function_info->Cast<BridgeInfo>();
	auto result = make_uniq<GlobalState>(info);
	result->predicate = RequiredPredicate(scan);

	unique_ptr<TableFilterSet> runtime_filters;
	if (scan.dynamic_filters && scan.dynamic_filters->HasFilters()) {
		runtime_filters = scan.dynamic_filters->GetFinalTableFilters(scan, nullptr);
	}
	const StringFilters hints = runtime_filters ? ReadHints(input, *runtime_filters) : StringFilters {};
	FilterScope scope(hints);
	result->inner = info.original.init_global(context, input);
	return std::move(result);
}

unique_ptr<LocalTableFunctionState> InitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                              GlobalTableFunctionState *global) {
	auto &state = global->Cast<GlobalState>();
	auto result = make_uniq<LocalState>();
	result->inner = state.info.original.init_local(context, input, state.inner.get());
	if (state.predicate) {
		result->predicate = make_uniq<ExpressionExecutor>(context.client, *state.predicate);
	}
	return std::move(result);
}

void Execute(ClientContext &context, TableFunctionInput &input, DataChunk &out) {
	auto &global = input.global_state->Cast<GlobalState>();
	auto &local = input.local_state->Cast<LocalState>();
	TableFunctionInput source(input.bind_data, local.inner.get(), global.inner.get());
	source.results_execution_mode = input.results_execution_mode;
	source.interrupt_state = input.interrupt_state;
	while (true) {
		global.info.original.function(context, source, out);
		if (!out.size() || !local.predicate) {
			return;
		}
		SelectionVector selection(out.size());
		const auto count = local.predicate->SelectExpression(out, selection);
		if (count) {
			if (count < out.size()) {
				out.Slice(selection, count);
			}
			return;
		}
		// An empty chunk is end-of-scan. Keep reading if a predicate discarded this whole batch.
		out.Reset();
	}
}
} // namespace

extern "C" MEMEX_BRIDGE_EXPORT bool memex_duckdb_bridge_compatible(decltype(duckdb_library_version) *version) {
	return version == &duckdb_library_version && std::strcmp(DuckDB::SourceID(), "8d78114e90") == 0;
}

extern "C" MEMEX_BRIDGE_EXPORT DUCKDB_V2_ERROR memex_duckdb_wrap_table_function(duckdb_v2_connection_handle conn,
                                                                                const duckdb_v2_str *name,
                                                                                duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(conn);
	DUCKDB_CHECK_ARG(name);
	return WithErrorHandler(err, [&]() {
		auto &context = *Convert(conn)->context;
		context.RunFunctionInTransaction([&]() {
			const Identifier function_name(string(name->ptr, name->len));
			auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
			    context, QualifiedName(Identifier("system"), Identifier("main"), function_name));
			if (entry.functions.Size() != 1) {
				throw InvalidInputException("Memex runtime filtering expects one scan function overload");
			}
			auto &original = entry.functions.GetFunctionByOffset(0);
			if (!original->bind || !original->function || !original->init_global || !original->init_local ||
			    !original->projection_pushdown || original->filter_prune || original->filter_pushdown) {
				throw InvalidInputException("Memex runtime filtering requires a projection-aware C API scan");
			}
			TableFunction wrapper(*original);
			wrapper.function_info = make_shared_ptr<BridgeInfo>(*original);
			wrapper.bind = Bind;
			wrapper.init_global = InitGlobal;
			wrapper.init_local = InitLocal;
			wrapper.function = Execute;
			wrapper.filter_pushdown = true;
			CreateTableFunctionInfo function(std::move(wrapper));
			function.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
			Catalog::GetSystemCatalog(context).CreateTableFunction(context, function);
		});
	});
}

extern "C" MEMEX_BRIDGE_EXPORT DUCKDB_V2_ERROR
memex_duckdb_get_runtime_string_filter(duckdb_v2_table_function_init_global_info_handle, idx_t column,
                                       const duckdb_v2_str **values, idx_t *count, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(values);
	DUCKDB_CHECK_ARG(count);
	*values = nullptr;
	*count = 0;
	if (active_filters) {
		auto entry = active_filters->find(column);
		if (entry != active_filters->end()) {
			*values = entry->second.data();
			*count = entry->second.size();
		}
	}
	return DUCKDB_V2_ERROR_NONE;
}
