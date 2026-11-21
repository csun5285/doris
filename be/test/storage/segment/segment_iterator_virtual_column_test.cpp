// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <memory>
#include <numeric>
#include <vector>

#include "common/cast_set.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "exprs/short_circuit_evaluation_expr.h"
#include "exprs/vcompound_pred.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/virtual_slot_ref.h"
#include "exprs/vliteral.h"
#include "storage/olap_common.h"
#include "storage/schema.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_iterator.h"
#include "storage/segment/virtual_column_iterator.h"
#include "storage/tablet/tablet_schema.h"

namespace doris::segment_v2 {
namespace {

TabletSchemaSPtr make_tablet_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* column = schema_pb.add_column();
    column->set_unique_id(0);
    column->set_name("virtual_column");
    column->set_type("DOUBLE");
    column->set_is_key(true);
    column->set_is_nullable(true);
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    return tablet_schema;
}

// The read-schema ordinals of the columns of make_int_tablet_schema().
constexpr ColumnId kKey = 0;
constexpr ColumnId kVirtual1 = 1;
constexpr ColumnId kVirtual2 = 2;

// k INT, and two virtual INT columns.
TabletSchemaSPtr make_int_tablet_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    for (int i = 0; i < 3; ++i) {
        auto* column = schema_pb.add_column();
        column->set_unique_id(i);
        column->set_name(i == 0 ? "k" : "__DORIS_VIRTUAL_COL__" + std::to_string(i));
        column->set_type("INT");
        column->set_is_key(i == 0);
        column->set_is_nullable(false);
    }
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    return tablet_schema;
}

// Column `position` of the Block, like a slot reference.
class ColumnExpr : public VExpr {
public:
    explicit ColumnExpr(int position) : _position(position) {
        _data_type = std::make_shared<DataTypeInt32>();
    }

    const std::string& expr_name() const override {
        static const std::string kName = "ColumnExpr";
        return kName;
    }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        result_column = filter_column_with_selector(block->get_by_position(_position).column,
                                                    selector, count);
        return Status::OK();
    }

private:
    const int _position;
};

// Twice the INT column `source` of the Block. Records the number of rows of each evaluation.
class TwiceExpr : public VExpr {
public:
    TwiceExpr(int source, std::vector<size_t>* evaluations)
            : _source(source), _evaluations(evaluations) {
        _data_type = std::make_shared<DataTypeInt32>();
    }

    const std::string& expr_name() const override {
        static const std::string kName = "TwiceExpr";
        return kName;
    }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        _evaluations->push_back(count);
        ColumnPtr input = filter_column_with_selector(block->get_by_position(_source).column,
                                                      selector, count);
        auto result = ColumnInt32::create();
        for (size_t i = 0; i < count; ++i) {
            result->insert_value(static_cast<int32_t>(input->get_int(i) * 2));
        }
        result_column = std::move(result);
        return Status::OK();
    }

private:
    const int _source;
    std::vector<size_t>* _evaluations;
};

// The INT child plus one.
class PlusOneExpr : public VExpr {
public:
    explicit PlusOneExpr(const VExprSPtr& child) {
        _data_type = std::make_shared<DataTypeInt32>();
        add_child(child);
    }

    const std::string& expr_name() const override {
        static const std::string kName = "PlusOneExpr";
        return kName;
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        ColumnPtr input;
        RETURN_IF_ERROR(_children[0]->execute_column(context, block, selector, count, input));
        auto result = ColumnInt32::create();
        for (size_t i = 0; i < count; ++i) {
            result->insert_value(static_cast<int32_t>(input->get_int(i) + 1));
        }
        result_column = std::move(result);
        return Status::OK();
    }
};

// Whether the INT child is greater than `bound`.
class GreaterExpr : public VExpr {
public:
    GreaterExpr(const VExprSPtr& child, int bound) : _bound(bound) {
        _data_type = std::make_shared<DataTypeUInt8>();
        add_child(child);
    }

    const std::string& expr_name() const override {
        static const std::string kName = "GreaterExpr";
        return kName;
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        ColumnPtr input;
        RETURN_IF_ERROR(_children[0]->execute_column(context, block, selector, count, input));
        auto result = ColumnUInt8::create();
        for (size_t i = 0; i < count; ++i) {
            result->insert_value(input->get_int(i) > _bound);
        }
        result_column = std::move(result);
        return Status::OK();
    }

private:
    const int _bound;
};

// `guard AND value`, where `value` is evaluated only for the rows that pass `guard`, the way a
// short-circuit IF evaluates its THEN branch.
class GuardedExpr : public VExpr {
public:
    GuardedExpr(const VExprSPtr& guard, const VExprSPtr& value) {
        _data_type = std::make_shared<DataTypeUInt8>();
        add_child(guard);
        add_child(value);
    }

    const std::string& expr_name() const override {
        static const std::string kName = "GuardedExpr";
        return kName;
    }

    bool evaluates_child_for_every_row(size_t i) const override { return i == 0; }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        DORIS_CHECK(selector == nullptr);
        ColumnPtr guard;
        RETURN_IF_ERROR(_children[0]->execute_column(context, block, nullptr, count, guard));
        Selector passed;
        for (size_t i = 0; i < count; ++i) {
            if (guard->get_bool(i)) {
                passed.push_back(static_cast<IColumn::ColumnIndex>(i));
            }
        }
        ColumnPtr value;
        RETURN_IF_ERROR(
                _children[1]->execute_column(context, block, &passed, passed.size(), value));
        auto result = ColumnUInt8::create(count, 0);
        for (size_t i = 0; i < passed.size(); ++i) {
            result->get_data()[passed[i]] = value->get_bool(i);
        }
        result_column = std::move(result);
        return Status::OK();
    }
};

// The body of a lambda. Only its node type matters to the tests.
class LambdaBodyExpr : public VExpr {
public:
    explicit LambdaBodyExpr(const VExprSPtr& child) {
        _data_type = std::make_shared<DataTypeUInt8>();
        set_node_type(TExprNodeType::LAMBDA_FUNCTION_EXPR);
        add_child(child);
    }

    const std::string& expr_name() const override {
        static const std::string kName = "LambdaBodyExpr";
        return kName;
    }

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t,
                               ColumnPtr&) const override {
        return Status::NotSupported("LambdaBodyExpr is not evaluated");
    }
};

TExprNode make_boolean_node(TExprNodeType::type node_type, int num_children) {
    TExprNode node;
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_node_type(node_type);
    node.__set_num_children(num_children);
    node.__set_is_nullable(false);
    return node;
}

VExprSPtr make_or(const VExprSPtr& left, const VExprSPtr& right) {
    TExprNode node = make_boolean_node(TExprNodeType::COMPOUND_PRED, 2);
    node.__set_opcode(TExprOpcode::COMPOUND_OR);
    auto expr = VCompoundPred::create_shared(node);
    expr->add_child(left);
    expr->add_child(right);
    return expr;
}

VExprSPtr make_short_circuit_if(const VExprSPtr& condition, const VExprSPtr& then_value,
                                const VExprSPtr& else_value) {
    TExprNode node = make_boolean_node(TExprNodeType::FUNCTION_CALL, 3);
    node.__set_short_circuit_evaluation(true);
    auto expr = ShortCircuitIfExpr::create_shared(node);
    expr->add_child(condition);
    expr->add_child(then_value);
    expr->add_child(else_value);
    return expr;
}

// A reference to virtual column `cid`, which evaluates `in_place_expr` when the Block does not
// hold the column.
VExprSPtr make_virtual_slot(ColumnId cid, VExprSPtr in_place_expr) {
    TExprNode node;
    node.__set_type(create_type_desc(PrimitiveType::TYPE_INT));
    node.__set_node_type(TExprNodeType::VIRTUAL_SLOT_REF);
    node.__set_num_children(0);
    node.__set_is_nullable(false);
    TSlotRef slot_ref;
    slot_ref.__set_slot_id(-1);
    slot_ref.__set_tuple_id(-1);
    node.__set_slot_ref(slot_ref);

    auto slot = VirtualSlotRef::create_shared(node);
    slot->set_virtual_column_expr(std::move(in_place_expr));
    slot->set_column_id(cast_set<int>(cid));
    static const std::string kColumnName = "virtual_column";
    slot->set_column_name(&kColumnName);
    slot->set_column_data_type(std::make_shared<DataTypeInt32>());
    return slot;
}

std::vector<int64_t> values_of(const Block& block, ColumnId cid) {
    const auto& column = block.get_by_position(cid).column;
    std::vector<int64_t> values;
    for (size_t i = 0; i < column->size(); ++i) {
        values.push_back(column->get_int(i));
    }
    return values;
}

} // namespace

TEST(SegmentIteratorVirtualColumnTest, MaterializationExpandsConstNullableResult) {
    auto tablet_schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), tablet_schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(tablet_schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    SegmentIterator iterator(segment, read_schema, read_options);

    auto type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>());
    auto expr = std::make_shared<VLiteral>(type, Field());
    iterator._virtual_column_exprs[0] = std::make_shared<VExprContext>(std::move(expr));
    iterator._plan_virtual_columns();
    iterator._selected_size = 4;

    Block block = read_schema->create_read_block();

    ASSERT_TRUE(iterator._materialization_of_virtual_column(&block).ok());
    const auto& result = block.get_by_position(0).column;
    EXPECT_FALSE(is_column_const(*result));
    const auto* nullable = check_and_get_column<ColumnNullable>(result.get());
    ASSERT_NE(nullable, nullptr);
    EXPECT_EQ(nullable->size(), 4);
    EXPECT_TRUE(nullable->only_null());
}

// A scan of k with the virtual columns v1 and v2. Every reference to a virtual column evaluates
// an expression of its own in place, which records into `_in_place`; the expression the iterator
// computes the column from records into `_computed`.
class SegmentIteratorVirtualColumnPlanTest : public testing::Test {
protected:
    void SetUp() override {
        _tablet_schema = make_int_tablet_schema();
        _segment =
                std::make_shared<Segment>(0, RowsetId(), _tablet_schema, InvertedIndexFileInfo());
        _read_schema = std::make_shared<ReadSchema>(_tablet_schema->columns());
        StorageReadOptions opts(_stats);
        _iter = std::make_unique<SegmentIterator>(_segment, _read_schema, opts);
        _iter->_column_iterators[kVirtual1] = std::make_unique<VirtualColumnIterator>();
        _iter->_column_iterators[kVirtual2] = std::make_unique<VirtualColumnIterator>();
        // k is read for the conjuncts.
        _iter->_common_expr_ordinals = {kKey};
    }

    VExprContextSPtr make_ctx(VExprSPtr expr) {
        auto ctx = std::make_shared<VExprContext>(std::move(expr));
        ctx->set_materialized_virtual_columns(_iter->_virtual_column_materialized);
        return ctx;
    }

    void add_virtual_column(ColumnId cid, VExprSPtr expr) {
        _iter->_virtual_column_exprs[cid] = make_ctx(std::move(expr));
    }

    void add_conjunct(VExprSPtr expr) {
        _iter->_common_expr_ctxs_push_down.push_back(make_ctx(std::move(expr)));
    }

    // twice(k), the expression of a virtual column.
    VExprSPtr twice_key() { return std::make_shared<TwiceExpr>(kKey, &_computed); }

    // A reference to virtual column `cid`, whose expression is twice(k).
    VExprSPtr virtual_slot(ColumnId cid) {
        return make_virtual_slot(cid, std::make_shared<TwiceExpr>(kKey, &_in_place));
    }

    VExprSPtr key_greater_than(int bound) {
        return std::make_shared<GreaterExpr>(std::make_shared<ColumnExpr>(kKey), bound);
    }

    // The Block of a batch that read `keys`: the virtual columns are still empty.
    Block make_block(const std::vector<int32_t>& keys) {
        Block block = _read_schema->create_read_block();
        auto key_column = ColumnInt32::create();
        for (int32_t key : keys) {
            key_column->insert_value(key);
        }
        block.replace_by_position(kKey, std::move(key_column));
        return block;
    }

    // Runs the conjuncts over `block`, all of whose rows are selected. Returns the rows left.
    uint16_t execute_conjuncts(Block* block) {
        std::vector<uint16_t> selected_rows(block->rows());
        std::iota(selected_rows.begin(), selected_rows.end(), 0);
        auto selected_size = cast_set<uint16_t>(block->rows());
        EXPECT_TRUE(_iter->_execute_common_expr(selected_rows.data(), selected_size, block).ok());
        _iter->_selected_size = selected_size;
        return selected_size;
    }

    bool is_materialized(ColumnId cid) const { return (*_iter->_virtual_column_materialized)[cid]; }

    OlapReaderStatistics _stats;
    TabletSchemaSPtr _tablet_schema;
    std::shared_ptr<Segment> _segment;
    std::shared_ptr<ReadSchema> _read_schema;
    std::unique_ptr<SegmentIterator> _iter;
    std::vector<size_t> _computed;
    std::vector<size_t> _in_place;
};

using ColumnIds = std::vector<ColumnId>;

TEST_F(SegmentIteratorVirtualColumnPlanTest, PlansAColumnBeforeTheFirstConjunctThatReadsIt) {
    add_virtual_column(kVirtual1, twice_key());
    add_conjunct(key_greater_than(0));
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4));
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 10));

    _iter->_plan_virtual_columns();

    EXPECT_EQ(_iter->_virtual_columns_before_common_expr,
              (std::vector<ColumnIds> {{}, {kVirtual1}, {}}));
    EXPECT_EQ(_iter->_virtual_column_order, (ColumnIds {kVirtual1}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, PlansTheColumnsAnExpressionReadsBeforeIt) {
    // v1 = v2 + 1: the dependency, not the ordinal, gives the order.
    add_virtual_column(kVirtual1, std::make_shared<PlusOneExpr>(virtual_slot(kVirtual2)));
    add_virtual_column(kVirtual2, twice_key());
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4));

    _iter->_plan_virtual_columns();

    EXPECT_EQ(_iter->_virtual_columns_before_common_expr,
              (std::vector<ColumnIds> {{kVirtual2, kVirtual1}}));
    EXPECT_EQ(_iter->_virtual_column_order, (ColumnIds {kVirtual2, kVirtual1}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, LeavesAColumnBelowAShortCircuitBranchUnplanned) {
    add_virtual_column(kVirtual1, twice_key());
    add_virtual_column(kVirtual2, twice_key());
    // The right side of OR, and the THEN and ELSE branches of a short-circuit IF.
    add_conjunct(make_or(key_greater_than(0),
                         std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4)));
    add_conjunct(make_short_circuit_if(key_greater_than(0),
                                       std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4),
                                       std::make_shared<GreaterExpr>(virtual_slot(kVirtual2), 4)));

    _iter->_plan_virtual_columns();

    EXPECT_EQ(_iter->_virtual_columns_before_common_expr, (std::vector<ColumnIds> {{}, {}}));
    // Both are computed after filtering.
    EXPECT_EQ(_iter->_virtual_column_order, (ColumnIds {kVirtual1, kVirtual2}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, PlansAColumnInTheFirstChildOfAShortCircuitNode) {
    add_virtual_column(kVirtual1, twice_key());
    add_virtual_column(kVirtual2, twice_key());
    add_conjunct(make_or(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4),
                         key_greater_than(0)));
    add_conjunct(make_short_circuit_if(std::make_shared<GreaterExpr>(virtual_slot(kVirtual2), 4),
                                       key_greater_than(0), key_greater_than(1)));

    _iter->_plan_virtual_columns();

    EXPECT_EQ(_iter->_virtual_columns_before_common_expr,
              (std::vector<ColumnIds> {{kVirtual1}, {kVirtual2}}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, PlansAColumnALambdaCapturesBelowAnyBranch) {
    add_virtual_column(kVirtual1, twice_key());
    add_conjunct(make_or(key_greater_than(0),
                         std::make_shared<LambdaBodyExpr>(virtual_slot(kVirtual1))));

    _iter->_plan_virtual_columns();

    EXPECT_EQ(_iter->_virtual_columns_before_common_expr, (std::vector<ColumnIds> {{kVirtual1}}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, LeavesAColumnTheIndexSuppliedToBeReadAfterFiltering) {
    add_virtual_column(kVirtual1, twice_key());
    add_virtual_column(kVirtual2, twice_key());
    for (ColumnId cid : {kVirtual1, kVirtual2}) {
        auto values = ColumnInt32::create();
        values->insert_value(7);
        assert_cast<VirtualColumnIterator*>(_iter->_column_iterators[cid].get())
                ->prepare_materialization(std::move(values),
                                          std::make_shared<std::vector<uint64_t>>(1, 0));
    }
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4));
    // A lambda cannot evaluate the expression in place, so what it captures is computed anyway.
    add_conjunct(std::make_shared<LambdaBodyExpr>(virtual_slot(kVirtual2)));

    _iter->_plan_virtual_columns();

    EXPECT_EQ(_iter->_virtual_columns_before_common_expr,
              (std::vector<ColumnIds> {{}, {kVirtual2}}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, LeavesAColumnThatIsReadLikeAStoredOneUnplanned) {
    add_virtual_column(kVirtual1, twice_key());
    // What _mark_common_expr_states does for the score.
    _iter->_column_states[kVirtual1].has_common_expr = true;
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4));

    _iter->_plan_virtual_columns();

    EXPECT_EQ(_iter->_virtual_columns_before_common_expr, (std::vector<ColumnIds> {{}}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, ComputesAColumnOnceForTheConjunctsAndTheOutput) {
    add_virtual_column(kVirtual1, twice_key());
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4));
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 10));
    _iter->_plan_virtual_columns();
    Block block = make_block({0, 1, 2, 3, 4, 5, 6, 7, 8, 9});

    EXPECT_EQ(execute_conjuncts(&block), 4);

    // Computed once, for the ten rows that were read, and filtered with k.
    EXPECT_EQ(_computed, (std::vector<size_t> {10}));
    EXPECT_TRUE(_in_place.empty());
    EXPECT_TRUE(is_materialized(kVirtual1));
    EXPECT_EQ(values_of(block, kKey), (std::vector<int64_t> {6, 7, 8, 9}));
    EXPECT_EQ(values_of(block, kVirtual1), (std::vector<int64_t> {12, 14, 16, 18}));

    // The output takes the values the Block holds.
    ASSERT_TRUE(_iter->_materialization_of_virtual_column(&block).ok());
    EXPECT_EQ(_computed, (std::vector<size_t> {10}));
    EXPECT_EQ(values_of(block, kVirtual1), (std::vector<int64_t> {12, 14, 16, 18}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, ComputesAColumnAfterTheColumnsItReads) {
    // v1 = v2 + 1 and v2 = twice(k).
    add_virtual_column(kVirtual1, std::make_shared<PlusOneExpr>(virtual_slot(kVirtual2)));
    add_virtual_column(kVirtual2, twice_key());
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4));
    _iter->_plan_virtual_columns();
    Block block = make_block({0, 1, 2, 3});

    EXPECT_EQ(execute_conjuncts(&block), 2);

    // v1 read v2 from the Block.
    EXPECT_EQ(_computed, (std::vector<size_t> {4}));
    EXPECT_TRUE(_in_place.empty());
    EXPECT_EQ(values_of(block, kVirtual2), (std::vector<int64_t> {4, 6}));
    EXPECT_EQ(values_of(block, kVirtual1), (std::vector<int64_t> {5, 7}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, EvaluatesAReferenceBelowAShortCircuitBranchInPlace) {
    add_virtual_column(kVirtual1, twice_key());
    add_conjunct(std::make_shared<GuardedExpr>(
            key_greater_than(6), std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 15)));
    _iter->_plan_virtual_columns();
    Block block = make_block({0, 1, 2, 3, 4, 5, 6, 7, 8, 9});

    EXPECT_EQ(execute_conjuncts(&block), 2);

    // Only for the three rows that passed the guard, and the result is not kept.
    EXPECT_EQ(_in_place, (std::vector<size_t> {3}));
    EXPECT_TRUE(_computed.empty());
    EXPECT_FALSE(is_materialized(kVirtual1));
    EXPECT_EQ(values_of(block, kKey), (std::vector<int64_t> {8, 9}));
    EXPECT_TRUE(values_of(block, kVirtual1).empty());

    // The column is computed for the rows that are left.
    ASSERT_TRUE(_iter->_materialization_of_virtual_column(&block).ok());
    EXPECT_EQ(_computed, (std::vector<size_t> {2}));
    EXPECT_EQ(values_of(block, kVirtual1), (std::vector<int64_t> {16, 18}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, DoesNotComputeAColumnOnceEveryRowIsFilteredOut) {
    add_virtual_column(kVirtual1, twice_key());
    add_conjunct(key_greater_than(100));
    add_conjunct(std::make_shared<GreaterExpr>(virtual_slot(kVirtual1), 4));
    _iter->_plan_virtual_columns();
    Block block = make_block({0, 1, 2, 3});

    EXPECT_EQ(execute_conjuncts(&block), 0);

    EXPECT_TRUE(_computed.empty());
    EXPECT_TRUE(_in_place.empty());
    ASSERT_TRUE(_iter->_materialization_of_virtual_column(&block).ok());
    EXPECT_TRUE(_computed.empty());
    EXPECT_TRUE(values_of(block, kVirtual1).empty());
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, OutputsTheValuesTheIndexSupplied) {
    add_virtual_column(kVirtual1, twice_key());
    add_virtual_column(kVirtual2, twice_key());
    _iter->_plan_virtual_columns();
    // The index supplied v1 only.
    auto supplied = ColumnInt32::create();
    supplied->insert_value(100);
    supplied->insert_value(200);
    assert_cast<VirtualColumnIterator*>(_iter->_column_iterators[kVirtual1].get())
            ->prepare_materialization(std::move(supplied), std::make_shared<std::vector<uint64_t>>(
                                                                   std::vector<uint64_t> {0, 1}));
    // A batch of two rows whose output columns were read from their iterators.
    Block block = make_block({1, 2});
    _iter->_selected_size = 2;
    _iter->_output_ordinals = {kVirtual1, kVirtual2};
    _iter->_storage_name_and_type.resize(_read_schema->num_read_columns());
    _iter->_current_columns.resize(_read_schema->num_read_columns());
    for (ColumnId cid : {kVirtual1, kVirtual2}) {
        _iter->_storage_name_and_type[cid].second = _read_schema->data_type(cid);
        _iter->_current_columns[cid] = _read_schema->data_type(cid)->create_column();
    }
    rowid_t rowids[] = {0, 1};
    ASSERT_TRUE(_iter->_column_iterators[kVirtual1]
                        ->read_by_rowids(rowids, 2, _iter->_current_columns[kVirtual1])
                        .ok());

    ASSERT_TRUE(_iter->_output_columns_to_block(&block).ok());
    EXPECT_TRUE(is_materialized(kVirtual1));
    EXPECT_FALSE(is_materialized(kVirtual2));

    ASSERT_TRUE(_iter->_materialization_of_virtual_column(&block).ok());
    // Only v2 is computed from its expression.
    EXPECT_EQ(_computed, (std::vector<size_t> {2}));
    EXPECT_EQ(values_of(block, kVirtual1), (std::vector<int64_t> {100, 200}));
    EXPECT_EQ(values_of(block, kVirtual2), (std::vector<int64_t> {2, 4}));
}

TEST_F(SegmentIteratorVirtualColumnPlanTest, ReleasesTheVirtualColumnOfThePreviousBatch) {
    add_virtual_column(kVirtual1, twice_key());
    _iter->_storage_name_and_type.resize(_read_schema->num_read_columns());
    _iter->_current_columns.resize(_read_schema->num_read_columns());
    for (ColumnId cid = 0; cid < _read_schema->num_read_columns(); ++cid) {
        _iter->_storage_name_and_type[cid].second = _read_schema->data_type(cid);
    }
    // The Block of the previous batch, which its owner cleared and passes in again.
    std::vector<int32_t> keys(1000);
    std::iota(keys.begin(), keys.end(), 0);
    Block block = make_block(keys);
    auto previous = ColumnInt32::create();
    for (int32_t key : keys) {
        previous->insert_value(key * 2);
    }
    block.replace_by_position(kVirtual1, std::move(previous));
    (*_iter->_virtual_column_materialized)[kVirtual1] = true;
    block.clear_column_data();
    const size_t key_bytes = block.get_by_position(kKey).column->allocated_bytes();
    const size_t virtual_bytes = block.get_by_position(kVirtual1).column->allocated_bytes();

    ASSERT_TRUE(_iter->_init_current_block(&block, _iter->_current_columns, 1000).ok());

    // The memory of a stored column is kept for the rows that are read next. The values of a
    // virtual column arrive as a new column, so its memory is released before that one is built.
    EXPECT_GE(block.get_by_position(kKey).column->allocated_bytes(), key_bytes);
    EXPECT_LT(block.get_by_position(kVirtual1).column->allocated_bytes(), virtual_bytes);
    EXPECT_LT(_iter->_current_columns[kVirtual1]->allocated_bytes(), virtual_bytes);
    EXPECT_FALSE(is_materialized(kVirtual1));
}

} // namespace doris::segment_v2
