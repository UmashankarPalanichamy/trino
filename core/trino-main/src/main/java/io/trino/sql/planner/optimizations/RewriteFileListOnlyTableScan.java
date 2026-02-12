/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ListMultimap;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * When a table is opened in file_list_only mode, this optimizer rewrites the
 * entire plan
 * so that it always returns the 9 file list metadata columns regardless of the
 * original query.
 *
 * If multiple tables are involved (e.g., JOIN), it finds ALL file_list_only
 * TableScans
 * and returns a UNION ALL of their file lists.
 * 
 * The optimizer matches the OutputNode (top of the plan) from the input plan
 * and walks the tree to find
 * TableScanNodes whose ConnectorTableHandle reports isFileListOnly() == true.
 * If found, the entire plan is replaced with:
 *
 * OutputNode(file_list_column_names)
 * → UnionNode (if multiple tables)
 * → ProjectNode(file_list_columns) -> TableScanNode
 * → ProjectNode(file_list_columns) -> TableScanNode
 */
public class RewriteFileListOnlyTableScan
        implements PlanOptimizer {
    private final Metadata metadata;

    // Explicit list of expected type signatures could be safer, but we use first
    // table's metadata
    private static final List<String> FILE_LIST_COLUMN_NAMES = ImmutableList.of(
            "file_path",
            "file_size",
            "record_count",
            "file_format",
            "partition_data",
            "snapshot_id",
            "table_catalog",
            "table_schema",
            "table_name");

    public RewriteFileListOnlyTableScan(Metadata metadata) {
        this.metadata = requireNonNull(metadata, "metadata is null");
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context context) {
        // Only rewrite if the root is an OutputNode (query result)
        if (!(plan instanceof OutputNode outputNode)) {
            return plan;
        }

        // Walk the plan tree to find ALL file_list_only TableScanNodes
        List<TableScanNode> fileListScans = findAllFileListOnlyTableScans(plan);
        if (fileListScans.isEmpty()) {
            return plan;
        }

        // Check if outputs already match (avoid infinite loop or unnecessary rewrite)
        // If the query is already rewritten (or user manually selected correct
        // columns), skip.
        if (outputNode.getColumnNames().equals(FILE_LIST_COLUMN_NAMES)) {
            return plan;
        }

        List<PlanNode> unionSources = new ArrayList<>();
        // We need to map the output symbols of the UnionNode to the output symbols of
        // each source
        // Map<UnionSymbol, List<SourceSymbol>>
        Map<Symbol, List<Symbol>> symbolMapping = new LinkedHashMap<>();

        // Pre-allocate union output symbols based on the schema of the first table
        List<Symbol> unionOutputSymbols = new ArrayList<>();

        TableScanNode firstScan = fileListScans.get(0);
        TableHandle firstTableHandle = firstScan.getTable();
        Map<String, ColumnHandle> firstColumnHandles = metadata.getColumnHandles(
                context.session(), firstTableHandle);

        for (String colName : FILE_LIST_COLUMN_NAMES) {
            ColumnHandle handle = firstColumnHandles.get(colName);
            if (handle == null) {
                // This implies the connector is not adhering to file_list_only contract
                throw new IllegalStateException("Missing required file list column: " + colName);
            }
            ColumnMetadata colMetadata = metadata.getColumnMetadata(
                    context.session(), firstTableHandle, handle);
            Symbol unionSymbol = context.symbolAllocator().newSymbol(colName, colMetadata.getType());
            unionOutputSymbols.add(unionSymbol);
            symbolMapping.put(unionSymbol, new ArrayList<>());
        }

        // This list matches the order of unionOutputSymbols
        List<String> finalOutputColumnNames = new ArrayList<>(FILE_LIST_COLUMN_NAMES);

        for (TableScanNode tableScan : fileListScans) {
            TableHandle tableHandle = tableScan.getTable();
            Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(
                    context.session(), tableHandle);

            // Build new TableScan
            List<Symbol> newScanOutputs = new ArrayList<>();
            Map<Symbol, ColumnHandle> newScanAssignments = new HashMap<>();
            Assignments.Builder projectAssignments = Assignments.builder();

            // Iterate through strict list to ensure alignment with Union symbols
            for (int i = 0; i < FILE_LIST_COLUMN_NAMES.size(); i++) {
                String colName = FILE_LIST_COLUMN_NAMES.get(i);
                ColumnHandle handle = columnHandles.get(colName);
                if (handle == null) {
                    throw new IllegalStateException("Missing required file list column: " + colName);
                }

                ColumnMetadata colMetadata = metadata.getColumnMetadata(
                        context.session(), tableHandle, handle);

                Symbol scanSymbol = context.symbolAllocator().newSymbol(colName, colMetadata.getType());

                newScanOutputs.add(scanSymbol);
                newScanAssignments.put(scanSymbol, handle);

                // Project it (identity)
                projectAssignments.put(scanSymbol, new Reference(colMetadata.getType(), scanSymbol.name()));

                // Add to mapping for the corresponding Union symbol
                symbolMapping.get(unionOutputSymbols.get(i)).add(scanSymbol);
            }

            // Handle constraints (add to scan but NOT project)
            if (tableScan.getEnforcedConstraint() != null && !tableScan.getEnforcedConstraint().isAll()
                    && !tableScan.getEnforcedConstraint().isNone()) {
                tableScan.getEnforcedConstraint().getDomains().ifPresent(domains -> {
                    for (ColumnHandle handle : domains.keySet()) {
                        if (!newScanAssignments.containsValue(handle)) {
                            ColumnMetadata colMetadata = metadata.getColumnMetadata(
                                    context.session(), tableHandle, handle);
                            Symbol symbol = context.symbolAllocator().newSymbol(colMetadata.getName(),
                                    colMetadata.getType());
                            newScanOutputs.add(symbol);
                            newScanAssignments.put(symbol, handle);
                        }
                    }
                });
            }

            TableScanNode newTableScan = new TableScanNode(
                    context.idAllocator().getNextId(),
                    tableHandle,
                    newScanOutputs,
                    newScanAssignments,
                    tableScan.getEnforcedConstraint().isAll() ? TupleDomain.all() : tableScan.getEnforcedConstraint(),
                    Optional.empty(),
                    tableScan.isUpdateTarget(),
                    tableScan.getUseConnectorNodePartitioning());

            ProjectNode newProject = new ProjectNode(
                    context.idAllocator().getNextId(),
                    newTableScan,
                    projectAssignments.build());

            unionSources.add(newProject);
        }

        if (unionSources.isEmpty()) {
            return plan;
        }

        PlanNode sourceNode;
        List<Symbol> sourceOutputSymbols;

        if (unionSources.size() == 1) {
            sourceNode = unionSources.get(0);
            sourceOutputSymbols = sourceNode.getOutputSymbols();
        } else {
            ImmutableListMultimap.Builder<Symbol, Symbol> mappingBuilder = ImmutableListMultimap.builder();
            for (Map.Entry<Symbol, List<Symbol>> entry : symbolMapping.entrySet()) {
                mappingBuilder.putAll(entry.getKey(), entry.getValue());
            }
            sourceNode = new UnionNode(
                    context.idAllocator().getNextId(),
                    unionSources,
                    mappingBuilder.build(),
                    ImmutableList.copyOf(unionOutputSymbols));
            sourceOutputSymbols = unionOutputSymbols;
        }

        return new OutputNode(
                outputNode.getId(),
                sourceNode,
                finalOutputColumnNames,
                sourceOutputSymbols);
    }

    private List<TableScanNode> findAllFileListOnlyTableScans(PlanNode node) {
        List<TableScanNode> found = new ArrayList<>();
        findAllFileListOnlyTableScansRecursively(node, found);
        return found;
    }

    private void findAllFileListOnlyTableScansRecursively(PlanNode node, List<TableScanNode> found) {
        if (node instanceof TableScanNode scanNode) {
            ConnectorTableHandle connectorHandle = scanNode.getTable().connectorHandle();
            if (isFileListOnly(connectorHandle)) {
                found.add(scanNode);
            }
        }

        for (PlanNode source : node.getSources()) {
            findAllFileListOnlyTableScansRecursively(source, found);
        }
    }

    private static boolean isFileListOnly(ConnectorTableHandle handle) {
        try {
            java.lang.reflect.Method method = handle.getClass().getMethod("isFileListOnly");
            return (boolean) method.invoke(handle);
        } catch (Exception e) {
            return false;
        }
    }
}
