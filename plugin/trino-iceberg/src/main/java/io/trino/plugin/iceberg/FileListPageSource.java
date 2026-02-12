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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.PRIMITIVE;
import static io.trino.plugin.iceberg.IcebergUtil.deserializePartitionValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;

public class FileListPageSource
        implements ConnectorPageSource {
    // Use dedicated negative ID range to avoid clashing with real Iceberg schema
    // column IDs
    private static final int FILE_LIST_ID_BASE = Integer.MIN_VALUE + 1000;

    public static final IcebergColumnHandle FILE_PATH = createColumnHandle("file_path", FILE_LIST_ID_BASE, VARCHAR);
    public static final IcebergColumnHandle FILE_SIZE = createColumnHandle("file_size", FILE_LIST_ID_BASE + 1, BIGINT);
    public static final IcebergColumnHandle RECORD_COUNT = createColumnHandle("record_count", FILE_LIST_ID_BASE + 2,
            BIGINT);
    public static final IcebergColumnHandle FILE_FORMAT = createColumnHandle("file_format", FILE_LIST_ID_BASE + 3,
            VARCHAR);
    public static final IcebergColumnHandle PARTITION_DATA = createColumnHandle("partition_data", FILE_LIST_ID_BASE + 4,
            VARCHAR);
    public static final IcebergColumnHandle SNAPSHOT_ID = createColumnHandle("snapshot_id", FILE_LIST_ID_BASE + 5,
            BIGINT);
    public static final IcebergColumnHandle TABLE_CATALOG = createColumnHandle("table_catalog", FILE_LIST_ID_BASE + 6,
            VARCHAR);
    public static final IcebergColumnHandle TABLE_SCHEMA = createColumnHandle("table_schema", FILE_LIST_ID_BASE + 7,
            VARCHAR);
    public static final IcebergColumnHandle TABLE_NAME = createColumnHandle("table_name", FILE_LIST_ID_BASE + 8,
            VARCHAR);

    private static final Map<String, IcebergColumnHandle> COLUMNS_BY_NAME = Map.of(
            FILE_PATH.getName(), FILE_PATH,
            FILE_SIZE.getName(), FILE_SIZE,
            RECORD_COUNT.getName(), RECORD_COUNT,
            FILE_FORMAT.getName(), FILE_FORMAT,
            PARTITION_DATA.getName(), PARTITION_DATA,
            SNAPSHOT_ID.getName(), SNAPSHOT_ID,
            TABLE_CATALOG.getName(), TABLE_CATALOG,
            TABLE_SCHEMA.getName(), TABLE_SCHEMA,
            TABLE_NAME.getName(), TABLE_NAME);

    public static boolean isFileListColumnId(int id) {
        return id >= FILE_LIST_ID_BASE && id <= FILE_LIST_ID_BASE + 8;
    }

    private final IcebergSplit split;
    private final IcebergTableHandle tableHandle;
    private final List<IcebergColumnHandle> columns;
    private final Map<Integer, Optional<String>> partitionKeys;
    private boolean finished;

    public FileListPageSource(
            IcebergSplit split,
            IcebergTableHandle tableHandle,
            List<IcebergColumnHandle> columns,
            Map<Integer, Optional<String>> partitionKeys) {
        this.split = requireNonNull(split, "split is null");
        this.tableHandle = requireNonNull(tableHandle, "tableHandle is null");
        this.columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
        this.partitionKeys = requireNonNull(partitionKeys, "partitionKeys is null");
    }

    @Override
    public long getCompletedBytes() {
        return 0;
    }

    @Override
    public long getReadTimeNanos() {
        return 0;
    }

    @Override
    public boolean isFinished() {
        return finished;
    }

    @Override
    public Page getNextPage() {
        if (finished) {
            return null;
        }

        finished = true;
        PageBuilder pageBuilder = new PageBuilder(columns.stream().map(IcebergColumnHandle::getType).toList());
        pageBuilder.declarePosition();
        for (int i = 0; i < columns.size(); i++) {
            IcebergColumnHandle column = columns.get(i);
            BlockBuilder blockBuilder = pageBuilder.getBlockBuilder(i);

            if (partitionKeys.containsKey(column.getId())) {
                Type trinoType = column.getType();
                Object partitionValue = deserializePartitionValue(trinoType,
                        partitionKeys.get(column.getId()).orElse(null), column.getName());
                io.trino.spi.type.TypeUtils.writeNativeValue(trinoType, blockBuilder, partitionValue);
            } else if (column.isPathColumn()) {
                VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(split.getPath()));
            } else if (column.isFileModifiedTimeColumn()) {
                // Return NULL for file modified time or fetch if possible (no easy access in
                // split currently without IO)
                blockBuilder.appendNull();
            } else if (column.getId() == FILE_PATH.getId()) {
                VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(split.getPath()));
            } else if (column.getId() == FILE_SIZE.getId()) {
                BIGINT.writeLong(blockBuilder, split.getFileSize());
            } else if (column.getId() == RECORD_COUNT.getId()) {
                BIGINT.writeLong(blockBuilder, split.getFileRecordCount());
            } else if (column.getId() == FILE_FORMAT.getId()) {
                VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(split.getFileFormat().name()));
            } else if (column.getId() == PARTITION_DATA.getId()) {
                VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(split.getPartitionDataJson()));
            } else if (column.getId() == SNAPSHOT_ID.getId()) {
                if (tableHandle.getSnapshotId().isPresent()) {
                    BIGINT.writeLong(blockBuilder, tableHandle.getSnapshotId().get());
                } else {
                    blockBuilder.appendNull();
                }
            } else if (column.getId() == TABLE_CATALOG.getId()) {
                VARCHAR.writeSlice(blockBuilder,
                        Slices.utf8Slice(tableHandle.getCatalog().getCatalogName().toString()));
            } else if (column.getId() == TABLE_SCHEMA.getId()) {
                VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(tableHandle.getSchemaName()));
            } else if (column.getId() == TABLE_NAME.getId()) {
                VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(tableHandle.getTableName()));
            } else {
                // Data column in file_list_only mode: return type-compatible file metadata
                // so queries like SELECT "year" return useful values instead of NULL.
                Type colType = column.getType();
                if (colType instanceof VarcharType) {
                    VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(split.getPath()));
                } else if (colType == BIGINT) {
                    BIGINT.writeLong(blockBuilder, split.getFileSize());
                } else if (colType instanceof IntegerType) {
                    IntegerType.INTEGER.writeLong(blockBuilder, split.getFileRecordCount());
                } else if (colType instanceof SmallintType) {
                    SmallintType.SMALLINT.writeLong(blockBuilder, split.getFileRecordCount());
                } else if (colType instanceof TinyintType) {
                    TinyintType.TINYINT.writeLong(blockBuilder, 0);
                } else {
                    blockBuilder.appendNull();
                }
            }
        }
        return pageBuilder.build();
    }

    @Override
    public long getMemoryUsage() {
        return 0;
    }

    @Override
    public void close()
            throws IOException {
        try {
            // No resources to close
        } catch (UncheckedIOException e) {
            throw new IOException(e);
        }
    }

    public static List<ColumnMetadata> getFileListPageColumnMetadata() {
        return COLUMNS_BY_NAME.values().stream()
                .map(column -> new ColumnMetadata(column.getName(), column.getType()))
                .toList();
    }

    public static Map<String, IcebergColumnHandle> getFileListColumnHandles() {
        return COLUMNS_BY_NAME;
    }

    private static IcebergColumnHandle createColumnHandle(String name, int id, Type type) {
        return new IcebergColumnHandle(
                new ColumnIdentity(id, name, PRIMITIVE, ImmutableList.of()),
                type,
                ImmutableList.of(),
                type,
                true,
                Optional.empty());
    }
}
