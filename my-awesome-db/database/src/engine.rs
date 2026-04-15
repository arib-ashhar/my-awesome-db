use std::{
    cmp::Ordering,
    collections::HashMap,
    hash::{Hash, Hasher},
    io::{BufRead, BufReader, Read, Write},
};

use anyhow::{Context, Result, anyhow, bail};
use common::{
    Data, DataType,
    query::{
        ComparisionOperator, ComparisionValue, CrossData, FilterData, Predicate, Query, QueryOp,
        SortSpec,
    },
};
use db_config::{
    DbContext,
    statistics::ColumnStat,
    table::ColumnSpec,
};

pub struct DatabaseEngine<DR: Read, DW: Write, MR: Read, MW: Write> {
    dbContext: DbContext,
    diskClient: DiskClient<DR, DW>,
    monitorClient: MonitorClient<MR, MW>,
    tableMap: HashMap<String, TableInfo>,
    nextScratchBlockId: u64,
    freeScratchBlockIds: Vec<u64>,
    spillThresholdBytes: usize,
}

impl<DR: Read, DW: Write, MR: Read, MW: Write> DatabaseEngine<DR, DW, MR, MW> {
    pub fn new(
        dbContext: DbContext,
        diskReader: DR,
        diskWriter: DW,
        monitorReader: MR,
        monitorWriter: MW,
    ) -> Self {
        Self {
            dbContext,
            diskClient: DiskClient::new(diskReader, diskWriter),
            monitorClient: MonitorClient::new(monitorReader, monitorWriter),
            tableMap: HashMap::new(),
            nextScratchBlockId: 0,
            freeScratchBlockIds: Vec::new(),
            spillThresholdBytes: 16 * 1024 * 1024,
        }
    }

    pub fn run(&mut self) -> Result<()> {
        self.buildTableMap();

        let query = self.monitorClient.readQuery()?;
        let memoryLimitBytes = self.monitorClient.getMemoryLimitBytes()?;
        self.spillThresholdBytes = computeSpillThreshold(memoryLimitBytes);

        let blockSize = self.diskClient.getBlockSize()?;
        self.diskClient.blockSize = blockSize;
        self.nextScratchBlockId = self.diskClient.getAnonStartBlock()?;

        let requiredColumns = self.getOutputColumns(&query.root)?;
        let resultRelation = self.executeNode(&query.root, &requiredColumns)?;

        self.monitorClient.beginValidation()?;
        self.streamRelationToMonitor(&resultRelation)?;
        self.monitorClient.finishValidation()?;
        Ok(())
    }

    fn buildTableMap(&mut self) {
        for tableSpec in self.dbContext.get_table_specs() {
            let mut columnIndexMap = HashMap::new();
            for (columnIndex, columnSpec) in tableSpec.column_specs.iter().enumerate() {
                columnIndexMap.insert(columnSpec.column_name.clone(), columnIndex);
            }

            self.tableMap.insert(
                tableSpec.name.clone(),
                TableInfo {
                    fileId: tableSpec.file_id.clone(),
                    columns: tableSpec
                        .column_specs
                        .iter()
                        .map(|columnSpec| ColumnMeta {
                            columnName: columnSpec.column_name.clone(),
                            dataType: columnSpec.data_type.clone(),
                            stats: columnSpec.stats.clone().unwrap_or_default(),
                        })
                        .collect(),
                    columnIndexMap,
                },
            );
        }
    }

    fn executeNode(&mut self, queryOp: &QueryOp, requiredColumns: &[String]) -> Result<Relation> {
        match queryOp {
            QueryOp::Scan(scanData) => self.executeScan(&scanData.table_id, requiredColumns),
            QueryOp::Filter(filterData) => self.executeFilter(filterData, requiredColumns),
            QueryOp::Project(projectData) => {
                let mut childRequiredColumns = Vec::new();
                let mut projectionPairs = Vec::new();
                for (fromColumn, toColumn) in &projectData.column_name_map {
                    if requiredColumns.contains(toColumn) {
                        pushUnique(&mut childRequiredColumns, fromColumn);
                        projectionPairs.push((fromColumn.clone(), toColumn.clone()));
                    }
                }

                let childRelation = self.executeNode(projectData.underlying.as_ref(), &childRequiredColumns)?;
                let sourceIndexes = projectionPairs
                    .iter()
                    .map(|(fromColumn, _)| childRelation.schema.indexOf(fromColumn))
                    .collect::<Result<Vec<_>>>()?;

                let mut outputColumns = Vec::new();
                for ((_, toColumn), sourceIndex) in projectionPairs.iter().zip(sourceIndexes.iter()) {
                    let columnMeta = &childRelation.schema.columns[*sourceIndex];
                    outputColumns.push(ColumnMeta {
                        columnName: toColumn.clone(),
                        dataType: columnMeta.dataType.clone(),
                        stats: columnMeta.stats.clone(),
                    });
                }

                let outputSchema = RelationSchema::fromColumns(outputColumns);
                let mut relationWriter = RelationWriter::new(outputSchema.clone(), self.spillThresholdBytes);
                let mut rowCursor = RowCursor::new(&childRelation);
                while let Some(row) = rowCursor.nextRow(&mut self.diskClient)? {
                    relationWriter.pushRow(
                        projectRow(&row, &sourceIndexes),
                        &mut self.diskClient,
                        &mut self.freeScratchBlockIds,
                        &mut self.nextScratchBlockId,
                    )?;
                }

                relationWriter.finish(
                    &mut self.diskClient,
                    &mut self.freeScratchBlockIds,
                    &mut self.nextScratchBlockId,
                )
            }
            QueryOp::Sort(sortData) => {
                let mut childRequiredColumns = requiredColumns.to_vec();
                for sortSpec in &sortData.sort_specs {
                    pushUnique(&mut childRequiredColumns, &sortSpec.column_name);
                }

                let childRelation = self.executeNode(sortData.underlying.as_ref(), &childRequiredColumns)?;
                let outputSchema = childRelation.schema.projectToRequired(requiredColumns)?;
                if self.canSkipSort(&childRelation.schema, &sortData.sort_specs) {
                    let childRows = self.materializeRelationRows(&childRelation)?;
                    let outputIndexes = childRelation.schema.indexesForRequired(requiredColumns)?;
                    let outputRows = childRows
                        .iter()
                        .map(|row| projectRow(row, &outputIndexes))
                        .collect::<Vec<_>>();
                    return self.maybeSpillRelation(Relation::fromMemory(outputSchema, outputRows));
                }

                self.executeExternalSort(
                    &childRelation,
                    &sortData.sort_specs,
                    &outputSchema,
                    requiredColumns,
                )
            }
            QueryOp::Cross(crossData) => self.executeCross(crossData, requiredColumns),
        }
    }

    fn executeScan(&mut self, tableName: &str, requiredColumns: &[String]) -> Result<Relation> {
        let tableInfo = self
            .tableMap
            .get(tableName)
            .with_context(|| format!("Unknown table {}", tableName))?;

        let outputColumns = tableInfo
            .columns
            .iter()
            .filter(|columnMeta| requiredColumns.contains(&columnMeta.columnName))
            .cloned()
            .collect::<Vec<_>>();
        let schema = RelationSchema::fromColumns(outputColumns);
        let selectedIndexes = schema
            .columns
            .iter()
            .map(|columnMeta| {
                tableInfo
                    .columnIndexMap
                    .get(&columnMeta.columnName)
                    .copied()
                    .ok_or_else(|| anyhow!("Unknown column {}", columnMeta.columnName))
            })
            .collect::<Result<Vec<_>>>()?;

        let startBlockId = self.diskClient.getFileStartBlock(&tableInfo.fileId)?;
        let numBlocks = self.diskClient.getFileNumBlocks(&tableInfo.fileId)?;
        let batchBlocks = 32u64;
        let mut relationWriter = RelationWriter::new(schema.clone(), self.spillThresholdBytes);

        let fullColumnSpecs = tableInfo
            .columns
            .iter()
            .map(|columnMeta| ColumnSpec {
                column_name: columnMeta.columnName.clone(),
                data_type: columnMeta.dataType.clone(),
                stats: if columnMeta.stats.is_empty() {
                    None
                } else {
                    Some(columnMeta.stats.clone())
                },
            })
            .collect::<Vec<_>>();

        let mut processedBlocks = 0u64;
        while processedBlocks < numBlocks {
            let currentBatch = (numBlocks - processedBlocks).min(batchBlocks);
            let blockBytes = self
                .diskClient
                .getBlocks(startBlockId + processedBlocks, currentBatch)?;

            for batchIndex in 0..currentBatch as usize {
                let startOffset = batchIndex * self.diskClient.blockSize as usize;
                let endOffset = startOffset + self.diskClient.blockSize as usize;
                let blockBytes = &blockBytes[startOffset..endOffset];
                let rowCount =
                    u16::from_le_bytes([blockBytes[blockBytes.len() - 2], blockBytes[blockBytes.len() - 1]]);
                let mut currentOffset = 0usize;

                for _ in 0..rowCount {
                    let mut values = Vec::with_capacity(selectedIndexes.len());
                    for (columnIndex, columnSpec) in fullColumnSpecs.iter().enumerate() {
                        let (value, nextOffset) =
                            decodeValue(blockBytes, currentOffset, &columnSpec.data_type)?;
                        if selectedIndexes.contains(&columnIndex) {
                            values.push(value);
                        }
                        currentOffset = nextOffset;
                    }

                    relationWriter.pushRow(
                        Row { values },
                        &mut self.diskClient,
                        &mut self.freeScratchBlockIds,
                        &mut self.nextScratchBlockId,
                    )?;
                }
            }

            processedBlocks += currentBatch;
        }

        relationWriter.finish(
            &mut self.diskClient,
            &mut self.freeScratchBlockIds,
            &mut self.nextScratchBlockId,
        )
    }

    fn executeFilter(&mut self, filterData: &FilterData, requiredColumns: &[String]) -> Result<Relation> {
        if let QueryOp::Cross(crossData) = filterData.underlying.as_ref() {
            return self.executeFilterOverCross(crossData, &filterData.predicates, requiredColumns);
        }

        let mut childRequiredColumns = requiredColumns.to_vec();
        for predicate in &filterData.predicates {
            pushUnique(&mut childRequiredColumns, &predicate.column_name);
            if let ComparisionValue::Column(columnName) = &predicate.value {
                pushUnique(&mut childRequiredColumns, columnName);
            }
        }

        let childRelation = self.executeNode(filterData.underlying.as_ref(), &childRequiredColumns)?;
        let outputSchema = childRelation.schema.projectToRequired(requiredColumns)?;
        let outputIndexes = childRelation.schema.indexesForRequired(requiredColumns)?;
        let mut relationWriter = RelationWriter::new(outputSchema.clone(), self.spillThresholdBytes);
        let mut rowCursor = RowCursor::new(&childRelation);
        while let Some(row) = rowCursor.nextRow(&mut self.diskClient)? {
            if evaluatePredicates(&childRelation.schema, &row, &filterData.predicates)? {
                relationWriter.pushRow(
                    projectRow(&row, &outputIndexes),
                    &mut self.diskClient,
                    &mut self.freeScratchBlockIds,
                    &mut self.nextScratchBlockId,
                )?;
            }
        }

        relationWriter.finish(
            &mut self.diskClient,
            &mut self.freeScratchBlockIds,
            &mut self.nextScratchBlockId,
        )
    }

    fn executeCross(&mut self, crossData: &CrossData, requiredColumns: &[String]) -> Result<Relation> {
        let leftOutputColumns = self.getOutputColumns(crossData.left.as_ref())?;
        let rightOutputColumns = self.getOutputColumns(crossData.right.as_ref())?;

        let leftRequiredColumns = requiredColumns
            .iter()
            .filter(|columnName| leftOutputColumns.contains(columnName))
            .cloned()
            .collect::<Vec<_>>();
        let rightRequiredColumns = requiredColumns
            .iter()
            .filter(|columnName| rightOutputColumns.contains(columnName))
            .cloned()
            .collect::<Vec<_>>();

        let leftRelation = self.executeNode(crossData.left.as_ref(), &leftRequiredColumns)?;
        let rightRelation = self.executeNode(crossData.right.as_ref(), &rightRequiredColumns)?;
        let combinedSchema = combineSchemas(&leftRelation.schema, &rightRelation.schema);
        let outputSchema = combinedSchema.projectToRequired(requiredColumns)?;
        let outputIndexes = combinedSchema.indexesForRequired(requiredColumns)?;
        self.executeNestedLoopProduct(
            &leftRelation,
            &rightRelation,
            &combinedSchema,
            &[],
            &outputSchema,
            &outputIndexes,
        )
    }

    fn executeFilterOverCross(
        &mut self,
        crossData: &CrossData,
        predicates: &[Predicate],
        requiredColumns: &[String],
    ) -> Result<Relation> {
        let mut operandNodes = Vec::new();
        flattenCrossOperands(crossData.left.as_ref(), &mut operandNodes);
        flattenCrossOperands(crossData.right.as_ref(), &mut operandNodes);

        let operandOutputColumns = operandNodes
            .iter()
            .map(|queryOp| self.getOutputColumns(queryOp))
            .collect::<Result<Vec<_>>>()?;
        let mut operandRequiredColumns = vec![Vec::new(); operandNodes.len()];
        let mut operandPredicates = vec![Vec::new(); operandNodes.len()];
        let mut remainingPredicates = Vec::new();

        for columnName in requiredColumns {
            for (operandIndex, outputColumns) in operandOutputColumns.iter().enumerate() {
                if outputColumns.contains(columnName) {
                    pushUnique(&mut operandRequiredColumns[operandIndex], columnName);
                }
            }
        }

        for predicate in predicates {
            let operandIndexes = referencedOperandIndexes(predicate, &operandOutputColumns)?;
            for operandIndex in &operandIndexes {
                pushUnique(&mut operandRequiredColumns[*operandIndex], &predicate.column_name);
                if let ComparisionValue::Column(columnName) = &predicate.value {
                    pushUnique(&mut operandRequiredColumns[*operandIndex], columnName);
                }
            }

            if operandIndexes.len() == 1 {
                operandPredicates[operandIndexes[0]].push(predicate.clone());
            } else {
                remainingPredicates.push(predicate.clone());
            }
        }

        let mut operands = Vec::new();
        for operandIndex in 0..operandNodes.len() {
            let mut relation =
                self.executeNode(operandNodes[operandIndex], &operandRequiredColumns[operandIndex])?;
            if !operandPredicates[operandIndex].is_empty() {
                relation = self.filterRelation(&relation, &operandPredicates[operandIndex])?;
            }
            operands.push(JoinOperand {
                relation,
                outputColumns: operandOutputColumns[operandIndex].clone(),
            });
        }

        let startOperandIndex = operands
            .iter()
            .enumerate()
            .min_by_key(|(_, operand)| relationRowCount(&operand.relation))
            .map(|(operandIndex, _)| operandIndex)
            .unwrap_or(0);
        let mut currentOperand = operands.remove(startOperandIndex);

        while !operands.is_empty() {
            let nextOperandIndex = chooseNextJoinOperand(
                &currentOperand.outputColumns,
                &remainingPredicates,
                &operands,
            );
            let nextOperand = operands.remove(nextOperandIndex);
            let combinedSchema =
                combineSchemas(&currentOperand.relation.schema, &nextOperand.relation.schema);
            let combinedColumns = combinedSchema
                .columns
                .iter()
                .map(|columnMeta| columnMeta.columnName.clone())
                .collect::<Vec<_>>();
            let executablePredicates = remainingPredicates
                .iter()
                .filter(|predicate| predicateColumnsAvailable(predicate, &combinedColumns))
                .cloned()
                .collect::<Vec<_>>();
            remainingPredicates.retain(|predicate| !predicateColumnsAvailable(predicate, &combinedColumns));

            let joinPredicates = executablePredicates
                .iter()
                .filter_map(|predicate| {
                    if predicate.operator != ComparisionOperator::EQ {
                        return None;
                    }

                    let ComparisionValue::Column(columnName) = &predicate.value else {
                        return None;
                    };
                    let leftHasColumn = currentOperand.outputColumns.contains(&predicate.column_name);
                    let rightHasColumn = nextOperand.outputColumns.contains(&predicate.column_name);
                    let leftHasValue = currentOperand.outputColumns.contains(columnName);
                    let rightHasValue = nextOperand.outputColumns.contains(columnName);

                    if leftHasColumn && rightHasValue {
                        Some((predicate.column_name.clone(), columnName.clone()))
                    } else if rightHasColumn && leftHasValue {
                        Some((columnName.clone(), predicate.column_name.clone()))
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();

            let joinedRelation = if !joinPredicates.is_empty() {
                let leftKeyIndexes = resolveJoinIndexes(
                    &currentOperand.relation.schema,
                    &nextOperand.relation.schema,
                    &joinPredicates,
                    true,
                )?;
                let rightKeyIndexes = resolveJoinIndexes(
                    &currentOperand.relation.schema,
                    &nextOperand.relation.schema,
                    &joinPredicates,
                    false,
                )?;
                let outputSchema = combinedSchema.clone();
                let outputIndexes = (0..combinedSchema.columns.len()).collect::<Vec<_>>();
                self.executePartitionedJoin(
                    &currentOperand.relation,
                    &nextOperand.relation,
                    &leftKeyIndexes,
                    &rightKeyIndexes,
                    &executablePredicates,
                    &combinedSchema,
                    &outputSchema,
                    &outputIndexes,
                )?
            } else {
                let outputSchema = combinedSchema.clone();
                let outputIndexes = (0..combinedSchema.columns.len()).collect::<Vec<_>>();
                self.executeNestedLoopProduct(
                    &currentOperand.relation,
                    &nextOperand.relation,
                    &combinedSchema,
                    &executablePredicates,
                    &outputSchema,
                    &outputIndexes,
                )?
            };

            currentOperand = JoinOperand {
                relation: joinedRelation,
                outputColumns: combinedColumns,
            };
        }

        if !remainingPredicates.is_empty() {
            currentOperand.relation = self.filterRelation(&currentOperand.relation, &remainingPredicates)?;
        }

        self.projectRelation(&currentOperand.relation, requiredColumns)
    }

    fn projectRelation(&mut self, relation: &Relation, requiredColumns: &[String]) -> Result<Relation> {
        let outputSchema = relation.schema.projectToRequired(requiredColumns)?;
        let outputIndexes = relation.schema.indexesForRequired(requiredColumns)?;
        let mut relationWriter = RelationWriter::new(outputSchema.clone(), self.spillThresholdBytes);
        let mut rowCursor = RowCursor::new(relation);
        while let Some(row) = rowCursor.nextRow(&mut self.diskClient)? {
            relationWriter.pushRow(
                projectRow(&row, &outputIndexes),
                &mut self.diskClient,
                &mut self.freeScratchBlockIds,
                &mut self.nextScratchBlockId,
            )?;
        }

        relationWriter.finish(
            &mut self.diskClient,
            &mut self.freeScratchBlockIds,
            &mut self.nextScratchBlockId,
        )
    }

    fn canSkipSort(&self, schema: &RelationSchema, sortSpecs: &[SortSpec]) -> bool {
        if sortSpecs.len() != 1 || !sortSpecs[0].ascending {
            return false;
        }

        if let Ok(columnIndex) = schema.indexOf(&sortSpecs[0].column_name) {
            return schema.columns[columnIndex]
                .stats
                .iter()
                .any(|columnStat| matches!(columnStat, ColumnStat::IsPhysicallyOrdered));
        }

        false
    }

    fn getOutputColumns(&self, queryOp: &QueryOp) -> Result<Vec<String>> {
        match queryOp {
            QueryOp::Scan(scanData) => {
                let tableInfo = self
                    .tableMap
                    .get(&scanData.table_id)
                    .with_context(|| format!("Unknown table {}", scanData.table_id))?;
                Ok(tableInfo
                    .columns
                    .iter()
                    .map(|columnMeta| columnMeta.columnName.clone())
                    .collect())
            }
            QueryOp::Filter(filterData) => self.getOutputColumns(filterData.underlying.as_ref()),
            QueryOp::Project(projectData) => Ok(projectData
                .column_name_map
                .iter()
                .map(|(_, toColumn)| toColumn.clone())
                .collect()),
            QueryOp::Sort(sortData) => self.getOutputColumns(sortData.underlying.as_ref()),
            QueryOp::Cross(crossData) => {
                let mut outputColumns = self.getOutputColumns(crossData.left.as_ref())?;
                outputColumns.extend(self.getOutputColumns(crossData.right.as_ref())?);
                Ok(outputColumns)
            }
        }
    }

    fn executeExternalSort(
        &mut self,
        relation: &Relation,
        sortSpecs: &[SortSpec],
        outputSchema: &RelationSchema,
        requiredColumns: &[String],
    ) -> Result<Relation> {
        let outputIndexes = relation.schema.indexesForRequired(requiredColumns)?;
        let runThresholdBytes = (self.spillThresholdBytes / 2).max(4 * 1024 * 1024);
        let mut currentChunk = Vec::new();
        let mut currentChunkBytes = 0usize;
        let mut runRelations = Vec::new();

        match &relation.storage {
            RelationStorage::Memory(rows) => {
                for row in rows {
                    self.pushSortChunkRow(
                        row.clone(),
                        &relation.schema,
                        sortSpecs,
                        &outputIndexes,
                        outputSchema,
                        runThresholdBytes,
                        &mut currentChunk,
                        &mut currentChunkBytes,
                        &mut runRelations,
                    )?;
                }
            }
            RelationStorage::Scratch(scratchRelation) => {
                for blockId in &scratchRelation.blockIds {
                    let blockBytes = self.diskClient.getBlock(*blockId)?;
                    let rowCount = u16::from_le_bytes([
                        blockBytes[blockBytes.len() - 2],
                        blockBytes[blockBytes.len() - 1],
                    ]);
                    let mut currentOffset = 0usize;

                    for _ in 0..rowCount {
                        let mut values = Vec::with_capacity(relation.schema.columns.len());
                        for columnMeta in &relation.schema.columns {
                            let (value, nextOffset) =
                                decodeValue(&blockBytes, currentOffset, &columnMeta.dataType)?;
                            values.push(value);
                            currentOffset = nextOffset;
                        }

                        self.pushSortChunkRow(
                            Row { values },
                            &relation.schema,
                            sortSpecs,
                            &outputIndexes,
                            outputSchema,
                            runThresholdBytes,
                            &mut currentChunk,
                            &mut currentChunkBytes,
                            &mut runRelations,
                        )?;
                    }
                }
            }
        }

        if !currentChunk.is_empty() || runRelations.is_empty() {
            let runRelation = self.flushSortedRun(
                &relation.schema,
                sortSpecs,
                &outputIndexes,
                outputSchema,
                &mut currentChunk,
            )?;
            runRelations.push(runRelation);
        }

        self.mergeSortedRuns(outputSchema.clone(), sortSpecs, runRelations)
    }

    fn pushSortChunkRow(
        &mut self,
        row: Row,
        inputSchema: &RelationSchema,
        sortSpecs: &[SortSpec],
        outputIndexes: &[usize],
        outputSchema: &RelationSchema,
        runThresholdBytes: usize,
        currentChunk: &mut Vec<Row>,
        currentChunkBytes: &mut usize,
        runRelations: &mut Vec<Relation>,
    ) -> Result<()> {
        *currentChunkBytes += estimateRowBytes(&row);
        currentChunk.push(row);

        if *currentChunkBytes >= runThresholdBytes {
            let runRelation =
                self.flushSortedRun(inputSchema, sortSpecs, outputIndexes, outputSchema, currentChunk)?;
            runRelations.push(runRelation);
            *currentChunkBytes = 0;
        }

        Ok(())
    }

    fn flushSortedRun(
        &mut self,
        inputSchema: &RelationSchema,
        sortSpecs: &[SortSpec],
        outputIndexes: &[usize],
        outputSchema: &RelationSchema,
        rows: &mut Vec<Row>,
    ) -> Result<Relation> {
        rows.sort_by(|leftRow, rightRow| compareRows(inputSchema, leftRow, rightRow, sortSpecs));
        let outputRows = rows
            .iter()
            .map(|row| projectRow(row, outputIndexes))
            .collect::<Vec<_>>();
        rows.clear();
        self.maybeSpillRelation(Relation::fromMemory(outputSchema.clone(), outputRows))
    }

    fn mergeSortedRuns(
        &mut self,
        outputSchema: RelationSchema,
        sortSpecs: &[SortSpec],
        mut runRelations: Vec<Relation>,
    ) -> Result<Relation> {
        if runRelations.len() == 1 {
            return Ok(runRelations.remove(0));
        }

        let mergeFanIn = 8usize;
        while runRelations.len() > 1 {
            let mut nextRuns = Vec::new();
            let mut startIndex = 0usize;

            while startIndex < runRelations.len() {
                let endIndex = (startIndex + mergeFanIn).min(runRelations.len());
                let mergedRun =
                    self.mergeRunGroup(outputSchema.clone(), sortSpecs, &runRelations[startIndex..endIndex])?;
                nextRuns.push(mergedRun);
                startIndex = endIndex;
            }

            for relation in &runRelations {
                self.releaseRelationScratch(relation);
            }
            runRelations = nextRuns;
        }

        Ok(runRelations.remove(0))
    }

    fn mergeRunGroup(
        &mut self,
        outputSchema: RelationSchema,
        sortSpecs: &[SortSpec],
        runRelations: &[Relation],
    ) -> Result<Relation> {
        let mut rowCursors = Vec::new();
        for relation in runRelations {
            rowCursors.push(RowCursor::new(relation));
        }
        let mut currentRows = Vec::new();

        for rowCursor in &mut rowCursors {
            currentRows.push(rowCursor.nextRow(&mut self.diskClient)?);
        }

        let mut relationWriter = RelationWriter::new(outputSchema.clone(), self.spillThresholdBytes);
        loop {
            let mut bestIndex: Option<usize> = None;
            for (runIndex, row) in currentRows.iter().enumerate() {
                if let Some(candidateRow) = row {
                    if let Some(existingIndex) = bestIndex {
                        let existingRow = currentRows[existingIndex].as_ref().unwrap();
                        if compareRows(&outputSchema, candidateRow, existingRow, sortSpecs) == Ordering::Less {
                            bestIndex = Some(runIndex);
                        }
                    } else {
                        bestIndex = Some(runIndex);
                    }
                }
            }

            let Some(bestIndex) = bestIndex else {
                break;
            };

            relationWriter.pushRow(
                currentRows[bestIndex].take().unwrap(),
                &mut self.diskClient,
                &mut self.freeScratchBlockIds,
                &mut self.nextScratchBlockId,
            )?;
            currentRows[bestIndex] = rowCursors[bestIndex].nextRow(&mut self.diskClient)?;
        }

        relationWriter.finish(
            &mut self.diskClient,
            &mut self.freeScratchBlockIds,
            &mut self.nextScratchBlockId,
        )
    }

    fn executePartitionedJoin(
        &mut self,
        leftRelation: &Relation,
        rightRelation: &Relation,
        leftKeyIndexes: &[usize],
        rightKeyIndexes: &[usize],
        residualPredicates: &[Predicate],
        combinedSchema: &RelationSchema,
        outputSchema: &RelationSchema,
        outputIndexes: &[usize],
    ) -> Result<Relation> {
        let mut relationWriter = RelationWriter::new(outputSchema.clone(), self.spillThresholdBytes);
        self.executePartitionedJoinRecursive(
            leftRelation,
            rightRelation,
            leftKeyIndexes,
            rightKeyIndexes,
            residualPredicates,
            combinedSchema,
            outputIndexes,
            0,
            &mut relationWriter,
        )?;

        relationWriter.finish(
            &mut self.diskClient,
            &mut self.freeScratchBlockIds,
            &mut self.nextScratchBlockId,
        )
    }

    fn executePartitionedJoinRecursive(
        &mut self,
        leftRelation: &Relation,
        rightRelation: &Relation,
        leftKeyIndexes: &[usize],
        rightKeyIndexes: &[usize],
        residualPredicates: &[Predicate],
        combinedSchema: &RelationSchema,
        outputIndexes: &[usize],
        recursionDepth: usize,
        relationWriter: &mut RelationWriter,
    ) -> Result<()> {
        let smallerRelationBytes = estimateRelationBytes(leftRelation, self.diskClient.blockSize as usize)
            .min(estimateRelationBytes(rightRelation, self.diskClient.blockSize as usize));
        let targetPartitionBytes = (self.spillThresholdBytes / 2).max(self.diskClient.blockSize as usize * 8);
        let partitionCount = choosePartitionCount(smallerRelationBytes, targetPartitionBytes);

        if partitionCount <= 1 || recursionDepth >= 3 {
            return self.executeInMemoryHashJoin(
                leftRelation,
                rightRelation,
                leftKeyIndexes,
                rightKeyIndexes,
                residualPredicates,
                combinedSchema,
                outputIndexes,
                relationWriter,
            );
        }

        let partitionSeed = recursionDepth as u64;
        let leftPartitions =
            self.partitionRelation(leftRelation, leftKeyIndexes, partitionCount, partitionSeed)?;
        let rightPartitions =
            self.partitionRelation(rightRelation, rightKeyIndexes, partitionCount, partitionSeed)?;

        for partitionIndex in 0..partitionCount {
            if leftPartitions[partitionIndex].rowCount == 0 || rightPartitions[partitionIndex].rowCount == 0 {
                continue;
            }

            let leftPartitionRelation = Relation {
                schema: leftRelation.schema.clone(),
                storage: RelationStorage::Scratch(leftPartitions[partitionIndex].clone()),
            };
            let rightPartitionRelation = Relation {
                schema: rightRelation.schema.clone(),
                storage: RelationStorage::Scratch(rightPartitions[partitionIndex].clone()),
            };
            let smallerPartitionBytes =
                estimateRelationBytes(&leftPartitionRelation, self.diskClient.blockSize as usize)
                    .min(estimateRelationBytes(&rightPartitionRelation, self.diskClient.blockSize as usize));

            if smallerPartitionBytes > targetPartitionBytes && recursionDepth < 3 {
                self.executePartitionedJoinRecursive(
                    &leftPartitionRelation,
                    &rightPartitionRelation,
                    leftKeyIndexes,
                    rightKeyIndexes,
                    residualPredicates,
                    combinedSchema,
                    outputIndexes,
                    recursionDepth + 1,
                    relationWriter,
                )?;
            } else {
                self.executeInMemoryHashJoin(
                    &leftPartitionRelation,
                    &rightPartitionRelation,
                    leftKeyIndexes,
                    rightKeyIndexes,
                    residualPredicates,
                    combinedSchema,
                    outputIndexes,
                    relationWriter,
                )?;
            }
        }

        for partition in &leftPartitions {
            self.releaseScratchRelation(partition);
        }
        for partition in &rightPartitions {
            self.releaseScratchRelation(partition);
        }

        Ok(())
    }

    fn executeInMemoryHashJoin(
        &mut self,
        leftRelation: &Relation,
        rightRelation: &Relation,
        leftKeyIndexes: &[usize],
        rightKeyIndexes: &[usize],
        residualPredicates: &[Predicate],
        combinedSchema: &RelationSchema,
        outputIndexes: &[usize],
        relationWriter: &mut RelationWriter,
    ) -> Result<()> {
        let leftRows = self.readAllRelationRows(leftRelation)?;
        let rightRows = self.readAllRelationRows(rightRelation)?;

        if leftRows.len() <= rightRows.len() {
            let mut leftHashMap = HashMap::<RowKey, Vec<Row>>::new();
            for leftRow in &leftRows {
                leftHashMap
                    .entry(RowKey::fromRow(leftRow, leftKeyIndexes))
                    .or_default()
                    .push(leftRow.clone());
            }

            for rightRow in &rightRows {
                let rowKey = RowKey::fromRow(rightRow, rightKeyIndexes);
                if let Some(leftRowsForKey) = leftHashMap.get(&rowKey) {
                    for leftRow in leftRowsForKey {
                        let joinedRow = combineRows(leftRow, rightRow);
                        if evaluatePredicates(combinedSchema, &joinedRow, residualPredicates)? {
                            relationWriter.pushRow(
                                projectRow(&joinedRow, outputIndexes),
                                &mut self.diskClient,
                                &mut self.freeScratchBlockIds,
                                &mut self.nextScratchBlockId,
                            )?;
                        }
                    }
                }
            }
        } else {
            let mut rightHashMap = HashMap::<RowKey, Vec<Row>>::new();
            for rightRow in &rightRows {
                rightHashMap
                    .entry(RowKey::fromRow(rightRow, rightKeyIndexes))
                    .or_default()
                    .push(rightRow.clone());
            }

            for leftRow in &leftRows {
                let rowKey = RowKey::fromRow(leftRow, leftKeyIndexes);
                if let Some(rightRowsForKey) = rightHashMap.get(&rowKey) {
                    for rightRow in rightRowsForKey {
                        let joinedRow = combineRows(leftRow, rightRow);
                        if evaluatePredicates(combinedSchema, &joinedRow, residualPredicates)? {
                            relationWriter.pushRow(
                                projectRow(&joinedRow, outputIndexes),
                                &mut self.diskClient,
                                &mut self.freeScratchBlockIds,
                                &mut self.nextScratchBlockId,
                            )?;
                        }
                    }
                }
            }
        }

        Ok(())
    }

    fn allocateScratchBlockId(&mut self) -> u64 {
        self.freeScratchBlockIds.pop().unwrap_or_else(|| {
            let blockId = self.nextScratchBlockId;
            self.nextScratchBlockId += 1;
            blockId
        })
    }

    fn releaseScratchRelation(&mut self, scratchRelation: &ScratchRelation) {
        self.freeScratchBlockIds
            .extend(scratchRelation.blockIds.iter().rev().copied());
    }

    fn releaseRelationScratch(&mut self, relation: &Relation) {
        if let RelationStorage::Scratch(scratchRelation) = &relation.storage {
            self.releaseScratchRelation(scratchRelation);
        }
    }

    fn executeNestedLoopProduct(
        &mut self,
        leftRelation: &Relation,
        rightRelation: &Relation,
        combinedSchema: &RelationSchema,
        predicates: &[Predicate],
        outputSchema: &RelationSchema,
        outputIndexes: &[usize],
    ) -> Result<Relation> {
        let leftRowCount = relationRowCount(leftRelation);
        let rightRowCount = relationRowCount(rightRelation);
        let mut relationWriter = RelationWriter::new(outputSchema.clone(), self.spillThresholdBytes);

        if leftRowCount <= rightRowCount {
            let leftRows = self.materializeRelationRows(leftRelation)?;
            for leftRow in &leftRows {
                let mut rightCursor = RowCursor::new(rightRelation);
                while let Some(rightRow) = rightCursor.nextRow(&mut self.diskClient)? {
                    let joinedRow = combineRows(leftRow, &rightRow);
                    if evaluatePredicates(combinedSchema, &joinedRow, predicates)? {
                        relationWriter.pushRow(
                            projectRow(&joinedRow, outputIndexes),
                            &mut self.diskClient,
                            &mut self.freeScratchBlockIds,
                            &mut self.nextScratchBlockId,
                        )?;
                    }
                }
            }
        } else {
            let rightRows = self.materializeRelationRows(rightRelation)?;
            let mut leftCursor = RowCursor::new(leftRelation);
            while let Some(leftRow) = leftCursor.nextRow(&mut self.diskClient)? {
                for rightRow in &rightRows {
                    let joinedRow = combineRows(&leftRow, rightRow);
                    if evaluatePredicates(combinedSchema, &joinedRow, predicates)? {
                        relationWriter.pushRow(
                            projectRow(&joinedRow, outputIndexes),
                            &mut self.diskClient,
                            &mut self.freeScratchBlockIds,
                            &mut self.nextScratchBlockId,
                        )?;
                    }
                }
            }
        }

        relationWriter.finish(
            &mut self.diskClient,
            &mut self.freeScratchBlockIds,
            &mut self.nextScratchBlockId,
        )
    }

    fn partitionRelation(
        &mut self,
        relation: &Relation,
        keyIndexes: &[usize],
        partitionCount: usize,
        partitionSeed: u64,
    ) -> Result<Vec<ScratchRelation>> {
        let mut partitionWriters = (0..partitionCount)
            .map(|_| ScratchRelationWriter::new(self.diskClient.blockSize as usize))
            .collect::<Vec<_>>();

        match &relation.storage {
            RelationStorage::Memory(rows) => {
                for row in rows {
                    let partitionIndex =
                        partitionIndexForRow(row, keyIndexes, partitionCount, partitionSeed);
                    partitionWriters[partitionIndex].pushRow(
                        row,
                        &mut self.diskClient,
                        &mut self.freeScratchBlockIds,
                        &mut self.nextScratchBlockId,
                    )?;
                }
            }
            RelationStorage::Scratch(scratchRelation) => {
                for blockId in &scratchRelation.blockIds {
                    let blockBytes = self.diskClient.getBlock(*blockId)?;
                    let rowCount = u16::from_le_bytes([
                        blockBytes[blockBytes.len() - 2],
                        blockBytes[blockBytes.len() - 1],
                    ]);
                    let mut currentOffset = 0usize;

                    for _ in 0..rowCount {
                        let mut values = Vec::with_capacity(relation.schema.columns.len());
                        for columnMeta in &relation.schema.columns {
                            let (value, nextOffset) =
                                decodeValue(&blockBytes, currentOffset, &columnMeta.dataType)?;
                            values.push(value);
                            currentOffset = nextOffset;
                        }

                        let row = Row { values };
                        let partitionIndex =
                            partitionIndexForRow(&row, keyIndexes, partitionCount, partitionSeed);
                        partitionWriters[partitionIndex].pushRow(
                            &row,
                            &mut self.diskClient,
                            &mut self.freeScratchBlockIds,
                            &mut self.nextScratchBlockId,
                        )?;
                    }
                }
            }
        }

        let mut partitions = Vec::new();
        for partitionWriter in &mut partitionWriters {
            partitions.push(partitionWriter.finish(
                &mut self.diskClient,
                &mut self.freeScratchBlockIds,
                &mut self.nextScratchBlockId,
            )?);
        }
        Ok(partitions)
    }

    fn maybeSpillRelation(&mut self, relation: Relation) -> Result<Relation> {
        let RelationStorage::Memory(rows) = &relation.storage else {
            return Ok(relation);
        };

        let totalBytes = estimateRowsBytes(rows);
        if totalBytes <= self.spillThresholdBytes {
            return Ok(relation);
        }

        let scratchRelation = self.writeRowsToScratch(&relation.schema, rows)?;
        Ok(Relation {
            schema: relation.schema,
            storage: RelationStorage::Scratch(scratchRelation),
        })
    }

    fn filterRelation(&mut self, relation: &Relation, predicates: &[Predicate]) -> Result<Relation> {
        let mut relationWriter = RelationWriter::new(relation.schema.clone(), self.spillThresholdBytes);
        let mut rowCursor = RowCursor::new(relation);
        while let Some(row) = rowCursor.nextRow(&mut self.diskClient)? {
            if evaluatePredicates(&relation.schema, &row, predicates)? {
                relationWriter.pushRow(
                    row,
                    &mut self.diskClient,
                    &mut self.freeScratchBlockIds,
                    &mut self.nextScratchBlockId,
                )?;
            }
        }

        relationWriter.finish(
            &mut self.diskClient,
            &mut self.freeScratchBlockIds,
            &mut self.nextScratchBlockId,
        )
    }

    fn materializeRelationRows(&mut self, relation: &Relation) -> Result<Vec<Row>> {
        match &relation.storage {
            RelationStorage::Memory(rows) => Ok(rows.clone()),
            RelationStorage::Scratch(scratchRelation) => self.readRowsFromScratch(&relation.schema, scratchRelation),
        }
    }

    fn readAllRelationRows(&mut self, relation: &Relation) -> Result<Vec<Row>> {
        match &relation.storage {
            RelationStorage::Memory(rows) => Ok(rows.clone()),
            RelationStorage::Scratch(scratchRelation) => {
                self.readRowsFromScratch(&relation.schema, scratchRelation)
            }
        }
    }

    fn streamRelationToMonitor(&mut self, relation: &Relation) -> Result<()> {
        match &relation.storage {
            RelationStorage::Memory(rows) => {
                for row in rows {
                    self.monitorClient.writeRow(row)?;
                }
                Ok(())
            }
            RelationStorage::Scratch(scratchRelation) => {
                for blockId in &scratchRelation.blockIds {
                    let blockBytes = self.diskClient.getBlock(*blockId)?;
                    let mut currentOffset = 0usize;
                    let rowCount = u16::from_le_bytes([
                        blockBytes[blockBytes.len() - 2],
                        blockBytes[blockBytes.len() - 1],
                    ]);

                    for _ in 0..rowCount {
                        let mut values = Vec::with_capacity(relation.schema.columns.len());
                        for columnMeta in &relation.schema.columns {
                            let (value, nextOffset) =
                                decodeValue(&blockBytes, currentOffset, &columnMeta.dataType)?;
                            values.push(value);
                            currentOffset = nextOffset;
                        }
                        self.monitorClient.writeRow(&Row { values })?;
                    }
                }
                Ok(())
            }
        }
    }

    fn readRowsFromScratch(
        &mut self,
        schema: &RelationSchema,
        scratchRelation: &ScratchRelation,
    ) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        for blockId in &scratchRelation.blockIds {
            let blockBytes = self.diskClient.getBlock(*blockId)?;
            let rowCount = u16::from_le_bytes([
                blockBytes[blockBytes.len() - 2],
                blockBytes[blockBytes.len() - 1],
            ]);
            let mut currentOffset = 0usize;

            for _ in 0..rowCount {
                let mut values = Vec::with_capacity(schema.columns.len());
                for columnMeta in &schema.columns {
                    let (value, nextOffset) = decodeValue(&blockBytes, currentOffset, &columnMeta.dataType)?;
                    values.push(value);
                    currentOffset = nextOffset;
                }
                rows.push(Row { values });
            }
        }
        Ok(rows)
    }

    fn writeRowsToScratch(
        &mut self,
        schema: &RelationSchema,
        rows: &[Row],
    ) -> Result<ScratchRelation> {
        let blockSize = self.diskClient.blockSize as usize;
        let payloadCapacity = blockSize - 2;
        let mut currentBlock = vec![0u8; blockSize];
        let mut currentOffset = 0usize;
        let mut currentRowCount = 0u16;
        let mut blockIds = Vec::new();

        for row in rows {
            let rowBytes = encodeRow(row)?;
            if rowBytes.len() > payloadCapacity {
                bail!("Row larger than block payload");
            }

            if currentOffset + rowBytes.len() > payloadCapacity {
                currentBlock[payloadCapacity..blockSize].copy_from_slice(&currentRowCount.to_le_bytes());
                let blockId = self.allocateScratchBlockId();
                self.diskClient.putBlock(blockId, &currentBlock)?;
                blockIds.push(blockId);

                currentBlock.fill(0);
                currentOffset = 0;
                currentRowCount = 0;
            }

            currentBlock[currentOffset..currentOffset + rowBytes.len()].copy_from_slice(&rowBytes);
            currentOffset += rowBytes.len();
            currentRowCount += 1;
        }

        if currentRowCount > 0 {
            currentBlock[payloadCapacity..blockSize].copy_from_slice(&currentRowCount.to_le_bytes());
            let blockId = self.allocateScratchBlockId();
            self.diskClient.putBlock(blockId, &currentBlock)?;
            blockIds.push(blockId);
        }

        Ok(ScratchRelation {
            blockIds,
            rowCount: rows.len() as u64,
            _columnCount: schema.columns.len(),
        })
    }
}

struct DiskClient<R: Read, W: Write> {
    input: BufReader<R>,
    output: W,
    blockSize: u64,
}

impl<R: Read, W: Write> DiskClient<R, W> {
    fn new(reader: R, writer: W) -> Self {
        Self {
            input: BufReader::new(reader),
            output: writer,
            blockSize: 4096,
        }
    }

    fn sendCommand(&mut self, command: &str) -> Result<()> {
        self.output.write_all(command.as_bytes())?;
        self.output.flush()?;
        Ok(())
    }

    fn readLine(&mut self) -> Result<String> {
        let mut line = String::new();
        self.input.read_line(&mut line)?;
        Ok(line)
    }

    fn getBlockSize(&mut self) -> Result<u64> {
        self.sendCommand("get block-size\n")?;
        let responseLine = self.readLine()?;
        Ok(responseLine.trim().parse()?)
    }

    fn getAnonStartBlock(&mut self) -> Result<u64> {
        self.sendCommand("get anon-start-block\n")?;
        let responseLine = self.readLine()?;
        Ok(responseLine.trim().parse()?)
    }

    fn getFileStartBlock(&mut self, fileId: &str) -> Result<u64> {
        self.sendCommand(&format!("get file start-block {fileId}\n"))?;
        let responseLine = self.readLine()?;
        Ok(responseLine.trim().parse()?)
    }

    fn getFileNumBlocks(&mut self, fileId: &str) -> Result<u64> {
        self.sendCommand(&format!("get file num-blocks {fileId}\n"))?;
        let responseLine = self.readLine()?;
        Ok(responseLine.trim().parse()?)
    }

    fn getBlock(&mut self, blockId: u64) -> Result<Vec<u8>> {
        let mut blockBytes = vec![0u8; self.blockSize as usize];
        self.sendCommand(&format!("get block {blockId} 1\n"))?;
        self.input.read_exact(&mut blockBytes)?;
        Ok(blockBytes)
    }

    fn getBlocks(&mut self, startBlockId: u64, numBlocks: u64) -> Result<Vec<u8>> {
        let mut blockBytes = vec![0u8; (self.blockSize * numBlocks) as usize];
        self.sendCommand(&format!("get block {startBlockId} {numBlocks}\n"))?;
        self.input.read_exact(&mut blockBytes)?;
        Ok(blockBytes)
    }

    fn putBlock(&mut self, blockId: u64, blockBytes: &[u8]) -> Result<()> {
        self.output
            .write_all(format!("put block {blockId} 1\n").as_bytes())?;
        self.output.write_all(blockBytes)?;
        self.output.flush()?;
        Ok(())
    }
}

struct MonitorClient<R: Read, W: Write> {
    input: BufReader<R>,
    output: W,
}

impl<R: Read, W: Write> MonitorClient<R, W> {
    fn new(reader: R, writer: W) -> Self {
        Self {
            input: BufReader::new(reader),
            output: writer,
        }
    }

    fn readQuery(&mut self) -> Result<Query> {
        let mut queryLine = String::new();
        self.input.read_line(&mut queryLine)?;
        serde_json::from_str(queryLine.trim()).context("Failed to parse query")
    }

    fn getMemoryLimitBytes(&mut self) -> Result<usize> {
        self.output.write_all(b"get_memory_limit\n")?;
        self.output.flush()?;

        let mut responseLine = String::new();
        self.input.read_line(&mut responseLine)?;
        let memoryLimitMb: usize = responseLine.trim().parse()?;
        Ok(memoryLimitMb * 1024 * 1024)
    }

    fn beginValidation(&mut self) -> Result<()> {
        self.output.write_all(b"validate\n")?;
        self.output.flush()?;
        Ok(())
    }

    fn writeRow(&mut self, row: &Row) -> Result<()> {
        for value in &row.values {
            self.output.write_all(formatValue(value).as_bytes())?;
            self.output.write_all(b"|")?;
        }
        self.output.write_all(b"\n")?;
        Ok(())
    }

    fn finishValidation(&mut self) -> Result<()> {
        self.output.write_all(b"!\n")?;
        self.output.flush()?;
        Ok(())
    }
}

struct TableInfo {
    fileId: String,
    columns: Vec<ColumnMeta>,
    columnIndexMap: HashMap<String, usize>,
}

#[derive(Clone)]
struct ColumnMeta {
    columnName: String,
    dataType: DataType,
    stats: Vec<ColumnStat>,
}

#[derive(Clone)]
struct RelationSchema {
    columns: Vec<ColumnMeta>,
    columnIndexMap: HashMap<String, usize>,
}

impl RelationSchema {
    fn fromColumns(columns: Vec<ColumnMeta>) -> Self {
        let mut columnIndexMap = HashMap::new();
        for (columnIndex, columnMeta) in columns.iter().enumerate() {
            columnIndexMap.insert(columnMeta.columnName.clone(), columnIndex);
        }
        Self {
            columns,
            columnIndexMap,
        }
    }

    fn indexOf(&self, columnName: &str) -> Result<usize> {
        self.columnIndexMap
            .get(columnName)
            .copied()
            .ok_or_else(|| anyhow!("Unknown column {}", columnName))
    }

    fn projectToRequired(&self, requiredColumns: &[String]) -> Result<Self> {
        Ok(Self::fromColumns(
            self.columns
                .iter()
                .filter(|columnMeta| requiredColumns.contains(&columnMeta.columnName))
                .cloned()
                .collect(),
        ))
    }

    fn indexesForRequired(&self, requiredColumns: &[String]) -> Result<Vec<usize>> {
        Ok(self
            .columns
            .iter()
            .enumerate()
            .filter_map(|(columnIndex, columnMeta)| {
                if requiredColumns.contains(&columnMeta.columnName) {
                    Some(columnIndex)
                } else {
                    None
                }
            })
            .collect())
    }
}

struct Relation {
    schema: RelationSchema,
    storage: RelationStorage,
}

impl Relation {
    fn fromMemory(schema: RelationSchema, rows: Vec<Row>) -> Self {
        Self {
            schema,
            storage: RelationStorage::Memory(rows),
        }
    }
}

enum RelationStorage {
    Memory(Vec<Row>),
    Scratch(ScratchRelation),
}

#[derive(Clone)]
struct ScratchRelation {
    blockIds: Vec<u64>,
    rowCount: u64,
    _columnCount: usize,
}

struct ScratchRelationWriter {
    blockSize: usize,
    currentBlock: Vec<u8>,
    currentOffset: usize,
    currentRowCount: u16,
    blockIds: Vec<u64>,
    totalRows: u64,
}

impl ScratchRelationWriter {
    fn new(blockSize: usize) -> Self {
        Self {
            blockSize,
            currentBlock: vec![0u8; blockSize],
            currentOffset: 0,
            currentRowCount: 0,
            blockIds: Vec::new(),
            totalRows: 0,
        }
    }

    fn pushRow<DR: Read, DW: Write>(
        &mut self,
        row: &Row,
        diskClient: &mut DiskClient<DR, DW>,
        freeScratchBlockIds: &mut Vec<u64>,
        nextScratchBlockId: &mut u64,
    ) -> Result<()> {
        let rowBytes = encodeRow(row)?;
        let payloadCapacity = self.blockSize - 2;
        if rowBytes.len() > payloadCapacity {
            bail!("Row larger than block payload");
        }

        if self.currentOffset + rowBytes.len() > payloadCapacity {
            self.flushToDisk(diskClient, freeScratchBlockIds, nextScratchBlockId)?;
        }

        self.currentBlock[self.currentOffset..self.currentOffset + rowBytes.len()]
            .copy_from_slice(&rowBytes);
        self.currentOffset += rowBytes.len();
        self.currentRowCount += 1;
        self.totalRows += 1;
        Ok(())
    }

    fn flushCurrentBlockBytes(&mut self) -> Result<()> {
        if self.currentRowCount == 0 {
            return Ok(());
        }

        let payloadCapacity = self.blockSize - 2;
        self.currentBlock[payloadCapacity..self.blockSize]
            .copy_from_slice(&self.currentRowCount.to_le_bytes());
        Ok(())
    }

    fn flushToDisk<DR: Read, DW: Write>(
        &mut self,
        diskClient: &mut DiskClient<DR, DW>,
        freeScratchBlockIds: &mut Vec<u64>,
        nextScratchBlockId: &mut u64,
    ) -> Result<()> {
        if self.currentRowCount == 0 {
            return Ok(());
        }

        self.flushCurrentBlockBytes()?;
        let blockId = allocateScratchBlockId(freeScratchBlockIds, nextScratchBlockId);
        diskClient.putBlock(blockId, &self.currentBlock)?;
        self.blockIds.push(blockId);

        self.currentBlock.fill(0);
        self.currentOffset = 0;
        self.currentRowCount = 0;
        Ok(())
    }

    fn finish<DR: Read, DW: Write>(
        &mut self,
        diskClient: &mut DiskClient<DR, DW>,
        freeScratchBlockIds: &mut Vec<u64>,
        nextScratchBlockId: &mut u64,
    ) -> Result<ScratchRelation> {
        self.flushToDisk(diskClient, freeScratchBlockIds, nextScratchBlockId)?;

        Ok(ScratchRelation {
            blockIds: self.blockIds.clone(),
            rowCount: self.totalRows,
            _columnCount: 0,
        })
    }
}

struct RelationWriter {
    schema: RelationSchema,
    spillThresholdBytes: usize,
    memoryRows: Vec<Row>,
    memoryBytes: usize,
    scratchWriter: Option<ScratchRelationWriter>,
}

impl RelationWriter {
    fn new(schema: RelationSchema, spillThresholdBytes: usize) -> Self {
        Self {
            schema,
            spillThresholdBytes,
            memoryRows: Vec::new(),
            memoryBytes: 0,
            scratchWriter: None,
        }
    }

    fn pushRow<DR: Read, DW: Write>(
        &mut self,
        row: Row,
        diskClient: &mut DiskClient<DR, DW>,
        freeScratchBlockIds: &mut Vec<u64>,
        nextScratchBlockId: &mut u64,
    ) -> Result<()> {
        if let Some(scratchWriter) = &mut self.scratchWriter {
            return scratchWriter.pushRow(&row, diskClient, freeScratchBlockIds, nextScratchBlockId);
        }

        let rowBytes = estimateRowBytes(&row);
        if self.memoryBytes + rowBytes <= self.spillThresholdBytes {
            self.memoryBytes += rowBytes;
            self.memoryRows.push(row);
            return Ok(());
        }

        let mut scratchWriter = ScratchRelationWriter::new(diskClient.blockSize as usize);
        for memoryRow in &self.memoryRows {
            scratchWriter.pushRow(memoryRow, diskClient, freeScratchBlockIds, nextScratchBlockId)?;
        }
        scratchWriter.pushRow(&row, diskClient, freeScratchBlockIds, nextScratchBlockId)?;
        self.memoryRows.clear();
        self.memoryBytes = 0;
        self.scratchWriter = Some(scratchWriter);
        Ok(())
    }

    fn finish<DR: Read, DW: Write>(
        self,
        diskClient: &mut DiskClient<DR, DW>,
        freeScratchBlockIds: &mut Vec<u64>,
        nextScratchBlockId: &mut u64,
    ) -> Result<Relation> {
        if let Some(mut scratchWriter) = self.scratchWriter {
            let scratchRelation =
                scratchWriter.finish(diskClient, freeScratchBlockIds, nextScratchBlockId)?;
            return Ok(Relation {
                schema: self.schema,
                storage: RelationStorage::Scratch(scratchRelation),
            });
        }

        Ok(Relation::fromMemory(self.schema, self.memoryRows))
    }
}

enum RowCursor {
    Memory(std::vec::IntoIter<Row>),
    Scratch(ScratchRowCursor),
}

impl RowCursor {
    fn new(relation: &Relation) -> Self {
        match &relation.storage {
            RelationStorage::Memory(rows) => Self::Memory(rows.clone().into_iter()),
            RelationStorage::Scratch(scratchRelation) => Self::Scratch(ScratchRowCursor::new(
                relation.schema.clone(),
                scratchRelation,
            )),
        }
    }

    fn nextRow<DR: Read, DW: Write>(
        &mut self,
        diskClient: &mut DiskClient<DR, DW>,
    ) -> Result<Option<Row>> {
        match self {
            Self::Memory(rowIter) => Ok(rowIter.next()),
            Self::Scratch(rowCursor) => rowCursor.nextRow(diskClient),
        }
    }
}

struct ScratchRowCursor {
    schema: RelationSchema,
    blockIds: Vec<u64>,
    blockIndex: usize,
    currentBlock: Vec<u8>,
    currentOffset: usize,
    rowsRemainingInBlock: u16,
}

impl ScratchRowCursor {
    fn new(schema: RelationSchema, scratchRelation: &ScratchRelation) -> Self {
        Self {
            schema,
            blockIds: scratchRelation.blockIds.clone(),
            blockIndex: 0,
            currentBlock: Vec::new(),
            currentOffset: 0,
            rowsRemainingInBlock: 0,
        }
    }

    fn nextRow<DR: Read, DW: Write>(
        &mut self,
        diskClient: &mut DiskClient<DR, DW>,
    ) -> Result<Option<Row>> {
        if self.rowsRemainingInBlock == 0 {
            if self.blockIndex >= self.blockIds.len() {
                return Ok(None);
            }

            self.currentBlock = diskClient.getBlock(self.blockIds[self.blockIndex])?;
            self.blockIndex += 1;
            self.currentOffset = 0;
            self.rowsRemainingInBlock = u16::from_le_bytes([
                self.currentBlock[self.currentBlock.len() - 2],
                self.currentBlock[self.currentBlock.len() - 1],
            ]);
        }

        let mut values = Vec::with_capacity(self.schema.columns.len());
        for columnMeta in &self.schema.columns {
            let (value, nextOffset) =
                decodeValue(&self.currentBlock, self.currentOffset, &columnMeta.dataType)?;
            values.push(value);
            self.currentOffset = nextOffset;
        }
        self.rowsRemainingInBlock -= 1;
        Ok(Some(Row { values }))
    }
}

#[derive(Clone)]
struct Row {
    values: Vec<Data>,
}

#[derive(Clone, PartialEq, Eq)]
struct RowKey(Vec<HashableData>);

impl RowKey {
    fn fromRow(row: &Row, indexes: &[usize]) -> Self {
        Self(
            indexes
                .iter()
                .map(|index| HashableData(row.values[*index].clone()))
                .collect(),
        )
    }
}

impl Hash for RowKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for value in &self.0 {
            value.hash(state);
        }
    }
}

#[derive(Clone)]
struct HashableData(Data);

impl PartialEq for HashableData {
    fn eq(&self, other: &Self) -> bool {
        compareData(&self.0, &other.0) == Ordering::Equal
    }
}

impl Eq for HashableData {}

impl Hash for HashableData {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match &self.0 {
            Data::Int32(value) => {
                1u8.hash(state);
                value.hash(state);
            }
            Data::Int64(value) => {
                2u8.hash(state);
                value.hash(state);
            }
            Data::Float32(value) => {
                3u8.hash(state);
                value.to_bits().hash(state);
            }
            Data::Float64(value) => {
                4u8.hash(state);
                value.to_bits().hash(state);
            }
            Data::String(value) => {
                5u8.hash(state);
                value.hash(state);
            }
        }
    }
}

struct JoinOperand {
    relation: Relation,
    outputColumns: Vec<String>,
}

#[derive(Clone)]
enum PredicateSide {
    Left,
    Right,
    Cross,
}

fn flattenCrossOperands<'a>(queryOp: &'a QueryOp, operands: &mut Vec<&'a QueryOp>) {
    match queryOp {
        QueryOp::Cross(crossData) => {
            flattenCrossOperands(crossData.left.as_ref(), operands);
            flattenCrossOperands(crossData.right.as_ref(), operands);
        }
        _ => operands.push(queryOp),
    }
}

fn referencedOperandIndexes(
    predicate: &Predicate,
    operandOutputColumns: &[Vec<String>],
) -> Result<Vec<usize>> {
    let mut operandIndexes = Vec::new();
    let mut addOperandIndex = |columnName: &str| -> Result<()> {
        let operandIndex = operandOutputColumns
            .iter()
            .enumerate()
            .find_map(|(operandIndex, outputColumns)| {
                if outputColumns.contains(&columnName.to_string()) {
                    Some(operandIndex)
                } else {
                    None
                }
            })
            .ok_or_else(|| anyhow!("Unknown predicate column {}", columnName))?;
        if !operandIndexes.contains(&operandIndex) {
            operandIndexes.push(operandIndex);
        }
        Ok(())
    };

    addOperandIndex(&predicate.column_name)?;
    if let ComparisionValue::Column(columnName) = &predicate.value {
        addOperandIndex(columnName)?;
    }
    Ok(operandIndexes)
}

fn predicateColumnsAvailable(predicate: &Predicate, availableColumns: &[String]) -> bool {
    if !availableColumns.contains(&predicate.column_name) {
        return false;
    }

    match &predicate.value {
        ComparisionValue::Column(columnName) => availableColumns.contains(columnName),
        _ => true,
    }
}

fn chooseNextJoinOperand(
    currentColumns: &[String],
    remainingPredicates: &[Predicate],
    operands: &[JoinOperand],
) -> usize {
    operands
        .iter()
        .enumerate()
        .max_by(|(_, leftOperand), (_, rightOperand)| {
            let leftJoinCount = countJoinPredicates(currentColumns, &leftOperand.outputColumns, remainingPredicates);
            let rightJoinCount =
                countJoinPredicates(currentColumns, &rightOperand.outputColumns, remainingPredicates);
            leftJoinCount
                .cmp(&rightJoinCount)
                .then_with(|| relationRowCount(&rightOperand.relation).cmp(&relationRowCount(&leftOperand.relation)))
        })
        .map(|(operandIndex, _)| operandIndex)
        .unwrap_or(0)
}

fn countJoinPredicates(
    leftColumns: &[String],
    rightColumns: &[String],
    predicates: &[Predicate],
) -> usize {
    predicates
        .iter()
        .filter(|predicate| {
            if predicate.operator != ComparisionOperator::EQ {
                return false;
            }

            let ComparisionValue::Column(columnName) = &predicate.value else {
                return false;
            };
            let leftHasColumn = leftColumns.contains(&predicate.column_name);
            let rightHasColumn = rightColumns.contains(&predicate.column_name);
            let leftHasValue = leftColumns.contains(columnName);
            let rightHasValue = rightColumns.contains(columnName);
            (leftHasColumn && rightHasValue) || (rightHasColumn && leftHasValue)
        })
        .count()
}

fn classifyPredicate(
    predicate: &Predicate,
    leftColumns: &[String],
    rightColumns: &[String],
) -> Result<PredicateSide> {
    let leftColumnOnLeft = leftColumns.contains(&predicate.column_name);
    let leftColumnOnRight = rightColumns.contains(&predicate.column_name);

    match &predicate.value {
        ComparisionValue::Column(columnName) => {
            let rightColumnOnLeft = leftColumns.contains(columnName);
            let rightColumnOnRight = rightColumns.contains(columnName);
            if (leftColumnOnLeft && rightColumnOnLeft) || (leftColumnOnRight && rightColumnOnRight)
            {
                if leftColumnOnLeft {
                    Ok(PredicateSide::Left)
                } else {
                    Ok(PredicateSide::Right)
                }
            } else {
                Ok(PredicateSide::Cross)
            }
        }
        _ => {
            if leftColumnOnLeft {
                Ok(PredicateSide::Left)
            } else if leftColumnOnRight {
                Ok(PredicateSide::Right)
            } else {
                bail!("Unknown predicate column {}", predicate.column_name)
            }
        }
    }
}

fn resolveJoinIndexes(
    leftSchema: &RelationSchema,
    rightSchema: &RelationSchema,
    joinPredicates: &[(String, String)],
    useLeftSchema: bool,
) -> Result<Vec<usize>> {
    let mut indexes = Vec::new();
    for (leftColumn, rightColumn) in joinPredicates {
        if useLeftSchema {
            if let Ok(index) = leftSchema.indexOf(leftColumn) {
                indexes.push(index);
            } else {
                indexes.push(leftSchema.indexOf(rightColumn)?);
            }
        } else if let Ok(index) = rightSchema.indexOf(rightColumn) {
            indexes.push(index);
        } else {
            indexes.push(rightSchema.indexOf(leftColumn)?);
        }
    }
    Ok(indexes)
}

fn compareRows(
    schema: &RelationSchema,
    leftRow: &Row,
    rightRow: &Row,
    sortSpecs: &[SortSpec],
) -> Ordering {
    for sortSpec in sortSpecs {
        let columnIndex = match schema.indexOf(&sortSpec.column_name) {
            Ok(index) => index,
            Err(_) => continue,
        };
        let ordering = compareData(&leftRow.values[columnIndex], &rightRow.values[columnIndex]);
        if ordering != Ordering::Equal {
            return if sortSpec.ascending {
                ordering
            } else {
                ordering.reverse()
            };
        }
    }
    Ordering::Equal
}

fn evaluatePredicates(schema: &RelationSchema, row: &Row, predicates: &[Predicate]) -> Result<bool> {
    for predicate in predicates {
        if !evaluatePredicate(schema, row, predicate)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn evaluatePredicate(schema: &RelationSchema, row: &Row, predicate: &Predicate) -> Result<bool> {
    let leftIndex = schema.indexOf(&predicate.column_name)?;
    let leftValue = &row.values[leftIndex];
    let rightValue = match &predicate.value {
        ComparisionValue::Column(columnName) => {
            let rightIndex = schema.indexOf(columnName)?;
            row.values[rightIndex].clone()
        }
        ComparisionValue::I32(value) => Data::Int32(*value),
        ComparisionValue::I64(value) => Data::Int64(*value),
        ComparisionValue::F32(value) => Data::Float32(*value),
        ComparisionValue::F64(value) => Data::Float64(*value),
        ComparisionValue::String(value) => Data::String(value.clone()),
    };

    let ordering = compareData(leftValue, &rightValue);
    Ok(match predicate.operator {
        ComparisionOperator::EQ => ordering == Ordering::Equal,
        ComparisionOperator::NE => ordering != Ordering::Equal,
        ComparisionOperator::GT => ordering == Ordering::Greater,
        ComparisionOperator::GTE => ordering == Ordering::Greater || ordering == Ordering::Equal,
        ComparisionOperator::LT => ordering == Ordering::Less,
        ComparisionOperator::LTE => ordering == Ordering::Less || ordering == Ordering::Equal,
    })
}

fn compareData(leftValue: &Data, rightValue: &Data) -> Ordering {
    match (leftValue, rightValue) {
        (Data::Int32(leftNumber), Data::Int32(rightNumber)) => leftNumber.cmp(rightNumber),
        (Data::Int64(leftNumber), Data::Int64(rightNumber)) => leftNumber.cmp(rightNumber),
        (Data::Float32(leftNumber), Data::Float32(rightNumber)) => {
            leftNumber.partial_cmp(rightNumber).unwrap_or(Ordering::Equal)
        }
        (Data::Float64(leftNumber), Data::Float64(rightNumber)) => {
            leftNumber.partial_cmp(rightNumber).unwrap_or(Ordering::Equal)
        }
        (Data::String(leftText), Data::String(rightText)) => leftText.cmp(rightText),
        _ => compareMixedData(leftValue, rightValue),
    }
}

fn compareMixedData(leftValue: &Data, rightValue: &Data) -> Ordering {
    if let (Some(leftNumber), Some(rightNumber)) = (asNumericValue(leftValue), asNumericValue(rightValue)) {
        return leftNumber.partial_cmp(&rightNumber).unwrap_or(Ordering::Equal);
    }

    dataTypeRank(leftValue).cmp(&dataTypeRank(rightValue))
}

fn asNumericValue(value: &Data) -> Option<f64> {
    match value {
        Data::Int32(number) => Some(f64::from(*number)),
        Data::Int64(number) => Some(*number as f64),
        Data::Float32(number) => Some(f64::from(*number)),
        Data::Float64(number) => Some(*number),
        Data::String(_) => None,
    }
}

fn dataTypeRank(value: &Data) -> u8 {
    match value {
        Data::Int32(_) => 0,
        Data::Int64(_) => 1,
        Data::Float32(_) => 2,
        Data::Float64(_) => 3,
        Data::String(_) => 4,
    }
}

fn decodeBlockRows(
    blockBytes: &[u8],
    fullColumnSpecs: &[ColumnSpec],
    selectedIndexes: &[usize],
    outputRows: &mut Vec<Row>,
) -> Result<()> {
    let rowCount = u16::from_le_bytes([
        blockBytes[blockBytes.len() - 2],
        blockBytes[blockBytes.len() - 1],
    ]);
    let mut currentOffset = 0usize;

    for _ in 0..rowCount {
        let mut values = Vec::with_capacity(selectedIndexes.len());
        for (columnIndex, columnSpec) in fullColumnSpecs.iter().enumerate() {
            let (value, nextOffset) = decodeValue(blockBytes, currentOffset, &columnSpec.data_type)?;
            if selectedIndexes.contains(&columnIndex) {
                values.push(value);
            }
            currentOffset = nextOffset;
        }
        outputRows.push(Row { values });
    }

    Ok(())
}

fn decodeValue(blockBytes: &[u8], offset: usize, dataType: &DataType) -> Result<(Data, usize)> {
    Ok(match dataType {
        DataType::Int32 => {
            let bytes: [u8; 4] = blockBytes[offset..offset + 4].try_into()?;
            (Data::Int32(i32::from_le_bytes(bytes)), offset + 4)
        }
        DataType::Int64 => {
            let bytes: [u8; 8] = blockBytes[offset..offset + 8].try_into()?;
            (Data::Int64(i64::from_le_bytes(bytes)), offset + 8)
        }
        DataType::Float32 => {
            let bytes: [u8; 4] = blockBytes[offset..offset + 4].try_into()?;
            (Data::Float32(f32::from_le_bytes(bytes)), offset + 4)
        }
        DataType::Float64 => {
            let bytes: [u8; 8] = blockBytes[offset..offset + 8].try_into()?;
            (Data::Float64(f64::from_le_bytes(bytes)), offset + 8)
        }
        DataType::String => {
            let mut endOffset = offset;
            while endOffset < blockBytes.len() && blockBytes[endOffset] != 0 {
                endOffset += 1;
            }
            (
                Data::String(String::from_utf8(blockBytes[offset..endOffset].to_vec())?),
                endOffset + 1,
            )
        }
    })
}

fn combineSchemas(leftSchema: &RelationSchema, rightSchema: &RelationSchema) -> RelationSchema {
    let mut columns = leftSchema.columns.clone();
    columns.extend(rightSchema.columns.clone());
    RelationSchema::fromColumns(columns)
}

fn combineRows(leftRow: &Row, rightRow: &Row) -> Row {
    let mut values = leftRow.values.clone();
    values.extend(rightRow.values.clone());
    Row { values }
}

fn projectRow(row: &Row, indexes: &[usize]) -> Row {
    Row {
        values: indexes.iter().map(|index| row.values[*index].clone()).collect(),
    }
}

fn pushUnique(values: &mut Vec<String>, value: &str) {
    if !values.iter().any(|existing| existing == value) {
        values.push(value.to_string());
    }
}

fn partitionIndexForRow(row: &Row, indexes: &[usize], partitionCount: usize, partitionSeed: u64) -> usize {
    let rowKey = RowKey::fromRow(row, indexes);
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    partitionSeed.hash(&mut hasher);
    rowKey.hash(&mut hasher);
    (hasher.finish() as usize) % partitionCount
}

fn relationRowCount(relation: &Relation) -> u64 {
    match &relation.storage {
        RelationStorage::Memory(rows) => rows.len() as u64,
        RelationStorage::Scratch(scratchRelation) => scratchRelation.rowCount,
    }
}

fn allocateScratchBlockId(freeScratchBlockIds: &mut Vec<u64>, nextScratchBlockId: &mut u64) -> u64 {
    freeScratchBlockIds.pop().unwrap_or_else(|| {
        let blockId = *nextScratchBlockId;
        *nextScratchBlockId += 1;
        blockId
    })
}

fn estimateRelationBytes(relation: &Relation, blockSize: usize) -> usize {
    match &relation.storage {
        RelationStorage::Memory(rows) => estimateRowsBytes(rows),
        RelationStorage::Scratch(scratchRelation) => scratchRelation.blockIds.len() * blockSize,
    }
}

fn choosePartitionCount(totalBytes: usize, targetPartitionBytes: usize) -> usize {
    if totalBytes <= targetPartitionBytes {
        return 1;
    }

    let requiredPartitions = totalBytes.div_ceil(targetPartitionBytes).next_power_of_two();
    requiredPartitions.clamp(4, 64)
}

fn formatValue(value: &Data) -> String {
    match value {
        Data::Int32(number) => number.to_string(),
        Data::Int64(number) => number.to_string(),
        Data::Float32(number) => formatFloat(f64::from(*number)),
        Data::Float64(number) => formatFloat(*number),
        Data::String(text) => text.clone(),
    }
}

fn formatFloat(number: f64) -> String {
    let mut text = number.to_string();
    if !text.contains('.') && !text.contains('e') && !text.contains('E') {
        text.push_str(".0");
    }
    text
}

fn computeSpillThreshold(memoryLimitBytes: usize) -> usize {
    let threshold = memoryLimitBytes / 3;
    threshold.clamp(8 * 1024 * 1024, 32 * 1024 * 1024)
}

fn estimateRowBytes(row: &Row) -> usize {
    row.values
        .iter()
        .map(|value| match value {
            Data::Int32(_) => 4,
            Data::Int64(_) => 8,
            Data::Float32(_) => 4,
            Data::Float64(_) => 8,
            Data::String(text) => text.len() + 1,
        })
        .sum()
}

fn estimateRowsBytes(rows: &[Row]) -> usize {
    rows.iter().map(estimateRowBytes).sum()
}

fn encodeRow(row: &Row) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    for value in &row.values {
        match value {
            Data::Int32(number) => bytes.extend_from_slice(&number.to_le_bytes()),
            Data::Int64(number) => bytes.extend_from_slice(&number.to_le_bytes()),
            Data::Float32(number) => bytes.extend_from_slice(&number.to_le_bytes()),
            Data::Float64(number) => bytes.extend_from_slice(&number.to_le_bytes()),
            Data::String(text) => {
                bytes.extend_from_slice(text.as_bytes());
                bytes.push(0);
            }
        }
    }
    Ok(bytes)
}
