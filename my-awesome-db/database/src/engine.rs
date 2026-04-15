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
        }
    }

    pub fn run(&mut self) -> Result<()> {
        self.buildTableMap();

        let query = self.monitorClient.readQuery()?;
        let _memoryLimitBytes = self.monitorClient.getMemoryLimitBytes()?;
        let blockSize = self.diskClient.getBlockSize()?;
        self.diskClient.blockSize = blockSize;

        let requiredColumns = self.getOutputColumns(&query.root)?;
        let resultRelation = self.executeNode(&query.root, &requiredColumns)?;

        self.monitorClient.beginValidation()?;
        for row in &resultRelation.rows {
            self.monitorClient.writeRow(row)?;
        }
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
                    tableName: tableSpec.name.clone(),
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
                let mut outputColumns = Vec::new();
                let mut outputRows = Vec::with_capacity(childRelation.rows.len());
                let sourceIndexes = projectionPairs
                    .iter()
                    .map(|(fromColumn, _)| childRelation.schema.indexOf(fromColumn))
                    .collect::<Result<Vec<_>>>()?;

                for ((_, toColumn), sourceIndex) in projectionPairs.iter().zip(sourceIndexes.iter()) {
                    let columnMeta = &childRelation.schema.columns[*sourceIndex];
                    outputColumns.push(ColumnMeta {
                        columnName: toColumn.clone(),
                        dataType: columnMeta.dataType.clone(),
                        stats: columnMeta.stats.clone(),
                    });
                }

                for row in childRelation.rows {
                    let mut values = Vec::with_capacity(sourceIndexes.len());
                    for sourceIndex in &sourceIndexes {
                        values.push(row.values[*sourceIndex].clone());
                    }
                    outputRows.push(Row { values });
                }

                Ok(Relation {
                    schema: RelationSchema::fromColumns(outputColumns),
                    rows: outputRows,
                })
            }
            QueryOp::Sort(sortData) => {
                let mut childRequiredColumns = requiredColumns.to_vec();
                for sortSpec in &sortData.sort_specs {
                    pushUnique(&mut childRequiredColumns, &sortSpec.column_name);
                }

                let mut relation = self.executeNode(sortData.underlying.as_ref(), &childRequiredColumns)?;
                if !self.canSkipSort(&relation.schema, &sortData.sort_specs) {
                    relation.rows.sort_by(|leftRow, rightRow| {
                        compareRows(&relation.schema, leftRow, rightRow, &sortData.sort_specs)
                    });
                }
                let outputSchema = relation.schema.projectToRequired(requiredColumns)?;
                let outputIndexes = relation.schema.indexesForRequired(requiredColumns)?;
                let outputRows = relation
                    .rows
                    .iter()
                    .map(|row| projectRow(row, &outputIndexes))
                    .collect();
                Ok(Relation {
                    schema: outputSchema,
                    rows: outputRows,
                })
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
        let mut rows = Vec::new();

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
                decodeBlockRows(
                    &blockBytes[startOffset..endOffset],
                    &fullColumnSpecs,
                    &selectedIndexes,
                    &mut rows,
                )?;
            }

            processedBlocks += currentBatch;
        }

        Ok(Relation { schema, rows })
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
        let mut outputRows = Vec::new();

        for row in childRelation.rows {
            if evaluatePredicates(&childRelation.schema, &row, &filterData.predicates)? {
                outputRows.push(projectRow(&row, &outputIndexes));
            }
        }

        Ok(Relation {
            schema: outputSchema,
            rows: outputRows,
        })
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
        let mut outputRows = Vec::new();

        for leftRow in &leftRelation.rows {
            for rightRow in &rightRelation.rows {
                let joinedRow = combineRows(leftRow, rightRow);
                outputRows.push(projectRow(&joinedRow, &outputIndexes));
            }
        }

        Ok(Relation {
            schema: outputSchema,
            rows: outputRows,
        })
    }

    fn executeFilterOverCross(
        &mut self,
        crossData: &CrossData,
        predicates: &[Predicate],
        requiredColumns: &[String],
    ) -> Result<Relation> {
        let leftOutputColumns = self.getOutputColumns(crossData.left.as_ref())?;
        let rightOutputColumns = self.getOutputColumns(crossData.right.as_ref())?;

        let mut leftRequiredColumns = Vec::new();
        let mut rightRequiredColumns = Vec::new();
        let mut leftPredicates = Vec::new();
        let mut rightPredicates = Vec::new();
        let mut crossPredicates = Vec::new();
        let mut joinPredicates = Vec::new();

        for columnName in requiredColumns {
            if leftOutputColumns.contains(columnName) {
                pushUnique(&mut leftRequiredColumns, columnName);
            }
            if rightOutputColumns.contains(columnName) {
                pushUnique(&mut rightRequiredColumns, columnName);
            }
        }

        for predicate in predicates {
            let predicateSide = classifyPredicate(predicate, &leftOutputColumns, &rightOutputColumns)?;
            match predicateSide {
                PredicateSide::Left => {
                    leftPredicates.push(predicate.clone());
                    pushUnique(&mut leftRequiredColumns, &predicate.column_name);
                    if let ComparisionValue::Column(columnName) = &predicate.value {
                        pushUnique(&mut leftRequiredColumns, columnName);
                    }
                }
                PredicateSide::Right => {
                    rightPredicates.push(predicate.clone());
                    pushUnique(&mut rightRequiredColumns, &predicate.column_name);
                    if let ComparisionValue::Column(columnName) = &predicate.value {
                        pushUnique(&mut rightRequiredColumns, columnName);
                    }
                }
                PredicateSide::Cross => {
                    crossPredicates.push(predicate.clone());
                    if leftOutputColumns.contains(&predicate.column_name) {
                        pushUnique(&mut leftRequiredColumns, &predicate.column_name);
                    }
                    if rightOutputColumns.contains(&predicate.column_name) {
                        pushUnique(&mut rightRequiredColumns, &predicate.column_name);
                    }
                    if let ComparisionValue::Column(columnName) = &predicate.value {
                        if leftOutputColumns.contains(columnName) {
                            pushUnique(&mut leftRequiredColumns, columnName);
                        }
                        if rightOutputColumns.contains(columnName) {
                            pushUnique(&mut rightRequiredColumns, columnName);
                        }
                    }
                    if predicate.operator == ComparisionOperator::EQ {
                        if let ComparisionValue::Column(columnName) = &predicate.value {
                            joinPredicates.push((predicate.column_name.clone(), columnName.clone()));
                        }
                    }
                }
            }
        }

        let mut leftRelation = self.executeNode(crossData.left.as_ref(), &leftRequiredColumns)?;
        let mut rightRelation = self.executeNode(crossData.right.as_ref(), &rightRequiredColumns)?;

        if !leftPredicates.is_empty() {
            leftRelation = filterMaterializedRelation(leftRelation, &leftPredicates)?;
        }
        if !rightPredicates.is_empty() {
            rightRelation = filterMaterializedRelation(rightRelation, &rightPredicates)?;
        }

        let combinedSchema = combineSchemas(&leftRelation.schema, &rightRelation.schema);
        let outputSchema = combinedSchema.projectToRequired(requiredColumns)?;
        let outputIndexes = combinedSchema.indexesForRequired(requiredColumns)?;
        let mut outputRows = Vec::new();

        if !joinPredicates.is_empty() {
            let leftKeyIndexes = resolveJoinIndexes(&leftRelation.schema, &rightRelation.schema, &joinPredicates, true)?;
            let rightKeyIndexes = resolveJoinIndexes(&leftRelation.schema, &rightRelation.schema, &joinPredicates, false)?;

            if leftRelation.rows.len() <= rightRelation.rows.len() {
                let mut leftHashMap = HashMap::<RowKey, Vec<Row>>::new();
                for leftRow in &leftRelation.rows {
                    leftHashMap
                        .entry(RowKey::fromRow(leftRow, &leftKeyIndexes))
                        .or_default()
                        .push(leftRow.clone());
                }

                for rightRow in &rightRelation.rows {
                    let rowKey = RowKey::fromRow(rightRow, &rightKeyIndexes);
                    if let Some(leftRows) = leftHashMap.get(&rowKey) {
                        for leftRow in leftRows {
                            let joinedRow = combineRows(leftRow, rightRow);
                            if evaluatePredicates(&combinedSchema, &joinedRow, &crossPredicates)? {
                                outputRows.push(projectRow(&joinedRow, &outputIndexes));
                            }
                        }
                    }
                }
            } else {
                let mut rightHashMap = HashMap::<RowKey, Vec<Row>>::new();
                for rightRow in &rightRelation.rows {
                    rightHashMap
                        .entry(RowKey::fromRow(rightRow, &rightKeyIndexes))
                        .or_default()
                        .push(rightRow.clone());
                }

                for leftRow in &leftRelation.rows {
                    let rowKey = RowKey::fromRow(leftRow, &leftKeyIndexes);
                    if let Some(rightRows) = rightHashMap.get(&rowKey) {
                        for rightRow in rightRows {
                            let joinedRow = combineRows(leftRow, rightRow);
                            if evaluatePredicates(&combinedSchema, &joinedRow, &crossPredicates)? {
                                outputRows.push(projectRow(&joinedRow, &outputIndexes));
                            }
                        }
                    }
                }
            }
        } else {
            for leftRow in &leftRelation.rows {
                for rightRow in &rightRelation.rows {
                    let joinedRow = combineRows(leftRow, rightRow);
                    if evaluatePredicates(&combinedSchema, &joinedRow, &crossPredicates)? {
                        outputRows.push(projectRow(&joinedRow, &outputIndexes));
                    }
                }
            }
        }

        Ok(Relation {
            schema: outputSchema,
            rows: outputRows,
        })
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

    fn getBlocks(&mut self, startBlockId: u64, numBlocks: u64) -> Result<Vec<u8>> {
        let mut blockBytes = vec![0u8; (self.blockSize * numBlocks) as usize];
        self.sendCommand(&format!("get block {startBlockId} {numBlocks}\n"))?;
        self.input.read_exact(&mut blockBytes)?;
        Ok(blockBytes)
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

#[derive(Clone)]
struct TableInfo {
    tableName: String,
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
        let columns = self
            .columns
            .iter()
            .filter(|columnMeta| requiredColumns.contains(&columnMeta.columnName))
            .cloned()
            .collect::<Vec<_>>();
        Ok(Self::fromColumns(columns))
    }

    fn indexesForRequired(&self, requiredColumns: &[String]) -> Result<Vec<usize>> {
        let mut indexes = Vec::new();
        for (columnIndex, columnMeta) in self.columns.iter().enumerate() {
            if requiredColumns.contains(&columnMeta.columnName) {
                indexes.push(columnIndex);
            }
        }
        Ok(indexes)
    }
}

struct Relation {
    schema: RelationSchema,
    rows: Vec<Row>,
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

#[derive(Clone)]
enum PredicateSide {
    Left,
    Right,
    Cross,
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
            if (leftColumnOnLeft && rightColumnOnLeft) || (leftColumnOnRight && rightColumnOnRight) {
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

fn filterMaterializedRelation(relation: Relation, predicates: &[Predicate]) -> Result<Relation> {
    let schema = relation.schema.clone();
    let mut rows = Vec::new();
    for row in relation.rows {
        if evaluatePredicates(&schema, &row, predicates)? {
            rows.push(row);
        }
    }
    Ok(Relation { schema, rows })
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
    leftValue
        .partial_cmp(rightValue)
        .unwrap_or(Ordering::Equal)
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

fn formatValue(value: &Data) -> String {
    match value {
        Data::Int32(number) => number.to_string(),
        Data::Int64(number) => number.to_string(),
        Data::Float32(number) => number.to_string(),
        Data::Float64(number) => number.to_string(),
        Data::String(text) => text.clone(),
    }
}
