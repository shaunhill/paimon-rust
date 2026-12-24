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

//! WriteBuilder for table write API.
//!
//! Reference: [pypaimon WriteBuilder](https://github.com/apache/paimon/blob/master/paimon-python/pypaimon/write/write_builder.py)

use super::format_write_builder::FormatWriteBuilder;
use crate::resource::ResourceContext;
use crate::spec::POSTPONE_BUCKET;
use crate::table::{
    DataEvolutionDeleteWriter, DataEvolutionWriter, Table, TableCommit, TableUpdate, TableWrite,
};
use uuid::Uuid;

/// Builder for creating table writers and committers.
///
/// Provides `new_write` and `new_commit` methods, with optional
/// `overwrite` support for partition-level overwrites.
pub struct WriteBuilder<'a>(WriteBuilderKind<'a>);

enum WriteBuilderKind<'a> {
    Paimon(PaimonWriteBuilder<'a>),
    Format(FormatWriteBuilder<'a>),
}

impl<'a> WriteBuilder<'a> {
    pub fn new(table: &'a Table) -> Self {
        if table.is_format_table() {
            Self(WriteBuilderKind::Format(FormatWriteBuilder::new(table)))
        } else {
            Self(WriteBuilderKind::Paimon(PaimonWriteBuilder::new(table)))
        }
    }

    /// Get the commit user shared by writers and committers created by this builder.
    pub fn commit_user(&self) -> &str {
        match &self.0 {
            WriteBuilderKind::Paimon(builder) => builder.commit_user(),
            WriteBuilderKind::Format(builder) => builder.commit_user(),
        }
    }

    /// Set the commit user shared by writers and committers created by this builder.
    pub fn with_commit_user(self, commit_user: impl Into<String>) -> crate::Result<Self> {
        match self.0 {
            WriteBuilderKind::Paimon(builder) => Ok(Self(WriteBuilderKind::Paimon(
                builder.with_commit_user(commit_user)?,
            ))),
            WriteBuilderKind::Format(builder) => Ok(Self(WriteBuilderKind::Format(
                builder.with_commit_user(commit_user)?,
            ))),
        }
    }

    /// Mark writers created by this builder as overwrite-aware.
    pub fn with_overwrite(self) -> Self {
        match self.0 {
            WriteBuilderKind::Paimon(builder) => {
                Self(WriteBuilderKind::Paimon(builder.with_overwrite()))
            }
            WriteBuilderKind::Format(builder) => {
                Self(WriteBuilderKind::Format(builder.with_overwrite()))
            }
        }
    }

    /// Restore dynamic-bucket write state from the coordinator's snapshot.
    /// Zero denotes an empty base; without this option the writer restores
    /// latest. Data-file sequence numbers and HASH indexes share this base,
    /// as in Java FileSystemWriteRestore. Overwrite writers start empty.
    pub fn with_restore_snapshot(self, snapshot_id: i64) -> crate::Result<Self> {
        if snapshot_id < 0 {
            return Err(crate::Error::DataInvalid {
                message: "Restore snapshot id must not be negative".into(),
                source: None,
            });
        }
        match self.0 {
            WriteBuilderKind::Paimon(mut builder)
                if crate::spec::CoreOptions::new(builder.table.schema().options()).bucket()
                    == -1
                    && !builder.table.schema().primary_keys().is_empty()
                    && builder
                        .table
                        .schema()
                        .partition_keys()
                        .iter()
                        .all(|key| builder.table.schema().primary_keys().contains(key)) =>
            {
                builder.restore_snapshot_id = Some(snapshot_id);
                Ok(Self(WriteBuilderKind::Paimon(builder)))
            }
            _ => Err(crate::Error::DataInvalid {
                message: "Restore snapshots are only valid for HASH_DYNAMIC tables".into(),
                source: None,
            }),
        }
    }

    /// Give every row of the writers created by this builder the same sequence
    /// number, instead of the next numbers of its bucket. Readers then merge the
    /// rows of a key by this number, in whatever order writers commit. The
    /// writer does not read the table to find the next numbers.
    ///
    /// The order of two rows with the same key and number is only defined
    /// within one flush, so a key should come once for each number. Only valid
    /// for primary-key tables that are not in postpone-bucket mode.
    pub fn with_sequence_number(self, sequence_number: i64) -> crate::Result<Self> {
        if sequence_number < 0 {
            return Err(crate::Error::DataInvalid {
                message: "Sequence number must not be negative".into(),
                source: None,
            });
        }
        match self.0 {
            WriteBuilderKind::Paimon(mut builder)
                if !builder.table.schema().primary_keys().is_empty()
                    && crate::spec::CoreOptions::new(builder.table.schema().options()).bucket()
                        != POSTPONE_BUCKET =>
            {
                builder.sequence_number = Some(sequence_number);
                Ok(Self(WriteBuilderKind::Paimon(builder)))
            }
            _ => Err(crate::Error::Unsupported {
                message: "A sequence number is only valid for primary-key tables that are not in postpone-bucket mode".into(),
            }),
        }
    }

    /// Share a memory budget across table writers created by `new_write`.
    pub fn with_resources(self, resources: ResourceContext) -> Self {
        match self.0 {
            WriteBuilderKind::Paimon(builder) => {
                Self(WriteBuilderKind::Paimon(builder.with_resources(resources)))
            }
            WriteBuilderKind::Format(builder) => {
                Self(WriteBuilderKind::Format(builder.with_resources(resources)))
            }
        }
    }

    /// Create a new TableCommit for committing write results.
    pub fn new_commit(&self) -> TableCommit {
        match &self.0 {
            WriteBuilderKind::Paimon(builder) => builder.new_commit(),
            WriteBuilderKind::Format(builder) => builder.new_commit(),
        }
    }

    /// Try to create a new TableCommit for committing write results.
    pub fn try_new_commit(&self) -> crate::Result<TableCommit> {
        match &self.0 {
            WriteBuilderKind::Paimon(builder) => builder.try_new_commit(),
            WriteBuilderKind::Format(builder) => builder.try_new_commit(),
        }
    }

    /// Create a new TableWrite for writing Arrow data.
    pub fn new_write(&self) -> crate::Result<TableWrite> {
        match &self.0 {
            WriteBuilderKind::Paimon(builder) => builder.new_write(),
            WriteBuilderKind::Format(builder) => builder.new_write(),
        }
    }

    /// Create a configured table update object, as in PyPaimon.
    pub fn new_update(&self) -> crate::Result<TableUpdate> {
        match &self.0 {
            WriteBuilderKind::Paimon(builder) => builder.new_update(),
            WriteBuilderKind::Format(builder) => builder.new_update(),
        }
    }

    /// Create a low-level writer for already matched row IDs.
    pub fn new_data_evolution_writer(
        &self,
        update_columns: Vec<String>,
    ) -> crate::Result<DataEvolutionWriter> {
        match &self.0 {
            WriteBuilderKind::Paimon(builder) => builder.new_data_evolution_writer(update_columns),
            WriteBuilderKind::Format(builder) => builder.new_data_evolution_writer(update_columns),
        }
    }

    /// Create a new writer for data-evolution row-id deletes.
    pub fn new_delete(&self) -> crate::Result<DataEvolutionDeleteWriter> {
        match &self.0 {
            WriteBuilderKind::Paimon(builder) => builder.new_delete(),
            WriteBuilderKind::Format(builder) => builder.new_delete(),
        }
    }
}

struct PaimonWriteBuilder<'a> {
    table: &'a Table,
    commit_user: String,
    overwrite: bool,
    resources: Option<ResourceContext>,
    restore_snapshot_id: Option<i64>,
    sequence_number: Option<i64>,
}

impl<'a> PaimonWriteBuilder<'a> {
    pub fn new(table: &'a Table) -> Self {
        Self {
            table,
            commit_user: Uuid::new_v4().to_string(),
            overwrite: false,
            resources: None,
            restore_snapshot_id: None,
            sequence_number: None,
        }
    }

    /// Get the commit user shared by writers and committers created by this builder.
    ///
    /// This value is persisted in snapshot metadata and used for duplicate
    /// commit detection.
    pub fn commit_user(&self) -> &str {
        &self.commit_user
    }

    /// Set the commit user shared by writers and committers created by this builder.
    ///
    /// This value is persisted in snapshot metadata, used for duplicate commit
    /// detection, and embedded in postpone-bucket data file name prefixes. It
    /// should identify a unique commit attempt or job instance, and must be a
    /// safe file name segment.
    pub fn with_commit_user(mut self, commit_user: impl Into<String>) -> crate::Result<Self> {
        let commit_user = commit_user.into();
        validate_commit_user(&commit_user)?;
        self.commit_user = commit_user;
        Ok(self)
    }

    /// Mark writers created by this builder as overwrite-aware.
    /// Their messages must be submitted through [`TableCommit::overwrite`].
    pub fn with_overwrite(mut self) -> Self {
        self.overwrite = true;
        self
    }

    pub fn with_resources(mut self, resources: ResourceContext) -> Self {
        self.resources = Some(resources);
        self
    }

    /// Create a new TableCommit for committing write results.
    pub fn new_commit(&self) -> TableCommit {
        TableCommit::new(self.table.clone(), self.commit_user.clone())
    }

    /// Try to create a new TableCommit for committing write results.
    pub fn try_new_commit(&self) -> crate::Result<TableCommit> {
        ensure_table_write_authorized(self.table)?;
        Ok(TableCommit::new(
            self.table.clone(),
            self.commit_user.clone(),
        ))
    }

    /// Create a new TableWrite for writing Arrow data.
    ///
    /// For primary-key tables, sequence numbers are lazily scanned per partition
    /// when the first writer for that partition is created.
    pub fn new_write(&self) -> crate::Result<TableWrite> {
        ensure_table_write_allowed(self.table)?;
        let mut write = TableWrite::new(self.table, self.commit_user.clone())?;
        if let Some(resources) = &self.resources {
            write = write.with_resources(resources.clone());
        }
        if self.overwrite {
            write = write.with_overwrite();
        }
        if let Some(snapshot_id) = self.restore_snapshot_id {
            write.set_restore_snapshot(snapshot_id);
        }
        if let Some(sequence_number) = self.sequence_number {
            write = write.with_sequence_number(sequence_number);
        }
        Ok(write)
    }

    /// Create a configured table update object.
    pub fn new_update(&self) -> crate::Result<TableUpdate> {
        // Row-level updates can select an older read snapshot. Their partial
        // files retain that schema and their messages carry the snapshot used
        // for conflict detection. Upsert and MERGE append unmatched rows using
        // the same read schema. As with ordinary writers, publication uses the
        // latest state of the selected table and branch.
        ensure_paimon_table(self.table)?;
        if self.overwrite {
            return Err(crate::Error::Unsupported {
                message: "TableUpdate does not support overwrite".to_string(),
            });
        }
        Ok(TableUpdate::new(self.table, self.commit_user.clone()))
    }

    /// Create a writer for already matched row IDs.
    pub fn new_data_evolution_writer(
        &self,
        update_columns: Vec<String>,
    ) -> crate::Result<DataEvolutionWriter> {
        ensure_table_write_allowed(self.table)?;
        DataEvolutionWriter::new(self.table, update_columns)
    }

    /// Create a new writer for data-evolution row-id deletes.
    pub fn new_delete(&self) -> crate::Result<DataEvolutionDeleteWriter> {
        ensure_table_write_allowed(self.table)?;
        DataEvolutionDeleteWriter::new(self.table)
    }
}

pub(super) fn ensure_table_write_authorized(table: &Table) -> crate::Result<()> {
    ensure_table_write_allowed(table)?;
    let options = crate::spec::CoreOptions::new(table.schema().options());
    // Query authorization protects reads, not INSERT/OVERWRITE/TRUNCATE.
    // A catalog-loaded REST table retains its publication identity and uses
    // the server's commit authorization. Supplied schemas without that binding
    // must not turn a guarded table into a filesystem write.
    if options.query_auth_enabled()
        && (table.rest_env().is_none() || table.query_auth_session().is_none())
    {
        return Err(crate::Error::Unsupported {
            message: "Writing a table with 'query-auth.enabled' = true requires a catalog-loaded REST table with its resolved schema".into(),
        });
    }
    Ok(())
}

pub(super) fn ensure_table_write_allowed(table: &Table) -> crate::Result<()> {
    // Read selectors choose the read view and its schema. Java writers retain
    // that schema but restore sequence/index state and publish against latest.
    ensure_paimon_table(table)
}

pub(super) fn ensure_paimon_table(table: &Table) -> crate::Result<()> {
    let options = crate::spec::CoreOptions::new(table.schema().options());
    let declared = options.table_type()?;
    if declared.requires_table_engine() {
        return Err(crate::Error::Unsupported {
            message: format!(
                "table '{}' is declared '{declared}' and cannot be written as a Paimon table",
                table.identifier().full_name()
            ),
        });
    }
    Ok(())
}

pub(super) fn validate_commit_user(commit_user: &str) -> crate::Result<()> {
    let is_invalid = commit_user.is_empty()
        || commit_user == "."
        || commit_user == ".."
        || commit_user.trim() != commit_user
        || commit_user
            .chars()
            .any(|c| matches!(c, '/' | '\\') || c.is_control());

    if is_invalid {
        return Err(crate::Error::ConfigInvalid {
            message: "commit_user must be a safe file name segment".to_string(),
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rest_query_auth_write_does_not_require_a_query_grant() {
        let table = crate::table::rest_query_auth_table().await;
        assert!(table.new_write_builder().new_write().is_ok());
        assert!(table.new_write_builder().try_new_commit().is_ok());
    }

    #[tokio::test]
    async fn rest_query_auth_write_refuses_an_unbound_schema() {
        let table = crate::table::rest_query_auth_table().await;
        let mut schema = serde_json::to_value(table.schema()).unwrap();
        schema["fields"][0]["name"] = serde_json::json!("another_field");
        let table = table
            .copy_with_resolved_schema(serde_json::from_value(schema).unwrap(), "main")
            .unwrap();
        assert!(table.query_auth_session().is_none());
        assert!(table.new_write_builder().new_write().is_err());
        assert!(table.new_write_builder().try_new_commit().is_err());
    }
    use crate::catalog::Identifier;
    use crate::io::{FileIO, FileIOBuilder};
    use crate::spec::{
        CommitKind, DataType, IntType, Schema, TableSchema, VarCharType, VALUE_KIND_FIELD_NAME,
    };
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{Int32Array, Int64Array, Int8Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use std::sync::Arc;

    fn test_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    async fn setup_dirs(file_io: &FileIO, table_path: &str) {
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();
    }

    fn make_batch(ids: Vec<i32>, values: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .unwrap()
    }

    fn test_postpone_pk_table(file_io: &FileIO, table_path: &str) -> Table {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "-2")
            .build()
            .unwrap();
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_postpone_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    fn as_main_branch_reference(table: Table) -> Table {
        Table {
            branch_reference: true,
            ..table
        }
    }

    fn input_changelog_pk_table(file_io: &FileIO, table_path: &str) -> Table {
        let schema = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("changelog-producer", "input")
            .build()
            .unwrap();
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_input_changelog"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    fn test_data_evolution_table(file_io: &FileIO, table_path: &str) -> Table {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "name",
                DataType::VarChar(VarCharType::new(VarCharType::MAX_LENGTH).unwrap()),
            )
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_data_evolution_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    fn make_empty_matched_batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("_ROW_ID", ArrowDataType::Int64, false),
            ArrowField::new("name", ArrowDataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(Vec::<i64>::new())),
                Arc::new(StringArray::from(Vec::<&str>::new())),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_with_commit_user_rejects_invalid_file_name_segments() {
        let table = test_postpone_pk_table(&test_file_io(), "memory:/test_invalid_commit_user");
        for invalid_commit_user in [
            "",
            ".",
            "..",
            "job/1",
            "job\\1",
            " job",
            "job ",
            "job\n1",
            "job\u{7f}",
        ] {
            let err = match table
                .new_write_builder()
                .with_commit_user(invalid_commit_user)
            {
                Ok(_) => panic!("Expected commit_user {invalid_commit_user:?} to be rejected"),
                Err(err) => err,
            };
            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message }
                    if message.contains("commit_user") && message.contains("file name segment")),
                "Expected ConfigInvalid for commit_user {invalid_commit_user:?}, got: {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_custom_commit_user_is_shared_by_write_and_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_write_builder_commit_user";
        setup_dirs(&file_io, table_path).await;

        let table = test_postpone_pk_table(&file_io, table_path);
        let wb = table
            .new_write_builder()
            .with_commit_user("my-commit-user")
            .unwrap();
        assert_eq!(wb.commit_user(), "my-commit-user");

        let mut write = wb.new_write().unwrap();
        write
            .write_arrow_batch(&make_batch(vec![3, 1, 2], vec![30, 10, 20]))
            .await
            .unwrap();

        let messages = write.prepare_commit().await.unwrap();
        assert_eq!(messages[0].bucket, POSTPONE_BUCKET);
        assert_eq!(messages[0].total_buckets, None);
        assert!(
            messages[0].new_files[0]
                .file_name
                .starts_with("data--u-my-commit-user-s-"),
            "Expected custom commit user in file name, got: {}",
            messages[0].new_files[0].file_name
        );

        wb.new_commit().commit(messages).await.unwrap();

        let snapshot_manager =
            crate::table::SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snapshot_manager
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.commit_user(), "my-commit-user");
    }

    #[tokio::test]
    async fn test_branch_reference_write_and_index_capabilities() {
        let table = as_main_branch_reference(test_postpone_pk_table(
            &test_file_io(),
            "memory:/test_branch_reference_writes",
        ));

        table.new_write_builder().new_write().unwrap();
        table
            .new_write_builder()
            .try_new_commit()
            .unwrap()
            .commit(Vec::new())
            .await
            .unwrap();

        let index_err = table
            .new_global_index_build_builder()
            .with_index_column("value")
            .execute()
            .await
            .err()
            .unwrap();
        assert!(
            matches!(index_err, crate::Error::Unsupported { ref message }
                if message == "Writing to Paimon branch 'main' is not supported"),
            "Expected branch index-build rejection, got: {index_err:?}"
        );

        let index_drop_err = table
            .new_global_index_drop_builder()
            .with_index_column("value")
            .execute()
            .await
            .err()
            .unwrap();
        assert!(
            matches!(index_drop_err, crate::Error::Unsupported { ref message }
                if message == "Writing to Paimon branch 'main' is not supported"),
            "Expected branch index-drop rejection, got: {index_drop_err:?}"
        );
    }

    #[tokio::test]
    async fn test_with_overwrite_marks_new_write_as_overwrite_aware() {
        let file_io = test_file_io();
        let table_path = "memory:/test_write_builder_overwrite";
        setup_dirs(&file_io, table_path).await;

        let table = input_changelog_pk_table(&file_io, table_path);
        let wb = table.new_write_builder().with_overwrite();
        let mut write = wb.new_write().unwrap();
        write
            .write_arrow_batch(&make_batch(vec![1], vec![10]))
            .await
            .unwrap();

        let messages = write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        assert!(
            messages[0].new_changelog_files.is_empty(),
            "Overwrite-aware writer must not produce input changelog files"
        );

        wb.new_commit().overwrite(messages, None).await.unwrap();

        let snapshot_manager =
            crate::table::SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snapshot_manager
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);
    }

    #[test]
    fn test_new_update_by_row_id_rejects_non_data_evolution_table() {
        let table = test_postpone_pk_table(&test_file_io(), "memory:/test_new_update_invalid");
        let err = table
            .new_write_builder()
            .new_data_evolution_writer(vec!["value".to_string()])
            .err()
            .unwrap();

        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("data-evolution.enabled")),
            "Expected unsupported data-evolution error, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_new_update_by_row_id_prepares_empty_commit_for_empty_batch() {
        let file_io = test_file_io();
        let table = test_data_evolution_table(&file_io, "memory:/test_new_update_empty");
        let mut update = table
            .new_write_builder()
            .new_data_evolution_writer(vec!["name".to_string()])
            .unwrap();

        update
            .add_matched_batch(make_empty_matched_batch())
            .unwrap();
        let messages = update.prepare_commit().await.unwrap();
        assert!(messages.is_empty());
    }

    fn test_pk_table(file_io: &FileIO, table_path: &str) -> Table {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .build()
            .unwrap();
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_sequence_number"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    async fn write_with_sequence_number(
        table: &Table,
        sequence_number: i64,
        batches: &[RecordBatch],
    ) -> Vec<crate::table::CommitMessage> {
        let builder = table
            .new_write_builder()
            .with_sequence_number(sequence_number)
            .unwrap();
        let mut write = builder.new_write().unwrap();
        for batch in batches {
            write.write_arrow_batch(batch).await.unwrap();
        }
        write.prepare_commit().await.unwrap()
    }

    async fn read_rows(table: &Table) -> Vec<(i32, i32)> {
        let read = table.new_read_builder();
        let plan = read.new_scan().plan().await.unwrap();
        let batches = read.new_read().unwrap().to_arrow(plan.splits()).unwrap();
        let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(batches).await.unwrap();
        let rows = batches.iter().flat_map(|batch| {
            let column = |at: usize| batch.column(at).as_primitive::<Int32Type>().values();
            column(0).iter().copied().zip(column(1).iter().copied())
        });
        rows.collect()
    }

    #[tokio::test]
    async fn test_sequence_number_decides_whatever_the_commit_order_is() {
        let file_io = test_file_io();
        let table_path = "memory:/test_sequence_number_order";
        setup_dirs(&file_io, table_path).await;
        let table = test_pk_table(&file_io, table_path);
        let commit = table.new_write_builder().new_commit();

        let older =
            write_with_sequence_number(&table, 10, &[make_batch(vec![1, 2, 3], vec![10, 20, 30])])
                .await;
        let newer = write_with_sequence_number(&table, 21, &[make_batch(vec![1], vec![11])]).await;
        let deletes = make_batch(vec![2], vec![20]);
        let mut fields = deletes.schema().fields().to_vec();
        fields.push(Arc::new(ArrowField::new(
            VALUE_KIND_FIELD_NAME,
            ArrowDataType::Int8,
            false,
        )));
        let mut columns = deletes.columns().to_vec();
        columns.push(Arc::new(Int8Array::from(vec![3])));
        let deletes = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let deletes = write_with_sequence_number(&table, 20, &[deletes]).await;

        for (messages, number) in [(&older, 10), (&newer, 21), (&deletes, 20)] {
            let file = &messages[0].new_files[0];
            assert_eq!(
                (file.min_sequence_number, file.max_sequence_number),
                (number, number)
            );
        }
        for messages in [newer, deletes, older] {
            commit.commit(messages).await.unwrap();
        }
        assert_eq!(read_rows(&table).await, vec![(1, 11), (3, 30)]);
    }

    #[tokio::test]
    async fn test_sequence_number_keeps_arrival_order_within_a_flush() {
        let file_io = test_file_io();
        let table_path = "memory:/test_sequence_number_arrival";
        setup_dirs(&file_io, table_path).await;
        let table = test_pk_table(&file_io, table_path);
        let batches: Vec<_> = (0..100)
            .map(|value| make_batch(vec![1, 2], vec![value, -value]))
            .collect();
        let messages = write_with_sequence_number(&table, 7, &batches).await;
        let commit = table.new_write_builder().new_commit();
        commit.commit(messages).await.unwrap();
        assert_eq!(read_rows(&table).await, vec![(1, 99), (2, -99)]);
    }

    #[test]
    fn test_sequence_number_is_only_for_tables_that_merge_by_it() {
        let file_io = test_file_io();
        let postpone = test_postpone_pk_table(&file_io, "memory:/test_sequence_number_postpone");
        let append = test_data_evolution_table(&file_io, "memory:/test_sequence_number_append");
        for table in [&postpone, &append] {
            let builder = table.new_write_builder().with_sequence_number(1);
            assert!(matches!(
                builder.err(),
                Some(crate::Error::Unsupported { .. })
            ));
        }
        let table = test_pk_table(&file_io, "memory:/test_sequence_number_negative");
        assert!(table.new_write_builder().with_sequence_number(-1).is_err());
    }

    #[tokio::test]
    async fn test_first_commit_expects_no_snapshot() {
        let file_io = test_file_io();
        let table_path = "memory:/test_first_commit_expects_no_snapshot";
        setup_dirs(&file_io, table_path).await;
        let table = test_pk_table(&file_io, table_path);
        let commit = table.new_write_builder().new_commit();
        let batch = make_batch(vec![1], vec![10]);
        let first = write_with_sequence_number(&table, 1, std::slice::from_ref(&batch)).await;
        let second = write_with_sequence_number(&table, 2, &[batch]).await;

        let early = commit.commit_if_latest_snapshot(first.clone(), 1).await;
        assert!(matches!(
            early,
            Err(crate::Error::SnapshotConflict {
                expected_snapshot_id: 1,
                actual_snapshot_id: None,
            })
        ));
        commit.commit_if_latest_snapshot(first, 0).await.unwrap();
        let late = commit.commit_if_latest_snapshot(second, 0).await;
        assert!(matches!(
            late,
            Err(crate::Error::SnapshotConflict {
                expected_snapshot_id: 0,
                actual_snapshot_id: Some(1),
            })
        ));
    }
}
