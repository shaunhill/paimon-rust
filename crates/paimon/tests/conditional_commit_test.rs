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

mod common;

use common::incremental_helpers::{
    make_batch, memory_table, persist_table_schema, pk_schema, setup_dirs,
};
use futures::TryStreamExt;
use paimon::table::{CommitMessage, Table};
use paimon::Error;

async fn table(name: &str) -> Table {
    let path = format!("memory:/conditional_commit/{name}");
    let (file_io, table) = memory_table(&path, pk_schema(&[]));
    setup_dirs(&file_io, &path).await;
    persist_table_schema(&file_io, &path, table.schema()).await;
    table
}

async fn stage(table: &Table, ids: Vec<i32>, values: Vec<i32>) -> Vec<CommitMessage> {
    let mut writer = table.new_write_builder().new_write().unwrap();
    writer
        .write_arrow_batch(&make_batch(ids, values))
        .await
        .unwrap();
    writer.prepare_commit().await.unwrap()
}

async fn latest_id(table: &Table) -> Option<i64> {
    table
        .snapshot_manager()
        .get_latest_snapshot_id()
        .await
        .unwrap()
}

async fn ids(table: &Table) -> Vec<i32> {
    let builder = table.new_read_builder();
    let plan = builder.new_scan().plan().await.unwrap();
    let batches: Vec<_> = builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap();
            column.values().to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn commit_if_latest_snapshot_rejects_a_stale_expectation() {
    let table = table("stale").await;
    let commit = table.new_write_builder().new_commit();
    commit
        .commit(stage(&table, vec![1], vec![10]).await)
        .await
        .unwrap();

    let first = stage(&table, vec![2], vec![20]).await;
    let late = stage(&table, vec![3], vec![30]).await;
    commit.commit_if_latest_snapshot(first, 1).await.unwrap();
    let result = commit.commit_if_latest_snapshot(late, 1).await;

    assert!(
        matches!(
            result,
            Err(Error::SnapshotConflict {
                expected_snapshot_id: 1,
                actual_snapshot_id: Some(2),
            })
        ),
        "got {result:?}"
    );
    assert_eq!(latest_id(&table).await, Some(2));
    assert_eq!(ids(&table).await, vec![1, 2]);
}

#[tokio::test]
async fn racing_conditional_commits_publish_one_snapshot() {
    let table = table("race").await;
    let builder = table.new_write_builder();
    builder
        .new_commit()
        .commit(stage(&table, vec![1], vec![10]).await)
        .await
        .unwrap();

    let a = stage(&table, vec![2], vec![20]).await;
    let b = stage(&table, vec![3], vec![30]).await;
    let (commit_a, commit_b) = (
        table
            .new_write_builder()
            .with_commit_user("a")
            .unwrap()
            .new_commit(),
        table
            .new_write_builder()
            .with_commit_user("b")
            .unwrap()
            .new_commit(),
    );
    let (ra, rb) = tokio::join!(
        commit_a.commit_if_latest_snapshot_with_identifier(a, 1, 1),
        commit_b.commit_if_latest_snapshot_with_identifier(b, 1, 1),
    );

    assert_eq!(
        ra.is_ok() as usize + rb.is_ok() as usize,
        1,
        "a: {ra:?}, b: {rb:?}"
    );
    let loser = if ra.is_ok() { rb } else { ra };
    assert!(
        matches!(loser, Err(Error::SnapshotConflict { .. })),
        "got {loser:?}"
    );
    assert_eq!(latest_id(&table).await, Some(2));
    assert_eq!(ids(&table).await.len(), 2);
}

#[tokio::test]
async fn first_commit_expects_no_snapshot() {
    let table = table("first").await;
    let commit = table.new_write_builder().new_commit();
    let first = stage(&table, vec![1], vec![10]).await;
    let second = stage(&table, vec![2], vec![20]).await;

    let early = commit.commit_if_latest_snapshot(first.clone(), 1).await;
    assert!(
        matches!(
            early,
            Err(Error::SnapshotConflict {
                expected_snapshot_id: 1,
                actual_snapshot_id: None,
            })
        ),
        "got {early:?}"
    );
    commit.commit_if_latest_snapshot(first, 0).await.unwrap();
    let late = commit.commit_if_latest_snapshot(second, 0).await;
    assert!(
        matches!(
            late,
            Err(Error::SnapshotConflict {
                expected_snapshot_id: 0,
                actual_snapshot_id: Some(1),
            })
        ),
        "got {late:?}"
    );
    assert_eq!(latest_id(&table).await, Some(1));
    assert_eq!(ids(&table).await, vec![1]);
}

#[tokio::test]
async fn check_recovery_files_finds_a_file_that_is_gone() {
    let table = table("recovery").await;
    let messages = stage(&table, vec![1], vec![10]).await;
    let commit = table.new_write_builder().new_commit();
    commit.check_recovery_files(&messages).await.unwrap();

    commit.commit(messages.clone()).await.unwrap();
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let split = &plan.splits()[0];
    let path = split.data_file_path(&split.data_files()[0]);
    table.file_io().delete_file(&path).await.unwrap();

    let gone = commit.check_recovery_files(&messages).await;
    assert!(
        matches!(&gone, Err(Error::DataInvalid { message, .. }) if message.contains("does not exist")),
        "got {gone:?}"
    );
}
