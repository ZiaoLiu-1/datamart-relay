# 新增测试

三节点本地 Kafka 集成与竞态检测通过 60 项顶层测试，包含原有 17 项和以下 43 项。子测试没有重复计入。完整输出见 [集成运行](go-tests.txt) 和 [默认运行](go-race.txt)。

| 文件 | 新增用例 |
|---|---|
| [cmd/count/count_test.go](../../cmd/count/count_test.go) | `TestDuplicateWindow` · `TestKeyAndHeaderContract` · `TestActiveFold` · `TestReadCommittedFixedEnd` · `TestGlobalLimitAndConfig` · `TestStatusInputs` |
| [internal/intake/backlog_test.go](../../internal/intake/backlog_test.go) | `TestKafkaPublicationAge` |
| [internal/intake/fetcher_test.go](../../internal/intake/fetcher_test.go) | `TestSerialGateAndDedup` · `TestNeverFetchOutsideVerifiedCAP` · `TestRetrySpacingAndWriteFailure` · `TestOneProcessPerRole` · `TestTemporaryFailurePreservesOffsetUntilRetry` · `TestGoneFileDoesNotBlockPartition` |
| [internal/intake/forward_test.go](../../internal/intake/forward_test.go) | `TestRoutesAndSourceTime` · `TestRejectOtherProducts` · `TestWindowEviction` · `TestOutOfOrderAcks` · `TestFailedWriteStaysUnacked` · `TestExpiryRejection` · `TestReconnectLogsNoTransportData` · `TestNestedSWOBStationIsNoticeOnly` · `TestShutdownDrainsKafkaAndMarksUnknownOffice` |
| [internal/intake/rejection_test.go](../../internal/intake/rejection_test.go) | `TestBoundedSafeRejections` |
| [internal/live/samples_test.go](../../internal/live/samples_test.go) | `TestDurationWindow` |
| [internal/material/kafka_test.go](../../internal/material/kafka_test.go) | `TestKafkaMaterializer` |
| [internal/material/material_test.go](../../internal/material/material_test.go) | `TestLifecycleAndTombstones` · `TestExpiryWithoutInput` · `TestGuardRestoredBeforeLateTarget` · `TestRejectMalformedStateAndExcludeTests` |
| [internal/monitor/replay_test.go](../../internal/monitor/replay_test.go) | `TestReplayFrom` · `TestReplayFixedOffsetsAndLateRecords` · `TestReplayStreamBoundedAndMetadataOnly` · `TestReplayCompletionAndPacing` · `TestReplayJoinsReceiptsWithoutChangingLiveState` |
| [internal/monitor/stats_test.go](../../internal/monitor/stats_test.go) | `TestSignedLatencyAndMissingReceipt` · `TestWindowsAndDailyRollover` · `TestPublicMetadataAndReadOnlyRoutes` |
| [internal/monitor/stream_test.go](../../internal/monitor/stream_test.go) | `TestStreamEveryMergedCursor` · `TestStreamMinuteGapAcrossDiskReload` · `TestStreamEvictionRequiresExplicitReset` · `TestStreamTailAndConnectionLimit` |
| [internal/source/download_test.go](../../internal/source/download_test.go) | `TestNoIdleConnectionRetry` · `TestTemporaryDownloadClassification` |
