// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

// The client's protocol revision. The connection speaks the lower of this and
// the server's. 54460 has everything the driver uses, query parameters and
// the hello addendum among them, and nothing it would have to decode and
// throw away, such as the chunked packets and the server settings of later
// revisions.
const clientRevision = 54460

// Revisions at which a field joins a message.
const (
	revServerTimezone      = 54058
	revQuotaKeyInClient    = 54060
	revServerDisplayName   = 54372
	revVersionPatch        = 54401
	revClientWriteInfo     = 54420
	revSettingsAsStrings   = 54429
	revInterserverSecret   = 54441
	revOpenTelemetry       = 54442
	revDistributedDepth    = 54448
	revInitialQueryStart   = 54449
	revProfileEvents       = 54451
	revParallelReplicas    = 54453
	revCustomSerialization = 54454
	revAddendum            = 54458
	revParameters          = 54459
	revElapsedInProgress   = 54460
	revTotalRowsInProgress = 51554
)

// The client's name and version, as the server's system.query_log records
// them.
const (
	clientName         = "caduceus"
	clientVersionMajor = 1
	clientVersionMinor = 0
	clientVersionPatch = 0
)

// Packets the client sends.
const (
	clientHello  = 0
	clientQuery  = 1
	clientData   = 2
	clientCancel = 3
	clientPing   = 4
)

// Packets the server sends.
const (
	serverHello           = 0
	serverData            = 1
	serverException       = 2
	serverProgress        = 3
	serverPong            = 4
	serverEndOfStream     = 5
	serverProfileInfo     = 6
	serverTotals          = 7
	serverExtremes        = 8
	serverTablesStatus    = 9
	serverLog             = 10
	serverTableColumns    = 11
	serverPartUUIDs       = 12
	serverReadTaskRequest = 13
	serverProfileEvents   = 14
	serverTimezoneUpdate  = 17
)

// Query stages and kinds.
const (
	stageComplete        = 2
	queryKindInitial     = 1
	interfaceTCP         = 1
	settingFlagImportant = 1
	settingFlagCustom    = 2
)
