// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import "strconv"

// EventType is the type code in an event's header.
type EventType byte

// Event types of MySQL and of MariaDB.
const (
	UnknownEventType         EventType = 0
	StartV3Event             EventType = 1
	QueryEventType           EventType = 2
	StopEvent                EventType = 3
	RotateEventType          EventType = 4
	IntvarEvent              EventType = 5
	LoadEvent                EventType = 6
	SlaveEvent               EventType = 7
	CreateFileEvent          EventType = 8
	AppendBlockEvent         EventType = 9
	ExecLoadEvent            EventType = 10
	DeleteFileEvent          EventType = 11
	NewLoadEvent             EventType = 12
	RandEvent                EventType = 13
	UserVarEvent             EventType = 14
	FormatDescriptionType    EventType = 15
	XIDEventType             EventType = 16
	BeginLoadQueryEvent      EventType = 17
	ExecuteLoadQueryEvent    EventType = 18
	TableMapEventType        EventType = 19
	WriteRowsEventV0         EventType = 20
	UpdateRowsEventV0        EventType = 21
	DeleteRowsEventV0        EventType = 22
	WriteRowsEventV1         EventType = 23
	UpdateRowsEventV1        EventType = 24
	DeleteRowsEventV1        EventType = 25
	IncidentEvent            EventType = 26
	HeartbeatEventType       EventType = 27
	IgnorableEvent           EventType = 28
	RowsQueryEventType       EventType = 29
	WriteRowsEventV2         EventType = 30
	UpdateRowsEventV2        EventType = 31
	DeleteRowsEventV2        EventType = 32
	GTIDEventType            EventType = 33
	AnonymousGTIDEvent       EventType = 34
	PreviousGTIDsEventType   EventType = 35
	TransactionContextEvent  EventType = 36
	ViewChangeEvent          EventType = 37
	XAPrepareEvent           EventType = 38
	PartialUpdateRowsEvent   EventType = 39
	TransactionPayloadEvent  EventType = 40
	HeartbeatEventV2         EventType = 41
	GTIDTaggedEvent          EventType = 42
	MariaDBAnnotateRows      EventType = 160
	MariaDBBinlogCheckpoint  EventType = 161
	MariaDBGTIDEventType     EventType = 162
	MariaDBGTIDListEventType EventType = 163
	MariaDBStartEncryption   EventType = 164
	MariaDBQueryCompressed   EventType = 165
	MariaDBWriteRowsCompV1   EventType = 166
	MariaDBUpdateRowsCompV1  EventType = 167
	MariaDBDeleteRowsCompV1  EventType = 168
	MariaDBWriteRowsComp     EventType = 169
	MariaDBUpdateRowsComp    EventType = 170
	MariaDBDeleteRowsComp    EventType = 171
	MariaDBPartialRowsEvent  EventType = 172
)

var eventTypeNames = map[EventType]string{
	StartV3Event: "START_EVENT_V3", QueryEventType: "QUERY_EVENT", StopEvent: "STOP_EVENT",
	RotateEventType: "ROTATE_EVENT", IntvarEvent: "INTVAR_EVENT", RandEvent: "RAND_EVENT",
	UserVarEvent: "USER_VAR_EVENT", FormatDescriptionType: "FORMAT_DESCRIPTION_EVENT",
	XIDEventType: "XID_EVENT", BeginLoadQueryEvent: "BEGIN_LOAD_QUERY_EVENT",
	ExecuteLoadQueryEvent: "EXECUTE_LOAD_QUERY_EVENT", TableMapEventType: "TABLE_MAP_EVENT",
	WriteRowsEventV1: "WRITE_ROWS_EVENT_V1", UpdateRowsEventV1: "UPDATE_ROWS_EVENT_V1",
	DeleteRowsEventV1: "DELETE_ROWS_EVENT_V1", IncidentEvent: "INCIDENT_EVENT",
	HeartbeatEventType: "HEARTBEAT_LOG_EVENT", IgnorableEvent: "IGNORABLE_LOG_EVENT",
	RowsQueryEventType: "ROWS_QUERY_LOG_EVENT", WriteRowsEventV2: "WRITE_ROWS_EVENT",
	UpdateRowsEventV2: "UPDATE_ROWS_EVENT", DeleteRowsEventV2: "DELETE_ROWS_EVENT",
	GTIDEventType: "GTID_LOG_EVENT", AnonymousGTIDEvent: "ANONYMOUS_GTID_LOG_EVENT",
	PreviousGTIDsEventType: "PREVIOUS_GTIDS_LOG_EVENT", TransactionContextEvent: "TRANSACTION_CONTEXT_EVENT",
	ViewChangeEvent: "VIEW_CHANGE_EVENT", XAPrepareEvent: "XA_PREPARE_LOG_EVENT",
	PartialUpdateRowsEvent: "PARTIAL_UPDATE_ROWS_EVENT", TransactionPayloadEvent: "TRANSACTION_PAYLOAD_EVENT",
	HeartbeatEventV2: "HEARTBEAT_LOG_EVENT_V2", GTIDTaggedEvent: "GTID_TAGGED_LOG_EVENT",
	MariaDBAnnotateRows: "ANNOTATE_ROWS_EVENT", MariaDBBinlogCheckpoint: "BINLOG_CHECKPOINT_EVENT",
	MariaDBGTIDEventType: "GTID_EVENT", MariaDBGTIDListEventType: "GTID_LIST_EVENT",
	MariaDBStartEncryption: "START_ENCRYPTION_EVENT", MariaDBQueryCompressed: "QUERY_COMPRESSED_EVENT",
	MariaDBWriteRowsCompV1: "WRITE_ROWS_COMPRESSED_EVENT_V1", MariaDBUpdateRowsCompV1: "UPDATE_ROWS_COMPRESSED_EVENT_V1",
	MariaDBDeleteRowsCompV1: "DELETE_ROWS_COMPRESSED_EVENT_V1", MariaDBWriteRowsComp: "WRITE_ROWS_COMPRESSED_EVENT",
	MariaDBUpdateRowsComp: "UPDATE_ROWS_COMPRESSED_EVENT", MariaDBDeleteRowsComp: "DELETE_ROWS_COMPRESSED_EVENT",
	MariaDBPartialRowsEvent: "PARTIAL_ROW_DATA_EVENT",
}

// String names the event type as the server's source does.
func (t EventType) String() string {
	if name, ok := eventTypeNames[t]; ok {
		return name
	}
	return "EVENT_" + strconv.Itoa(int(t))
}
