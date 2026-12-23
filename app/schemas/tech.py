# Explicit allowlist prevents SQL injection through the fields query parameter.
ALLOWED_FIELDS = {
    "timestamp", "directory_name", "source_file", "line_number", "loaded_at",
    "event_name", "level", "duration_sec", "p_processName", "t_computerName",
    "t_connectID", "usr", "dbpid", "osThread", "sessionID", "sessionID_main",
    "sessionID_extra", "trans", "func", "module", "method", "memory",
    "memoryPeak", "inBytes", "outBytes", "cpuTime_sec", "tableName", "context",
    "sql", "sdbl", "planSQLText", "exception", "locks", "waitConnections",
    "deadlockConnectionIntersections", "lkaid", "lka", "lkp", "lkpid", "lksrc",
    "rows", "rowsAffected", "description", "agentURL", "procURL", "pid",
    "processID", "txt", "data", "severity", "category",
}
DEFAULT_FIELDS = [
    "timestamp", "event_name", "duration_sec", "directory_name", "p_processName",
    "t_computerName", "t_connectID", "usr", "sessionID", "func", "module",
    "method", "cpuTime_sec", "memory", "memoryPeak", "inBytes", "outBytes",
    "tableName", "waitConnections", "locks", "description", "processID", "pid",
]
