package storage

const (
	metaindexFilename = "metaindex.bin"
	indexFilename     = "index.bin"
	valuesFilename    = "values.bin"
	// seqsFilename contains the write sequence numbers of the samples in the parts
	// written with the write order tracking. See write_seqs.go.
	seqsFilename       = "seqs.bin"
	timestampsFilename = "timestamps.bin"
	partsFilename      = "parts.json"
	metadataFilename   = "metadata.json"

	appliedRetentionFilename    = "appliedRetention.txt"
	resetCacheOnStartupFilename = "reset_cache_on_startup"

	tsidCacheFilename         = "metricName_tsid"
	metricIDCacheFilename     = "metricID_tsid"
	metricNameCacheFilename   = "metricID_metricName"
	prevHourMetricIDsFilename = "prev_hour_metric_ids_v2"
	currHourMetricIDsFilename = "curr_hour_metric_ids_v2"
	nextDayMetricIDsFilename  = "next_day_metric_ids_v3"
	metricNameTrackerFilename = "metric_usage_tracker"
)

const (
	smallDirname = "small"
	bigDirname   = "big"

	indexdbDirname   = "indexdb"
	dataDirname      = "data"
	metadataDirname  = "metadata"
	snapshotsDirname = "snapshots"
	cacheDirname     = "cache"
)
