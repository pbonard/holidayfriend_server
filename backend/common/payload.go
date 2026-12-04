package common

// RetryTopic is the topic of my-server's exponential-backoff-retry job, shared with the other apps
const RetryTopic = "exponential-backoff-retry"

// PartitionIdHeader is the header the retry job sets on a record it sends back to its topic
const PartitionIdHeader = "partitionId"

// TaskTypeHeader says which task a record is. kept on the record by the retry job
const TaskTypeHeader = "taskType"

// RetryEvent is sent to RetryTopic, the job re-sends Value to Topic with Key and Headers plus a PartitionIdHeader
// holding PartitionId. A follow-up failure only needs PartitionId and Reason, []byte fields are base64 in json to
// match byte[] of the job. a copy of my-server's common.RetryEvent
type RetryEvent struct {
	PartitionId string            `json:"partitionId"` // "<group>:<topic>:<partition>:<offset>" of the first failed record
	Reason      string            `json:"reason"`
	Backoff     int64             `json:"backoff,omitempty"`
	Multiplier  int64             `json:"multiplier,omitempty"`
	Cap         int64             `json:"cap,omitempty"`
	MaxFailure  int               `json:"maxFailure,omitempty"`
	Topic       string            `json:"topic,omitempty"`
	Key         []byte            `json:"key,omitempty"`
	Headers     map[string][]byte `json:"headers,omitempty"` // original headers without "partitionId"
	Value       []byte            `json:"value,omitempty"`
}
