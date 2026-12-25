package trip

import "fmt"

// ValidationError identifies the field while retaining the common sentinel used
// by the HTTP, gRPC and Kafka adapters.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string { return fmt.Sprintf("invalid %s: %s", e.Field, e.Reason) }
func (e *ValidationError) Unwrap() error { return ErrInvalidRequest }
