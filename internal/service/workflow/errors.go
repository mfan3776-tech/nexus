package workflow

import "github.com/nexus-research-lab/nexus/internal/protocol"

var (
	ErrDefinitionNotFound = protocol.ErrWorkflowDefinitionNotFound
	ErrRunNotFound        = protocol.ErrWorkflowRunNotFound
	ErrRunConflict        = protocol.ErrWorkflowRunConflict
	ErrInvalidInput       = protocol.ErrWorkflowInvalidInput
)

type invalidInputError struct {
	message string
}

func (err invalidInputError) Error() string {
	return err.message
}

func (err invalidInputError) Is(target error) bool {
	return target == ErrInvalidInput
}

func newInvalidInputError(message string) error {
	if message == "" {
		return ErrInvalidInput
	}
	return invalidInputError{message: message}
}
