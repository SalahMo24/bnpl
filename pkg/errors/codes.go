package apperrors

import (
	stderrors "errors"
	"fmt"
)

type Code string

const (
	CodeValidation          Code = "validation_error"
	CodeUnauthorized        Code = "unauthorized"
	CodeForbidden           Code = "forbidden"
	CodeNotFound            Code = "not_found"
	CodeConflict            Code = "conflict"
	CodeUnavailable         Code = "unavailable"
	CodeTransientDependency Code = "transient_dependency"
	CodeInternal            Code = "internal_error"
)

type Error struct {
	Code    Code
	Message string
	Op      string
	Err     error
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}

	if e.Op != "" && e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Op, e.Message)
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Op != "" {
		return e.Op
	}
	if e.Err != nil {
		return e.Err.Error()
	}

	return string(CodeInternal)
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}

	return e.Err
}

func New(code Code, message string) *Error {
	return &Error{Code: code, Message: message}
}

func Wrap(err error, code Code, message string) *Error {
	return &Error{Code: code, Message: message, Err: err}
}

func WithOp(err error, op string) *Error {
	if err == nil {
		return nil
	}

	var appErr *Error
	if stderrors.As(err, &appErr) {
		cloned := *appErr
		cloned.Op = op
		return &cloned
	}

	return &Error{
		Code:    CodeInternal,
		Message: err.Error(),
		Op:      op,
		Err:     err,
	}
}

func Validation(message string) *Error {
	return New(CodeValidation, message)
}

func Unauthorized(message string) *Error {
	return New(CodeUnauthorized, message)
}

func Forbidden(message string) *Error {
	return New(CodeForbidden, message)
}

func NotFound(message string) *Error {
	return New(CodeNotFound, message)
}

func Conflict(message string) *Error {
	return New(CodeConflict, message)
}

func Unavailable(message string) *Error {
	return New(CodeUnavailable, message)
}

func TransientDependency(message string) *Error {
	return New(CodeTransientDependency, message)
}

func Internal(message string) *Error {
	return New(CodeInternal, message)
}

func CodeOf(err error) Code {
	var appErr *Error
	if stderrors.As(err, &appErr) && appErr.Code != "" {
		return appErr.Code
	}

	return CodeInternal
}

func MessageOf(err error) string {
	var appErr *Error
	if stderrors.As(err, &appErr) && appErr.Message != "" {
		return appErr.Message
	}
	if err == nil {
		return ""
	}

	return "internal server error"
}

func IsRetryable(err error) bool {
	switch CodeOf(err) {
	case CodeUnavailable, CodeTransientDependency:
		return true
	default:
		return false
	}
}
