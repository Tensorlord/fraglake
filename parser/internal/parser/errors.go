package parser

import "errors"

var (
	// Configuration errors
	ErrNoDemoPath              = errors.New("demo path is required")
	ErrInvalidConfig           = errors.New("invalid configuration")
	ErrInvalidSamplingStrategy = errors.New("invalid sampling strategy")

	// File errors
	ErrFileNotFound = errors.New("demo file not found")
	ErrFileOpen     = errors.New("failed to open demo file")
	ErrFileRead     = errors.New("failed to read demo file")

	// Parsing errors
	ErrParseInit       = errors.New("failed to initialize parser")
	ErrParseFailed     = errors.New("failed to parse demo")
	ErrParseIncomplete = errors.New("demo parsing incomplete")

	// Output errors
	ErrOutputCreate = errors.New("failed to create output directory")
	ErrOutputWrite  = errors.New("failed to write output file")
)
