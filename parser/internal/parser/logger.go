package parser

import (
	"log"
	"os"
	"time"
)

// LogLevel represents the severity of a log message
type LogLevel int

const (
	DEBUG LogLevel = iota
	INFO
	WARN
	ERROR
)

// String returns the string representation of the log level
func (l LogLevel) String() string {
	switch l {
	case DEBUG:
		return "DEBUG"
	case INFO:
		return "INFO"
	case WARN:
		return "WARN"
	case ERROR:
		return "ERROR"
	default:
		return "UNKNOWN"
	}
}

// Logger handles logging with different severity levels
type Logger struct {
	level    LogLevel
	debugLog *log.Logger
	infoLog  *log.Logger
	warnLog  *log.Logger
	errorLog *log.Logger
}

// NewLogger creates a new logger with the specified minimum log level
func NewLogger(level LogLevel) *Logger {
	flags := log.Ldate | log.Ltime | log.Lmicroseconds

	return &Logger{
		level:    level,
		debugLog: log.New(os.Stdout, "[DEBUG] ", flags),
		infoLog:  log.New(os.Stdout, "[INFO]  ", flags),
		warnLog:  log.New(os.Stdout, "[WARN]  ", flags),
		errorLog: log.New(os.Stderr, "[ERROR] ", flags),
	}
}

// Debug logs a debug message
func (l *Logger) Debug(format string, v ...interface{}) {
	if l.level <= DEBUG {
		l.debugLog.Printf(format, v...)
	}
}

// Info logs an info message
func (l *Logger) Info(format string, v ...interface{}) {
	if l.level <= INFO {
		l.infoLog.Printf(format, v...)
	}
}

// Warn logs a warning message
func (l *Logger) Warn(format string, v ...interface{}) {
	if l.level <= WARN {
		l.warnLog.Printf(format, v...)
	}
}

// Error logs an error message
func (l *Logger) Error(format string, v ...interface{}) {
	if l.level <= ERROR {
		l.errorLog.Printf(format, v...)
	}
}

// SetLevel changes the minimum log level
func (l *Logger) SetLevel(level LogLevel) {
	l.level = level
}

// LogProgress logs parsing progress
func (l *Logger) LogProgress(current, total int, startTime time.Time) {
	if l.level <= INFO {
		elapsed := time.Since(startTime)
		progress := float64(current) / float64(total) * 100
		l.Info("Progress: %d/%d (%.1f%%) - Elapsed: %s", current, total, progress, elapsed.Round(time.Second))
	}
}

// LogStats logs parsing statistics
func (l *Logger) LogStats(name string, value interface{}) {
	if l.level <= INFO {
		l.Info("Stat: %s = %v", name, value)
	}
}

// DefaultLogger is the default logger instance
var DefaultLogger = NewLogger(INFO)

// Helper functions using the default logger
func Debug(format string, v ...interface{}) {
	DefaultLogger.Debug(format, v...)
}

func Info(format string, v ...interface{}) {
	DefaultLogger.Info(format, v...)
}

func Warn(format string, v ...interface{}) {
	DefaultLogger.Warn(format, v...)
}

func Error(format string, v ...interface{}) {
	DefaultLogger.Error(format, v...)
}
