package common

import (
	"fmt"
	"time"
)

// ANSI color codes
const (
	colorReset  = "\033[0m"
	colorRed    = "\033[31m"
	colorGreen  = "\033[32m"
	colorYellow = "\033[33m"
	colorBlue   = "\033[34m"
	colorCyan   = "\033[36m"
	colorWhite  = "\033[37m"
	colorBold   = "\033[1m"
)

// Logger provides colored terminal logging
type Logger struct {
	prefix string
	color  string
}

// NewLogger creates a new logger with the given name and color
func NewLogger(prefix string, color string) *Logger {
	colors := map[string]string{
		"blue":   colorBlue,
		"green":  colorGreen,
		"yellow": colorYellow,
		"cyan":   colorCyan,
		"red":    colorRed,
		"white":  colorWhite,
	}
	c, ok := colors[color]
	if !ok {
		c = colorWhite
	}
	return &Logger{prefix: prefix, color: c}
}

func (l *Logger) timestamp() string {
	return time.Now().Format("15:04:05.000")
}

// Info logs an informational message
func (l *Logger) Info(format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("%s[%s] %s%s[INFO]%s  %s\n",
		l.color, l.prefix, colorReset, colorWhite, colorReset, msg)
}

// Success logs a success message
func (l *Logger) Success(format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("%s[%s] %s%s[OK]%s    %s\n",
		l.color, l.prefix, colorReset, colorGreen, colorReset, msg)
}

// Warn logs a warning
func (l *Logger) Warn(format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("%s[%s] %s%s[WARN]%s  %s\n",
		l.color, l.prefix, colorReset, colorYellow, colorReset, msg)
}

// Error logs an error
func (l *Logger) Error(format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("%s[%s] %s%s[ERR]%s   %s\n",
		l.color, l.prefix, colorReset, colorRed, colorReset, msg)
}

// Debug logs debug info (includes timestamp)
func (l *Logger) Debug(format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("%s[%s|%s] %s%s[DBG]%s   %s\n",
		l.color, l.prefix, l.timestamp(), colorReset, colorCyan, colorReset, msg)
}
