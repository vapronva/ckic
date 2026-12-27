package main

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/diode"
	"github.com/rs/zerolog/log"
	"k8s.io/klog/v2"
)

const linesKept = 8192

var stdout diode.Writer

func startLogs() {
	zerolog.MessageFieldName = "msg"
	direct := newLogger(os.Stdout)
	stdout = diode.NewWriter(os.Stdout, linesKept, 10*time.Millisecond, func(missed int) {
		direct.Warn().Int("lines", missed).Msg("Dropped log lines because nothing read them")
	})
	log.Logger = newLogger(stdout)
	klog.SetSlogLogger(slog.New(zerolog.NewSlogHandler(log.Logger)))
}

func newLogger(w io.Writer) zerolog.Logger {
	return zerolog.New(w).Level(zerolog.InfoLevel).Hook(zerolog.HookFunc(func(e *zerolog.Event, _ zerolog.Level, _ string) {
		e.Float64("ts", float64(time.Now().UnixMicro())/1e6)
	})).With().Str("logger", "ckic").Logger()
}

type lineWriter struct {
	io.Writer
	rest []byte
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.rest = append(w.rest, p...)
	for {
		end := bytes.IndexByte(w.rest, '\n') + 1
		if end == 0 {
			return len(p), nil
		}
		if _, err := w.Writer.Write(w.rest[:end]); err != nil {
			return 0, err
		}
		w.rest = w.rest[end:]
	}
}
