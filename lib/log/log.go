package log

import (
	"context"
	"encoding/hex"
	"path"
	"strconv"

	"github.com/cloudfly/flagx"
	"github.com/hashicorp/go-uuid"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

var (
	logLevel = flagx.NewString("log.level", "info", "the level for logging")
	logColor = flagx.NewBool("log.color", false, "print log with color in console")
)

func Init(ctx context.Context) context.Context {

	zerolog.CallerMarshalFunc = func(pc uintptr, file string, line int) string {
		return path.Base(path.Dir(file)) + "/" + path.Base(file) + ":" + strconv.Itoa(line)
	}

	consoleWriter := zerolog.NewConsoleWriter()
	consoleWriter.NoColor = !*logColor

	log.Logger = log.Output(consoleWriter)

	log.Logger = log.Logger.With().Caller().Timestamp().Logger()

	if l, err := zerolog.ParseLevel(*logLevel); err == nil {
		zerolog.SetGlobalLevel(l)
	} else {
		log.Warn().Err(err).Str("value", *logLevel).Msg("Failed to parse specified level")
	}

	log.Info().Str("level", zerolog.GlobalLevel().String()).Str("log.level", *logLevel).Msg("Logger initialized")

	return log.Logger.WithContext(ctx)
}

func With(ctx context.Context, key string, value string) {
	log.Ctx(ctx).UpdateContext(func(c zerolog.Context) zerolog.Context {
		return c.Str(key, value)
	})
}

func GenId() string {
	b, _ := uuid.GenerateRandomBytes(16)
	return hex.EncodeToString(b)
}

type logIDKey struct{}

func Ctx(ctx context.Context) string {
	id, ok := ctx.Value(logIDKey{}).(string)
	if !ok {
		return ""
	}
	return id
}

func WithID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, logIDKey{}, id)
}
