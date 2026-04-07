package middleware

import (
	"fmt"
	"net/http"
	"runtime/debug"

	apperrors "bnpl/pkg/errors"
	"bnpl/pkg/logger"

	"go.uber.org/zap"
)

func Recovery(base *zap.Logger) func(http.Handler) http.Handler {
	if base == nil {
		base = zap.NewNop()
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if recovered := recover(); recovered != nil {
					requestID := requestIDFromRequest(r)
					log := logger.WithRequest(base, requestID)
					log.Error("panic recovered",
						zap.Any("panic", recovered),
						zap.ByteString("stacktrace", debug.Stack()),
					)

					apperrors.WriteHTTP(w, apperrors.Internal(fmt.Sprintf("request failed: %v", recovered)))
				}
			}()

			next.ServeHTTP(w, r)
		})
	}
}
