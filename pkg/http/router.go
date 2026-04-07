package httpx

import (
	"net/http"

	"bnpl/pkg/http/middleware"

	"go.uber.org/zap"
)

type Middleware func(http.Handler) http.Handler

type Router struct {
	mux        *http.ServeMux
	middleware []Middleware
}

func NewRouter(middleware ...Middleware) *Router {
	return &Router{
		mux:        http.NewServeMux(),
		middleware: append([]Middleware(nil), middleware...),
	}
}

func NewDefaultRouter(log *zap.Logger) *Router {
	return NewRouter(
		middleware.RequestID(),
		middleware.Logging(log),
		middleware.Recovery(log),
	)
}

func (r *Router) Use(middleware ...Middleware) {
	r.middleware = append(r.middleware, middleware...)
}

func (r *Router) With(middleware ...Middleware) *Router {
	combined := make([]Middleware, 0, len(r.middleware)+len(middleware))
	combined = append(combined, r.middleware...)
	combined = append(combined, middleware...)

	return &Router{
		mux:        r.mux,
		middleware: combined,
	}
}

func (r *Router) Handle(pattern string, handler http.Handler) {
	r.mux.Handle(pattern, Chain(handler, r.middleware...))
}

func (r *Router) HandleFunc(pattern string, handler http.HandlerFunc) {
	r.Handle(pattern, handler)
}

func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mux.ServeHTTP(w, req)
}

func Chain(handler http.Handler, middlewares ...Middleware) http.Handler {
	if handler == nil {
		handler = http.NotFoundHandler()
	}

	for i := len(middlewares) - 1; i >= 0; i-- {
		handler = middlewares[i](handler)
	}

	return handler
}
