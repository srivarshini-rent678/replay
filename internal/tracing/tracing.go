// Package tracing sends OpenTelemetry spans to Jaeger, or any OTLP collector.
//
// A run has one trace, with a root span for the run and a child span for each
// step. A run can be executed by many workers, so no worker can hold the root
// span open. Instead, the run's trace context is stored with the run: each
// worker makes its step spans children of the stored root span ID, and the
// worker that finishes the run records the root span itself, with that ID.
package tracing

import (
	"context"
	"crypto/rand"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Setup installs a tracer provider that exports spans over OTLP/HTTP: to
// localhost:4318, where docker-compose.yml runs Jaeger, unless the standard
// OTEL_EXPORTER_OTLP_ENDPOINT says otherwise. OTEL_TRACES_EXPORTER=none turns
// tracing off. The returned function flushes the spans that are left.
func Setup(ctx context.Context, service string) (shutdown func(context.Context) error, err error) {
	if os.Getenv("OTEL_TRACES_EXPORTER") == "none" {
		return func(context.Context) error { return nil }, nil
	}
	var opts []otlptracehttp.Option
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		opts = append(opts, otlptracehttp.WithEndpoint("localhost:4318"), otlptracehttp.WithInsecure())
	}
	exporter, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		return nil, err
	}
	tp := NewProvider(
		sdktrace.WithBatcher(exporter, sdktrace.WithBatchTimeout(time.Second)),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// NewProvider returns a tracer provider that EndRun can use.
func NewProvider(opts ...sdktrace.TracerProviderOption) *sdktrace.TracerProvider {
	return sdktrace.NewTracerProvider(append(opts, sdktrace.WithIDGenerator(idGenerator{}))...)
}

// RunContext returns ctx with the run's root span, from its trace context, as
// the parent of new spans.
func RunContext(ctx context.Context, traceParent string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceParent})
}

// EndRun records a run's root span, from start to now. failure is nil if the
// run completed.
func EndRun(tracer trace.Tracer, traceParent, name string, start time.Time, failure error, attrs ...attribute.KeyValue) {
	root := trace.SpanContextFromContext(RunContext(context.Background(), traceParent))
	ctx := context.WithValue(context.Background(), rootIDs{}, root)
	_, span := tracer.Start(ctx, name, trace.WithNewRoot(), trace.WithTimestamp(start), trace.WithAttributes(attrs...))
	if failure != nil {
		span.SetStatus(codes.Error, failure.Error())
	}
	span.End()
}

type rootIDs struct{}

// idGenerator makes random IDs, except for the root span that EndRun records.
type idGenerator struct{}

func (idGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	if root, ok := ctx.Value(rootIDs{}).(trace.SpanContext); ok && root.IsValid() {
		return root.TraceID(), root.SpanID()
	}
	var t trace.TraceID
	rand.Read(t[:])
	return t, idGenerator{}.NewSpanID(ctx, t)
}

func (idGenerator) NewSpanID(context.Context, trace.TraceID) trace.SpanID {
	var s trace.SpanID
	rand.Read(s[:])
	return s
}
