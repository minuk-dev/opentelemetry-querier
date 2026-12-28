module github.com/minuk-dev/opentelemetry-querier/acceptor/otqpacceptor

go 1.26.0

require (
	github.com/minuk-dev/opentelemetry-querier/acceptor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/component v0.1.0
	github.com/minuk-dev/opentelemetry-querier/gen v0.1.0
	github.com/minuk-dev/opentelemetry-querier/pipeline v0.1.0
	github.com/minuk-dev/opentelemetry-querier/qdata v0.1.0
	github.com/minuk-dev/opentelemetry-querier/qerror v0.1.0
	github.com/stretchr/testify v1.12.1
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/minuk-dev/opentelemetry-querier/dispatcher v0.1.0 // indirect
	github.com/minuk-dev/opentelemetry-querier/processor v0.1.0 // indirect
	github.com/samber/lo v1.53.0 // indirect
	go.opentelemetry.io/otel v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)

replace github.com/minuk-dev/opentelemetry-querier/acceptor => ..

replace github.com/minuk-dev/opentelemetry-querier/component => ../../component

replace github.com/minuk-dev/opentelemetry-querier/dispatcher => ../../dispatcher

replace github.com/minuk-dev/opentelemetry-querier/gen => ../../gen

replace github.com/minuk-dev/opentelemetry-querier/pipeline => ../../pipeline

replace github.com/minuk-dev/opentelemetry-querier/processor => ../../processor

replace github.com/minuk-dev/opentelemetry-querier/qdata => ../../qdata

replace github.com/minuk-dev/opentelemetry-querier/qerror => ../../qerror
