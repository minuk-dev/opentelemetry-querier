module github.com/minuk-dev/opentelemetry-querier/connector/shardconnector

go 1.26.0

require (
	github.com/minuk-dev/opentelemetry-querier/component v0.1.0
	github.com/minuk-dev/opentelemetry-querier/connector v0.1.0
	github.com/minuk-dev/opentelemetry-querier/dispatcher v0.1.0
	github.com/minuk-dev/opentelemetry-querier/gen v0.1.0
	github.com/minuk-dev/opentelemetry-querier/pipeline v0.1.0
	github.com/minuk-dev/opentelemetry-querier/qdata v0.1.0
	github.com/minuk-dev/opentelemetry-querier/qerror v0.1.0
	github.com/stretchr/testify v1.12.1
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/minuk-dev/opentelemetry-querier/processor v0.1.0 // indirect
	github.com/samber/lo v1.53.0 // indirect
	go.opentelemetry.io/otel v1.44.0 // indirect
	go.opentelemetry.io/otel/metric v1.44.0 // indirect
	go.opentelemetry.io/otel/trace v1.44.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/text v0.41.0 // indirect
)

replace github.com/minuk-dev/opentelemetry-querier/component => ../../component

replace github.com/minuk-dev/opentelemetry-querier/connector => ../../connector

replace github.com/minuk-dev/opentelemetry-querier/dispatcher => ../../dispatcher

replace github.com/minuk-dev/opentelemetry-querier/gen => ../../gen

replace github.com/minuk-dev/opentelemetry-querier/pipeline => ../../pipeline

replace github.com/minuk-dev/opentelemetry-querier/processor => ../../processor

replace github.com/minuk-dev/opentelemetry-querier/qdata => ../../qdata

replace github.com/minuk-dev/opentelemetry-querier/qerror => ../../qerror
