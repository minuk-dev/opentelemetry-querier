module github.com/minuk-dev/opentelemetry-querier/cmd/querier

go 1.26.10

require (
	github.com/golang-jwt/jwt/v5 v5.4.0
	github.com/minuk-dev/opentelemetry-querier/acceptor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/acceptor/elasticsearchacceptor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/acceptor/lokiacceptor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/acceptor/otqpacceptor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/acceptor/prometheusacceptor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/component v0.1.0
	github.com/minuk-dev/opentelemetry-querier/dispatcher v0.1.0
	github.com/minuk-dev/opentelemetry-querier/dispatcher/elasticsearchdispatcher v0.1.0
	github.com/minuk-dev/opentelemetry-querier/dispatcher/lokidispatcher v0.1.0
	github.com/minuk-dev/opentelemetry-querier/dispatcher/prometheusdispatcher v0.1.0
	github.com/minuk-dev/opentelemetry-querier/extension/athenzauthextension v0.1.0
	github.com/minuk-dev/opentelemetry-querier/extension/basicauthextension v0.0.0
	github.com/minuk-dev/opentelemetry-querier/extension/bearertokenauthextension v0.0.0
	github.com/minuk-dev/opentelemetry-querier/extension/gatewayauthextension v0.0.0
	github.com/minuk-dev/opentelemetry-querier/extension/jwtauthextension v0.1.0
	github.com/minuk-dev/opentelemetry-querier/extension/oauthauthextension v0.0.0
	github.com/minuk-dev/opentelemetry-querier/processor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/processor/athenzauthzprocessor v0.0.0
	github.com/minuk-dev/opentelemetry-querier/processor/authratelimitprocessor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/processor/cacheprocessor v0.0.0
	github.com/minuk-dev/opentelemetry-querier/processor/queryrewriteprocessor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/processor/responsefilterprocessor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/processor/scopeauthzprocessor v0.0.0
	github.com/minuk-dev/opentelemetry-querier/processor/simpleauthzprocessor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/processor/tenantprocessor v0.1.0
	github.com/minuk-dev/opentelemetry-querier/querier v0.1.0
	golang.org/x/crypto v0.61.0
)

require (
	github.com/AthenZ/athenz v1.11.43 // indirect
	github.com/AthenZ/athenz-authorizer/v5 v5.8.1 // indirect
	github.com/ardielle/ardielle-go v1.5.2 // indirect
	github.com/cenkalti/backoff/v5 v5.0.3 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/goccy/go-json v0.10.5 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	github.com/klauspost/cpuid/v2 v2.3.0 // indirect
	github.com/kpango/fastime v1.1.10 // indirect
	github.com/kpango/gache/v2 v2.1.3 // indirect
	github.com/kpango/glg v1.6.15 // indirect
	github.com/pandatix/go-abnf v0.5.5 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/redis/go-redis/v9 v9.22.0 // indirect
	github.com/samber/lo v1.53.0 // indirect
	github.com/zeebo/xxh3 v1.1.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.1 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc v1.44.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.47.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.47.0 // indirect
	go.opentelemetry.io/otel/log v1.47.0 // indirect
	go.opentelemetry.io/otel/metric v1.47.0 // indirect
	go.opentelemetry.io/otel/sdk v1.47.0 // indirect
	go.opentelemetry.io/otel/sdk/metric v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.opentelemetry.io/proto/otlp v1.11.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261123191846-1e707ab9fbc2 // indirect
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dennwc/varint v1.0.0 // indirect
	github.com/go-viper/mapstructure/v2 v2.5.0 // indirect
	github.com/grafana/regexp v0.0.0-20261125153703-2a302228d4e4 // indirect
	github.com/minuk-dev/opentelemetry-querier/connector v0.1.0
	github.com/minuk-dev/opentelemetry-querier/connector/crosssignalconnector v0.1.0
	github.com/minuk-dev/opentelemetry-querier/connector/shardconnector v0.0.0
	github.com/minuk-dev/opentelemetry-querier/gen v0.1.0
	github.com/minuk-dev/opentelemetry-querier/pipeline v0.1.0
	github.com/minuk-dev/opentelemetry-querier/qdata v0.1.0
	github.com/minuk-dev/opentelemetry-querier/qerror v0.1.0
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/prometheus/client_golang v1.25.0 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.75.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	github.com/prometheus/prometheus v0.317.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261118221215-c8830f628b3f // indirect
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace github.com/minuk-dev/opentelemetry-querier/acceptor => ../../acceptor

replace github.com/minuk-dev/opentelemetry-querier/acceptor/elasticsearchacceptor => ../../acceptor/elasticsearchacceptor

replace github.com/minuk-dev/opentelemetry-querier/acceptor/lokiacceptor => ../../acceptor/lokiacceptor

replace github.com/minuk-dev/opentelemetry-querier/acceptor/otqpacceptor => ../../acceptor/otqpacceptor

replace github.com/minuk-dev/opentelemetry-querier/acceptor/prometheusacceptor => ../../acceptor/prometheusacceptor

replace github.com/minuk-dev/opentelemetry-querier/component => ../../component

replace github.com/minuk-dev/opentelemetry-querier/dispatcher => ../../dispatcher

replace github.com/minuk-dev/opentelemetry-querier/dispatcher/elasticsearchdispatcher => ../../dispatcher/elasticsearchdispatcher

replace github.com/minuk-dev/opentelemetry-querier/dispatcher/lokidispatcher => ../../dispatcher/lokidispatcher

replace github.com/minuk-dev/opentelemetry-querier/dispatcher/prometheusdispatcher => ../../dispatcher/prometheusdispatcher

replace github.com/minuk-dev/opentelemetry-querier/gen => ../../gen

replace github.com/minuk-dev/opentelemetry-querier/pipeline => ../../pipeline

replace github.com/minuk-dev/opentelemetry-querier/processor => ../../processor

replace github.com/minuk-dev/opentelemetry-querier/processor/authratelimitprocessor => ../../processor/authratelimitprocessor

replace github.com/minuk-dev/opentelemetry-querier/processor/cacheprocessor => ../../processor/cacheprocessor

replace github.com/minuk-dev/opentelemetry-querier/processor/queryrewriteprocessor => ../../processor/queryrewriteprocessor

replace github.com/minuk-dev/opentelemetry-querier/processor/responsefilterprocessor => ../../processor/responsefilterprocessor

replace github.com/minuk-dev/opentelemetry-querier/processor/simpleauthzprocessor => ../../processor/simpleauthzprocessor

replace github.com/minuk-dev/opentelemetry-querier/processor/tenantprocessor => ../../processor/tenantprocessor

replace github.com/minuk-dev/opentelemetry-querier/qdata => ../../qdata

replace github.com/minuk-dev/opentelemetry-querier/qerror => ../../qerror

replace github.com/minuk-dev/opentelemetry-querier/querier => ../../querier

replace github.com/minuk-dev/opentelemetry-querier/connector => ../../connector

replace github.com/minuk-dev/opentelemetry-querier/connector/crosssignalconnector => ../../connector/crosssignalconnector

replace github.com/minuk-dev/opentelemetry-querier/connector/shardconnector => ../../connector/shardconnector

replace github.com/minuk-dev/opentelemetry-querier/extension/gatewayauthextension => ../../extension/gatewayauthextension

replace github.com/minuk-dev/opentelemetry-querier/extension/bearertokenauthextension => ../../extension/bearertokenauthextension

replace github.com/minuk-dev/opentelemetry-querier/extension/athenzauthextension => ../../extension/athenzauthextension

replace github.com/minuk-dev/opentelemetry-querier/processor/athenzauthzprocessor => ../../processor/athenzauthzprocessor

replace github.com/minuk-dev/opentelemetry-querier/extension/basicauthextension => ../../extension/basicauthextension

replace github.com/minuk-dev/opentelemetry-querier/extension/jwtauthextension => ../../extension/jwtauthextension

replace github.com/minuk-dev/opentelemetry-querier/extension/oauthauthextension => ../../extension/oauthauthextension

replace github.com/minuk-dev/opentelemetry-querier/processor/scopeauthzprocessor => ../../processor/scopeauthzprocessor
