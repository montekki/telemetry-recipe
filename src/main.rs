use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::Utc;
use opentelemetry::{trace::TracerProvider, KeyValue};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{
    logs::{BatchLogProcessor, SdkLoggerProvider},
    trace::{RandomIdGenerator, Sampler, SdkTracerProvider},
    Resource,
};
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware};
use serde::Deserialize;
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time,
};
use tracing::{error, info, info_span, span, Level};
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::{layer::SubscriberExt, EnvFilter};
use vise::{Counter, Format, Gauge, Global, Metrics, MetricsCollection};

const WEATHER_URL: &str =
    "https://api.open-meteo.com/v1/forecast?latitude=52.52&longitude=13.41&current_weather=true";
const METRICS_ADDR: &str = "0.0.0.0:9101";
const SERVICE_NAME: &str = "quickwit-weather-smoke-test";

#[derive(Debug, Metrics)]
#[metrics(prefix = "weather")]
struct WeatherMetrics {
    /// Total weather API requests made by this process.
    requests: Counter,
    /// Latest temperature reported by the weather API, in degrees Celsius.
    temperature_celsius: Gauge<f64>,
}

#[vise::register]
static WEATHER_METRICS: Global<WeatherMetrics> = Global::new();

#[derive(Debug, Deserialize)]
struct WeatherResponse {
    current_weather: CurrentWeather,
}

#[derive(Debug, Deserialize)]
struct CurrentWeather {
    temperature: f64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let guards = init_tracing()?;
    let reqwest_client = reqwest::Client::builder()
        .build()
        .context("building weather HTTP client")?;
    let client = ClientBuilder::new(reqwest_client).build();
    let out_dir = PathBuf::from("./weather-data");
    fs::create_dir_all(&out_dir).await?;
    tokio::spawn(run_metrics_server());

    info!(level = "info", "starting weather trace smoke test");

    let mut ticker = time::interval(Duration::from_secs(1));

    loop {
        ticker.tick().await;

        let span = span!(Level::INFO, "fetch_and_store_once").entered();
        match fetch_and_store_once(&client, &out_dir).await {
            Ok(path) => {
                info!(file = %path.display(), "weather sample stored");
            }
            Err(err) => {
                error!(error = %err, "weather sample failed");
                break;
            }
        }

        span.exit();
    }

    guards.shutdown().unwrap();

    Ok(())
}

async fn fetch_and_store_once(client: &ClientWithMiddleware, out_dir: &Path) -> Result<PathBuf> {
    let now = Utc::now();
    let filename = format!("weather-{}.json", now.format("%Y%m%dT%H%M%S%.3fZ"));
    let path = out_dir.join(filename);

    let body = {
        let _span = info_span!(
            "weather.http_request",
            http.method = "GET",
            http.url = WEATHER_URL,
            otel.kind = "client"
        )
        .entered();

        async {
            WEATHER_METRICS.requests.inc();

            let get_span = info_span!("get_span").entered();
            let response = client
                .get(WEATHER_URL)
                .send()
                .await
                .context("sending weather request")?;
            get_span.exit();

            let status = response.status().as_u16();

            let response_span = info_span!("response_span").entered();
            let text = response
                .text()
                .await
                .context("reading weather response body")?;
            response_span.exit();

            let weather: WeatherResponse =
                serde_json::from_str(&text).context("parsing weather response body")?;

            WEATHER_METRICS
                .temperature_celsius
                .set(weather.current_weather.temperature);

            info!(
                http.status_code = status,
                response.bytes = text.len(),
                temperature.celsius = weather.current_weather.temperature,
                "weather http request completed"
            );

            Ok::<String, anyhow::Error>(text)
        }
        .await?
    };

    {
        let span = info_span!(
            "weather.store_local_file",
            file.path = %path.display(),
            storage.kind = "local_fs",
            bytes = body.len()
        )
        .entered();

        fs::write(&path, body)
            .await
            .with_context(|| format!("writing {}", path.display()))?;

        info!("weather file written");

        span.exit();
    }

    Ok(path)
}

async fn run_metrics_server() {
    if let Err(err) = serve_metrics().await {
        error!(error = %err, "metrics server failed");
    }
}

async fn serve_metrics() -> Result<()> {
    let listener = TcpListener::bind(METRICS_ADDR)
        .await
        .with_context(|| format!("binding metrics endpoint at {METRICS_ADDR}"))?;
    info!(addr = METRICS_ADDR, "metrics endpoint listening");

    loop {
        let (stream, peer_addr) = listener
            .accept()
            .await
            .context("accepting metrics connection")?;

        tokio::spawn(async move {
            if let Err(err) = handle_metrics_connection(stream).await {
                error!(%peer_addr, error = %err, "metrics connection failed");
            }
        });
    }
}

async fn handle_metrics_connection(mut stream: TcpStream) -> Result<()> {
    let mut buffer = [0; 1024];
    let bytes_read = stream
        .read(&mut buffer)
        .await
        .context("reading metrics request")?;
    let request = String::from_utf8_lossy(&buffer[..bytes_read]);

    let (status, content_type, body) = if request.starts_with("GET /metrics ") {
        ("200 OK", Format::PROMETHEUS_CONTENT_TYPE, encode_metrics()?)
    } else {
        (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found\n".to_owned(),
        )
    };

    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(response.as_bytes())
        .await
        .context("writing metrics response")?;

    Ok(())
}

fn encode_metrics() -> Result<String> {
    let registry = MetricsCollection::default().collect();
    let mut body = String::new();
    registry
        .encode(&mut body, Format::Prometheus)
        .context("encoding metrics")?;
    Ok(body)
}

struct OtelGuards {
    tracer_provider: SdkTracerProvider,
    logger_provider: SdkLoggerProvider,
}

impl OtelGuards {
    fn shutdown(&self) -> Result<()> {
        self.tracer_provider
            .shutdown()
            .context("shutting down tracer provider")?;

        self.logger_provider
            .shutdown()
            .context("shutting down logger provider")?;

        Ok(())
    }
}

fn init_tracing() -> Result<OtelGuards> {
    let exporter = opentelemetry_otlp::LogExporter::builder()
        .with_tonic()
        .with_endpoint("http://127.0.0.1:7281")
        .build()
        .context("building OTLP log exporter")?;

    let logger_provider = SdkLoggerProvider::builder()
        .with_resource(
            Resource::builder()
                .with_attributes(vec![
                    KeyValue::new("service.name", "quickwit-weather-smoke-test"),
                    KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
                ])
                .build(),
        )
        .with_log_processor(BatchLogProcessor::builder(exporter).build())
        .build();

    let otel_log_layer =
        opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(&logger_provider);

    let span_exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint("http://127.0.0.1:7281")
        .build()
        .context("building OTLP span exporter")?;

    let tracer_provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(span_exporter)
        .with_sampler(Sampler::AlwaysOn)
        .with_id_generator(RandomIdGenerator::default())
        .with_resource(service_resource())
        .build();

    let tracer = tracer_provider.tracer("quickwit-weather-smoke-test");
    let otel_layer = OpenTelemetryLayer::new(tracer);

    let filter = EnvFilter::new("info")
        .add_directive("opentelemetry=off".parse()?)
        .add_directive("opentelemetry_sdk=off".parse()?)
        .add_directive("opentelemetry_otlp=off".parse()?)
        .add_directive("tonic=warn".parse()?);

    let subscriber = tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .with(otel_log_layer)
        .with(otel_layer);

    tracing::subscriber::set_global_default(subscriber)
        .context("setting global tracing subscriber")?;

    Ok(OtelGuards {
        tracer_provider,
        logger_provider,
    })
}

fn service_resource() -> Resource {
    Resource::builder_empty()
        .with_attributes([
            KeyValue::new("service.name", SERVICE_NAME),
            KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
        ])
        .build()
}
