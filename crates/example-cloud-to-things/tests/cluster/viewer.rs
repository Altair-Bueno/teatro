//! An OpenTelemetry viewer that tells the test what it is shown.

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsService;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsServiceServer;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::TraceService;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::TraceServiceServer;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::resource::v1::Resource;
use tokio::net::TcpListener;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::transport::Server;

/// A span as a viewer shows it.
#[derive(Debug)]
pub(crate) struct Shown {
    pub(crate) silo: String,
    pub(crate) name: String,
    pub(crate) trace: Vec<u8>,
    pub(crate) id: Vec<u8>,
    pub(crate) parent: Vec<u8>,
    fields: Vec<KeyValue>,
}

impl Shown {
    pub(crate) fn has(&self, (field, value): (&str, &str)) -> bool {
        text(&self.fields, field) == Some(value)
    }
}

enum Export {
    Spans(ExportTraceServiceRequest),
    Events(ExportLogsServiceRequest),
}

/// The viewer, with everything it was shown until it last looked.
#[derive(Debug)]
pub(crate) struct Viewer {
    pub(crate) endpoint: String,
    pub(crate) spans: Vec<Shown>,
    /// The silo and the text of each event.
    pub(crate) events: Vec<(String, String)>,
    exports: UnboundedReceiver<Export>,
}

impl Viewer {
    /// Listen on a free port, for as long as the runtime of the test runs.
    pub(crate) async fn start() -> Self {
        let (inbox, exports) = unbounded_channel();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = Server::builder()
            .add_service(TraceServiceServer::new(Inbox(inbox.clone())))
            .add_service(LogsServiceServer::new(Inbox(inbox)))
            .serve_with_incoming(TcpListenerStream::new(listener));
        tokio::spawn(server);
        Self {
            endpoint,
            spans: Vec::new(),
            events: Vec::new(),
            exports,
        }
    }

    /// Wait to be shown something more.
    pub(crate) async fn look(&mut self) {
        match self.exports.recv().await.unwrap() {
            Export::Spans(export) => {
                for of in export.resource_spans {
                    let silo = silo(of.resource);
                    let spans = of.scope_spans.into_iter().flat_map(|scope| scope.spans);
                    self.spans.extend(spans.map(|span| Shown {
                        silo: silo.clone(),
                        name: span.name,
                        trace: span.trace_id,
                        id: span.span_id,
                        parent: span.parent_span_id,
                        fields: span.attributes,
                    }));
                }
            }
            Export::Events(export) => {
                for of in export.resource_logs {
                    let silo = silo(of.resource);
                    let events = of
                        .scope_logs
                        .into_iter()
                        .flat_map(|scope| scope.log_records);
                    self.events.extend(events.filter_map(|event| {
                        let told = string(event.body.as_ref()?)?;
                        Some((silo.clone(), told.to_owned()))
                    }));
                }
            }
        }
    }
}

fn silo(resource: Option<Resource>) -> String {
    let attributes = resource.unwrap().attributes;
    text(&attributes, "service.name").unwrap().to_owned()
}

fn text<'a>(fields: &'a [KeyValue], name: &str) -> Option<&'a str> {
    let field = fields.iter().find(|field| field.key == name)?;
    string(field.value.as_ref()?)
}

fn string(value: &AnyValue) -> Option<&str> {
    if let Some(Value::StringValue(text)) = &value.value {
        Some(text)
    } else {
        None
    }
}

/// Hands every export to the test.
struct Inbox(UnboundedSender<Export>);

#[tonic::async_trait]
impl TraceService for Inbox {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let _test_over = self.0.send(Export::Spans(request.into_inner()));
        Ok(Response::new(ExportTraceServiceResponse::default()))
    }
}

#[tonic::async_trait]
impl LogsService for Inbox {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let _test_over = self.0.send(Export::Events(request.into_inner()));
        Ok(Response::new(ExportLogsServiceResponse::default()))
    }
}
