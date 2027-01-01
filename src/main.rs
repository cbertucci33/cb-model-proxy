use std::sync::Arc;

use cb_model_proxy::capture::{BoundedCapture, FinishHook};
use cb_model_proxy::config::{parse_args, ParseOutcome};
use cb_model_proxy::events::EventBus;
use cb_model_proxy::metrics::Metrics;
use cb_model_proxy::proxy;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let cfg = match parse_args(args) {
        ParseOutcome::Run(c) => c,
        ParseOutcome::ExitOk => return,
        ParseOutcome::Error(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let metrics = Arc::new(Metrics::new());
    let hook_metrics = metrics.clone();
    let hook: FinishHook = Arc::new(move |record| hook_metrics.observe_finish(record));
    let writer = Arc::new(BoundedCapture::new_with_options(
        &cfg.data_dir,
        cfg.capture_limit,
        cfg.max_connections,
        None,
        None,
        cfg.capture_bodies,
        Some(hook),
    ));
    let bus = Arc::new(EventBus::new(writer.clone()));
    if let Err(e) = proxy::run(cfg, writer, bus, metrics).await {
        eprintln!("cb-model-proxy failed: {e}");
        std::process::exit(1);
    }
}
