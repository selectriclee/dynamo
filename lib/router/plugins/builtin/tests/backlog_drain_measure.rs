// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use dynamo_kv_router::plugins::experimental::dispatch_gate::*;
use dynamo_kv_router::plugins::host::RouterPluginRegistryHostExt;
use dynamo_kv_router::plugins::request_classifier::*;
use dynamo_kv_router::{
    config::KvRouterConfig,
    plugins::{WorkerCapacity, WorkerInfo},
};
use std::collections::HashMap;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use dynamo_kv_router::scheduling::config::RouterQueuePolicy;
use dynamo_kv_router::scheduling::{PolicyProfile, ScheduleMode, SessionContext};
use dynamo_kv_router::test_utils::{
    SimpleWorkerConfig, local_test_scheduler, test_schedule_request,
};
use tokio_util::sync::CancellationToken;

// The latch holds real, classified requests in separate production queue lanes until release.
struct Latch {
    gate: Arc<dyn DispatchGate>,
    open: AtomicBool,
    wake: OnceLock<DispatchRecheck>,
    dispatched: AtomicUsize,
    expected: usize,
    last: OnceLock<Instant>,
}
impl DispatchGate for Latch {
    // BEGIN PREPARE (the earlier interface predates this callback)
    fn prepare(&self, fits: &mut dyn FnMut(&str, &str, Option<WorkerWithDpRank>) -> bool) {
        if self.open.load(Ordering::Relaxed) {
            self.gate.prepare(fits);
        }
    }
    // END PREPARE
    fn check(&self, head: &DispatchHead<'_>) -> DispatchDecision {
        if self.open.load(Ordering::Relaxed) {
            self.gate.check(head)
        } else {
            DispatchDecision::Hold { until: None }
        }
    }
    fn dispatched(&self, head: &DispatchHead<'_>, target: Option<WorkerWithDpRank>) {
        self.gate.dispatched(head, target);
        if self.dispatched.fetch_add(1, Ordering::Relaxed) + 1 == self.expected {
            self.last.set(Instant::now()).unwrap();
        }
    }
    fn attach(&self, wake: DispatchRecheck) {
        self.wake.set(wake.clone()).unwrap();
        self.gate.attach(wake);
    }
}
struct Wrapped {
    classifier: Box<dyn RequestClassifier>,
    gate: Arc<Latch>,
}
#[async_trait::async_trait]
impl RequestClassifier for Wrapped {
    fn required_worker_inputs(&self) -> WorkerInputs {
        self.classifier.required_worker_inputs()
    }
    fn required_request_inputs(&self) -> RequestInputs {
        self.classifier.required_request_inputs()
    }
    fn classify(
        &mut self,
        req: ClassifyRequest,
        workers: WorkerCandidates<'_>,
    ) -> Result<ClassifyRequest, Box<RequestClassifierError>> {
        self.classifier.classify(req, workers)
    }
    async fn on_event(&mut self, event: ClassifyEvent) {
        self.classifier.on_event(event).await
    }
    fn dispatch_gate(&self) -> Option<Arc<dyn DispatchGate>> {
        Some(self.gate.clone())
    }
}
#[tokio::test(flavor = "current_thread")]
#[ignore = "manual backlog drain measurement; set N to the session count"]
async fn drain() {
    let n: usize = std::env::var("N").unwrap().parse().unwrap();
    let rank = WorkerWithDpRank::new(0, 0);
    let blocks = 50_000;
    let worker = SimpleWorkerConfig {
        max_num_batched_tokens: Some(1_000_000),
        total_kv_blocks: Some(blocks),
        ..Default::default()
    };
    let cancel = CancellationToken::new();
    let (scheduler, _configs) = local_test_scheduler(
        HashMap::from([(0, worker)]),
        PolicyProfile::synthetic(None, RouterQueuePolicy::Fcfs),
        64,
        cancel.clone(),
    );
    let policy = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(policy.path(), "request_classifier:\n  type: duru\n  parameters:\n    alpha: 1.0\n    backend_priority_scale: 1000\n    thunderagent:\n      buffer_per_program: 0\n      max_tracked_requests: 25000\nworker_selection:\n  aggregated: duru\n").unwrap();
    let mut registry = dynamo_router_policies::default_registry();
    dynamo_router_policies::register(&mut registry).unwrap();
    let plugins = registry
        .resolve_plugins(&KvRouterConfig {
            router_policy_config: Some(policy.path().display().to_string()),
            ..Default::default()
        })
        .unwrap();
    let context = RequestClassifierContext::new(64, move || {
        vec![WorkerInfo::new(
            rank,
            WorkerCapacity::new(Some(1_000_000), Some(blocks)),
        )]
    });
    let classifier = plugins.request_classifier().unwrap()(context);
    let gate = Arc::new(Latch {
        gate: classifier.dispatch_gate().unwrap(),
        open: false.into(),
        wake: OnceLock::new(),
        dispatched: 0.into(),
        expected: n,
        last: OnceLock::new(),
    });
    assert!(scheduler.install_request_classifier(
        Box::new(Wrapped {
            classifier,
            gate: gate.clone()
        }),
        cancel.clone()
    ));
    let mut lifecycles = Vec::with_capacity(n);
    let mut tasks = Vec::with_capacity(n);
    for i in 0..n {
        let id = format!("r{i:05}");
        lifecycles.push(scheduler.begin_request_lifecycle(&id).unwrap().unwrap());
        let mut req =
            test_schedule_request(ScheduleMode::TrackedWithLifecycle { request_id: id }, 64);
        req.session_context = Some(SessionContext::new(
            format!("s{i:05}"),
            None,
            Some(false),
            None,
        ));
        let scheduler = scheduler.clone();
        tasks.push(tokio::spawn(async move {
            scheduler.schedule_request_admitted(req).await
        }));
    }
    tokio::time::timeout(Duration::from_secs(600), async {
        while scheduler.pending_count() != n {
            assert!(
                tasks.iter().all(|t| !t.is_finished()),
                "request terminated before release"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queue did not fill");
    scheduler.admission_barrier().await.unwrap();
    assert_eq!(scheduler.pending_count(), n);
    assert_eq!(gate.dispatched.load(Ordering::Relaxed), 0);
    let start = Instant::now();
    gate.open.store(true, Ordering::Relaxed);
    gate.wake.get().unwrap().notify();
    for task in tasks {
        assert_eq!(task.await.unwrap().unwrap().response.best_worker, rank);
    }
    let all_ms = start.elapsed().as_secs_f64() * 1000.;
    assert_eq!(scheduler.pending_count(), 0);
    assert_eq!(gate.dispatched.load(Ordering::Relaxed), n);
    let drain_ms = gate.last.get().unwrap().duration_since(start).as_secs_f64() * 1000.;
    println!(
        "MEASURE n={n} dispatch_ms={drain_ms:.6} replies_ms={all_ms:.6} admitted={n} remaining=0"
    );
    cancel.cancel();
    drop(lifecycles);
}
